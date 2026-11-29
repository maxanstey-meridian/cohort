using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.Extensions.Logging;

namespace Cohort.Modules.Retention.Application;

internal sealed record RetentionRunScope(
    RetentionExecutionContext ExecutionContext,
    TenantContext? TenantContext,
    Guid? TenantId,
    IReadOnlyList<RetainedEntityMetadata> Entities
);

internal sealed record RetentionRunOutcome(
    Guid RunId,
    DateTimeOffset StartedAt,
    DateTimeOffset CompletedAt,
    IReadOnlyList<EntitySweepCount> Counts
);

internal abstract record RetentionWorkItem(RetainedEntityMetadata Entity);

internal sealed record PurgeRetentionWorkItem(PurgeEntityWorkItem WorkItem)
    : RetentionWorkItem(WorkItem.Entity);

internal sealed record SoftDeleteRetentionWorkItem(SoftDeleteEntityWorkItem WorkItem)
    : RetentionWorkItem(WorkItem.Entity);

internal sealed record AnonymiseRetentionWorkItem(AnonymiseEntityWorkItem WorkItem)
    : RetentionWorkItem(WorkItem.Entity);

/// <summary>
/// Shared execution pipeline for both scheduled sweeps and data-subject erasure: resolves tenancy
/// scope, reads the live foreign-key graph when needed, orders entities child-first, dispatches
/// each strategy store, and records run lifecycle and per-entity summaries in the run ledger.
/// </summary>
internal sealed partial class RetentionRunPipeline(
    IForeignKeyGraphReader foreignKeyGraphReader,
    IRetentionRunLedger ledger,
    IPurgeBatchStore purgeBatchStore,
    ISoftDeleteBatchStore softDeleteBatchStore,
    IAnonymiseBatchStore anonymiseBatchStore,
    TimeProvider timeProvider,
    ILogger<RetentionRunPipeline>? logger = null
)
{
    internal static void ValidateTenant(
        TenantContext? tenant,
        TenancyMode tenancyMode,
        string requestKind,
        string paramName
    )
    {
        if (tenant is null)
        {
            return;
        }

        if (tenancyMode == TenancyMode.SingleTenant)
        {
            throw new InvalidOperationException(
                $"Tenanted {requestKind} requests are not allowed when Cohort is configured for SingleTenant mode."
            );
        }

        if (tenant.Id == Guid.Empty)
        {
            throw new ArgumentException("Tenant.Id cannot be empty.", paramName);
        }
    }

    internal static RetentionRunScope ResolveScope(
        TenantContext? tenant,
        TenancyMode tenancyMode,
        IRetentionRegistry registry,
        string requestKind,
        string paramName
    )
    {
        ValidateTenant(tenant, tenancyMode, requestKind, paramName);

        if (tenant is not null)
        {
            return new RetentionRunScope(
                new RetentionExecutionContext.Tenant(tenant.Id),
                tenant,
                tenant.Id,
                registry.Entities.Where(e => !e.IsTenantless).ToList()
            );
        }

        var entities =
            tenancyMode == TenancyMode.SingleTenant
                ? registry.Entities
                : registry.Entities.Where(e => e.IsTenantless).ToList();

        return new RetentionRunScope(
            new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass),
            null,
            null,
            entities
        );
    }

    internal static Guid? ResolveScopedTenantId(RetainedEntityMetadata entity, Guid? tenantId) =>
        tenantId is not null && !entity.IsTenantless && entity.TenantColumn is not null
            ? tenantId
            : null;

    internal async Task<IReadOnlyList<RetentionWorkItem>> OrderAndAttachBlockingGraphsAsync(
        IRetentionRegistry registry,
        IReadOnlyList<RetentionWorkItem> workItems,
        CancellationToken cancellationToken
    )
    {
        if (workItems.Count == 0)
        {
            return workItems;
        }

        if (workItems.Count == 1 && workItems[0] is not PurgeRetentionWorkItem)
        {
            return workItems;
        }

        var fkGraph = await foreignKeyGraphReader
            .ReadAsync(registry, cancellationToken)
            .ConfigureAwait(false);

        var workItemsByEntityId = new Dictionary<Guid, RetentionWorkItem>(workItems.Count);
        foreach (var workItem in workItems)
        {
            var blockingGraphs = fkGraph.EntityPlans.TryGetValue(
                workItem.Entity.EntityId,
                out var entityPlan
            )
                ? entityPlan.BlockingGraphs
                : [];

            workItemsByEntityId[workItem.Entity.EntityId] = workItem is PurgeRetentionWorkItem p
                ? new PurgeRetentionWorkItem(p.WorkItem with { BlockingGraphs = blockingGraphs })
                : workItem;
        }

        var ordered = new List<RetentionWorkItem>(workItems.Count);
        foreach (var entityId in fkGraph.ChildFirstEntityOrder)
        {
            if (workItemsByEntityId.Remove(entityId, out var orderedItem))
            {
                ordered.Add(orderedItem);
            }
        }

        foreach (var remaining in workItemsByEntityId.Values)
        {
            ordered.Add(remaining);
        }

        return ordered;
    }

    internal async Task<RetentionRunOutcome> ExecuteRunAsync(
        IRetentionRegistry registry,
        Guid? tenantId,
        string runKind,
        DateTimeOffset asOf,
        IReadOnlyList<RetentionWorkItem> workItems,
        CancellationToken cancellationToken
    )
    {
        var orderedWorkItems = await OrderAndAttachBlockingGraphsAsync(
                registry,
                workItems,
                cancellationToken
            )
            .ConfigureAwait(false);

        var startedAt = timeProvider.GetUtcNow().ToUniversalTime();
        var runId = await ledger
            .BeginRunAsync(registry.CohortSchema, tenantId, runKind, startedAt, cancellationToken)
            .ConfigureAwait(false);

        var counts = new List<EntitySweepCount>(orderedWorkItems.Count);
        try
        {
            foreach (var item in orderedWorkItems)
            {
                var count = await ExecuteWorkItemAsync(
                        registry.CohortSchema,
                        runId,
                        tenantId,
                        asOf,
                        item,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                counts.Add(count);

                await ledger
                    .RecordEntitySummaryAsync(
                        registry.CohortSchema,
                        runId,
                        item.Entity,
                        count,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            var completedAt = timeProvider.GetUtcNow().ToUniversalTime();
            await ledger
                .CompleteRunAsync(registry.CohortSchema, runId, completedAt, cancellationToken)
                .ConfigureAwait(false);

            return new RetentionRunOutcome(runId, startedAt, completedAt, counts);
        }
        catch (Exception originalException)
        {
            try
            {
                await ledger
                    .FailRunAsync(
                        registry.CohortSchema,
                        runId,
                        timeProvider.GetUtcNow().ToUniversalTime(),
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception failException)
            {
                if (logger is not null)
                {
                    LogFailRunError(
                        logger,
                        failException,
                        runKind,
                        runId,
                        originalException.Message
                    );
                }
            }

            throw;
        }
    }

    private Task<EntitySweepCount> ExecuteWorkItemAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        RetentionWorkItem item,
        CancellationToken cancellationToken
    ) =>
        item switch
        {
            PurgeRetentionWorkItem purge => purgeBatchStore.ExecuteEntityAsync(
                cohortSchema,
                runId,
                tenantId,
                asOf,
                purge.WorkItem,
                cancellationToken
            ),
            SoftDeleteRetentionWorkItem softDelete => softDeleteBatchStore.ExecuteEntityAsync(
                cohortSchema,
                runId,
                tenantId,
                asOf,
                softDelete.WorkItem,
                cancellationToken
            ),
            AnonymiseRetentionWorkItem anonymise => anonymiseBatchStore.ExecuteEntityAsync(
                cohortSchema,
                runId,
                tenantId,
                asOf,
                anonymise.WorkItem,
                cancellationToken
            ),
            _ => throw new InvalidOperationException(
                $"Unsupported retention work item '{item.GetType().FullName}'."
            ),
        };

    [LoggerMessage(
        Level = LogLevel.Warning,
        Message = "Failed to mark Cohort {RunKind} run {RunId} as failed after error: {OriginalError}"
    )]
    private static partial void LogFailRunError(
        ILogger logger,
        Exception exception,
        string runKind,
        Guid runId,
        string originalError
    );
}
