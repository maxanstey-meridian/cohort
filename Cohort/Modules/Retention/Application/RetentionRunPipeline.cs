using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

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

internal static class RetentionRunPipeline
{
    internal static RetentionRunScope ResolveScope(
        TenantContext? tenant,
        TenancyMode tenancyMode,
        IRetentionRegistry registry,
        string requestKind,
        string paramName
    )
    {
        if (tenant is not null)
        {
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

    internal static async Task<RetentionRunOutcome> ExecuteRunAsync<TWorkItem>(
        IRetentionRegistry registry,
        Guid? tenantId,
        string runKind,
        IReadOnlyList<TWorkItem> workItems,
        Func<TWorkItem, RetainedEntityMetadata> getEntity,
        Func<TWorkItem, bool> needsBlockingPaths,
        Func<TWorkItem, IReadOnlyList<BlockingForeignKeyPath>, TWorkItem> attachBlockingPaths,
        Func<Guid, TWorkItem, CancellationToken, Task<EntitySweepCount>> executeWorkItemAsync,
        IForeignKeyGraphReader foreignKeyGraphReader,
        IRetentionRunLedger ledger,
        TimeProvider timeProvider,
        CancellationToken cancellationToken
    )
    {
        IReadOnlyList<TWorkItem> orderedWorkItems;
        if (workItems.Count > 1 || (workItems.Count == 1 && needsBlockingPaths(workItems[0])))
        {
            var fkGraph = await foreignKeyGraphReader
                .ReadAsync(registry, cancellationToken)
                .ConfigureAwait(false);

            var workItemsByEntityId = new Dictionary<Guid, TWorkItem>(workItems.Count);
            foreach (var workItem in workItems)
            {
                var entity = getEntity(workItem);
                var blockingPaths = fkGraph.EntityPlans.TryGetValue(
                    entity.EntityId,
                    out var entityPlan
                )
                    ? entityPlan.BlockingPaths
                    : [];
                workItemsByEntityId[entity.EntityId] = attachBlockingPaths(workItem, blockingPaths);
            }

            var ordered = new List<TWorkItem>(workItems.Count);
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

            orderedWorkItems = ordered;
        }
        else
        {
            orderedWorkItems = workItems;
        }

        var startedAt = timeProvider.GetUtcNow().ToUniversalTime();
        var runId = await ledger
            .BeginRunAsync(registry.CohortSchema, tenantId, runKind, startedAt, cancellationToken)
            .ConfigureAwait(false);

        var counts = new List<EntitySweepCount>(orderedWorkItems.Count);
        try
        {
            foreach (var item in orderedWorkItems)
            {
                var count = await executeWorkItemAsync(runId, item, cancellationToken)
                    .ConfigureAwait(false);
                counts.Add(count);

                await ledger
                    .RecordEntitySummaryAsync(
                        registry.CohortSchema,
                        runId,
                        getEntity(item),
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
        catch
        {
            await ledger
                .FailRunAsync(
                    registry.CohortSchema,
                    runId,
                    timeProvider.GetUtcNow().ToUniversalTime(),
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            throw;
        }
    }
}
