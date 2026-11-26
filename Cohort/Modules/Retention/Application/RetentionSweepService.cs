using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

internal sealed class RetentionSweepService(
    ICohortReadiness readiness,
    IForeignKeyGraphReader foreignKeyGraphReader,
    IRetentionRunLedger ledger,
    IPurgeBatchStore purgeBatchStore,
    IRetentionExecutionScope executionScope,
    CohortOptions options,
    TimeProvider timeProvider,
    IRetentionRuleProvider? ruleProvider = null
) : IRetentionSweep
{
    public async Task<RetentionSweepResult> ExecuteAsync(
        RetentionSweepRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);

        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);

        var (executionContext, tenantContext, tenantId, inScopeEntities) = ResolveScope(
            request,
            registry
        );

        if (ruleProvider is null)
        {
            throw new InvalidOperationException(
                "No IRetentionRuleProvider is registered in the service container."
            );
        }

        var asOf = request.At ?? timeProvider.GetUtcNow();
        var asOfUtc = asOf.ToUniversalTime();
        var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);

        var entityFailures = new List<string>();
        var counts = new List<EntitySweepCount>(inScopeEntities.Count);
        Guid runId = default;
        DateTimeOffset startedAt = default;
        DateTimeOffset completedAt = default;

        await executionScope
            .RunAsync(
                executionContext,
                async () =>
                {
                    var workItems = new List<PurgeEntityWorkItem>(inScopeEntities.Count);

                    foreach (var entity in inScopeEntities)
                    {
                        var resolutionContext = new RetentionResolutionContext(
                            entity.Category,
                            tenantContext,
                            asOf
                        );
                        var rule = await ruleProvider
                            .ResolveAsync(resolutionContext, cancellationToken)
                            .ConfigureAwait(false);

                        if (rule is null)
                        {
                            entityFailures.Add(
                                $"No retention rule resolved for category '{entity.Category}' (entity '{entity.EntityType.Name}')."
                            );
                            continue;
                        }

                        if (rule.Strategy != RetentionStrategy.Purge)
                        {
                            throw new NotImplementedException(
                                "Not implemented: slice 'sweep-strategies'"
                            );
                        }

                        var effectiveCutoffUtc = CalendarCutoff.ComputeEffectiveCutoff(
                            asOf,
                            rule.Period,
                            rule.LegalMin,
                            timeZone
                        );
                        var effectiveCutoffDate = CalendarCutoff.ComputeEffectiveCutoffDate(
                            asOf,
                            rule.Period,
                            rule.LegalMin,
                            timeZone
                        );

                        workItems.Add(
                            new PurgeEntityWorkItem(
                                entity,
                                rule,
                                effectiveCutoffUtc,
                                effectiveCutoffDate,
                                BlockingPaths: []
                            )
                        );
                    }

                    var fkGraph = await foreignKeyGraphReader
                        .ReadAsync(registry, cancellationToken)
                        .ConfigureAwait(false);

                    var workItemsByEntityId = new Dictionary<Guid, PurgeEntityWorkItem>(
                        workItems.Count
                    );
                    foreach (var workItem in workItems)
                    {
                        var blockingPaths = fkGraph.EntityPlans.TryGetValue(
                            workItem.Entity.EntityId,
                            out var entityPlan
                        )
                            ? entityPlan.BlockingPaths
                            : [];
                        workItemsByEntityId[workItem.Entity.EntityId] = workItem with
                        {
                            BlockingPaths = blockingPaths,
                        };
                    }

                    var orderedWorkItems = new List<PurgeEntityWorkItem>(workItems.Count);
                    foreach (var entityId in fkGraph.ChildFirstEntityOrder)
                    {
                        if (workItemsByEntityId.Remove(entityId, out var orderedItem))
                        {
                            orderedWorkItems.Add(orderedItem);
                        }
                    }

                    foreach (var remaining in workItemsByEntityId.Values)
                    {
                        orderedWorkItems.Add(remaining);
                    }

                    startedAt = timeProvider.GetUtcNow().ToUniversalTime();
                    runId = await ledger
                        .BeginRunAsync(
                            registry.CohortSchema,
                            tenantId,
                            "sweep",
                            startedAt,
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                    try
                    {
                        foreach (var item in orderedWorkItems)
                        {
                            var count = await purgeBatchStore
                                .ExecuteEntityAsync(
                                    registry.CohortSchema,
                                    runId,
                                    tenantId,
                                    asOfUtc,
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

                        completedAt = timeProvider.GetUtcNow().ToUniversalTime();
                        await ledger
                            .CompleteRunAsync(
                                registry.CohortSchema,
                                runId,
                                completedAt,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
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
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        return new RetentionSweepResult(runId, startedAt, completedAt, counts, entityFailures);
    }

    private (
        RetentionExecutionContext ExecutionContext,
        TenantContext? TenantContext,
        Guid? TenantId,
        IReadOnlyList<RetainedEntityMetadata> Entities
    ) ResolveScope(RetentionSweepRequest request, IRetentionRegistry registry)
    {
        switch (request)
        {
            case RetentionSweepRequest.TenantedRequest tenanted:
                if (options.TenancyMode == TenancyMode.SingleTenant)
                {
                    throw new InvalidOperationException(
                        "Tenanted sweep requests are not allowed when Cohort is configured for SingleTenant mode."
                    );
                }

                if (tenanted.Tenant.Id == Guid.Empty)
                {
                    throw new ArgumentException("Tenant.Id cannot be empty.", nameof(request));
                }

                return (
                    new RetentionExecutionContext.Tenant(tenanted.Tenant.Id),
                    tenanted.Tenant,
                    tenanted.Tenant.Id,
                    registry.Entities.Where(e => !e.IsTenantless).ToList()
                );

            case RetentionSweepRequest.UntenantedRequest:
                var entities =
                    options.TenancyMode == TenancyMode.SingleTenant
                        ? registry.Entities
                        : registry.Entities.Where(e => e.IsTenantless).ToList();

                return (
                    new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass),
                    null,
                    null,
                    entities
                );

            default:
                throw new ArgumentException(
                    $"Unsupported sweep request type '{request.GetType().FullName}'.",
                    nameof(request)
                );
        }
    }
}
