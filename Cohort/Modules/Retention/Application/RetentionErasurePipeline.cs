using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Contracts;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

internal sealed class RetentionErasurePipeline(
    ICohortReadiness readiness,
    IForeignKeyGraphReader foreignKeyGraphReader,
    IRetentionRunLedger ledger,
    IPurgeBatchStore purgeBatchStore,
    IAnonymiseBatchStore anonymiseBatchStore,
    IRetentionExecutionScope executionScope,
    CohortOptions options,
    TimeProvider timeProvider,
    IAnonymiseValueFactoryResolver factoryResolver,
    ICallerTransactionCheck callerTransactionCheck,
    IRetentionRuleProvider? ruleProvider = null
) : IRetentionErasurePipeline
{
    public async Task<ErasurePipelineResult> ExecuteAsync(
        ErasurePipelineRequest request,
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
                    if (
                        request.Transaction == ErasureTransaction.Caller
                        && !await callerTransactionCheck
                            .HasActiveCallerTransactionAsync(cancellationToken)
                            .ConfigureAwait(false)
                    )
                    {
                        throw new InvalidOperationException(
                            "ErasureTransaction.Caller requires an active PostgreSQL transaction on the DbContext or connection."
                        );
                    }

                    var workItems = new List<ErasureWorkItem>(inScopeEntities.Count);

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

                        var hasLegalMinCutoff =
                            rule.LegalMin is { } lm && lm != RetentionPeriod.Zero;
                        var legalMinCutoffUtc = hasLegalMinCutoff
                            ? CalendarCutoff.Compute(asOf, rule.LegalMin!, timeZone)
                            : default;
                        var legalMinCutoffDate = hasLegalMinCutoff
                            ? CalendarCutoff.ComputeDate(asOf, rule.LegalMin!, timeZone)
                            : default;

                        var matchingSubjectColumns = entity
                            .ErasureSubjectColumns.Where(c =>
                                string.Equals(c.Kind, request.Scope.Kind, StringComparison.Ordinal)
                            )
                            .ToList();
                        var erasureFilter = new ErasureFilter(
                            matchingSubjectColumns,
                            request.Scope.Subject,
                            hasLegalMinCutoff
                        );

                        var scopedTenantId =
                            tenantId is not null
                            && !entity.IsTenantless
                            && entity.TenantColumn is not null
                                ? tenantId
                                : null;

                        if (entity.AnonymiseMembers.Count > 0)
                        {
                            if (
                                AnonymiseWorkItemBuilder.TryBuild(
                                    entity,
                                    rule,
                                    legalMinCutoffUtc,
                                    legalMinCutoffDate,
                                    scopedTenantId,
                                    asOf,
                                    timeZone,
                                    options,
                                    factoryResolver,
                                    entityFailures,
                                    out var anonymiseWorkItem,
                                    erasureFilter,
                                    recordRowKeys: false
                                )
                            )
                            {
                                workItems.Add(new AnonymiseWorkItem(anonymiseWorkItem));
                            }
                        }
                        else
                        {
                            workItems.Add(
                                new PurgeWorkItem(
                                    new PurgeEntityWorkItem(
                                        entity,
                                        rule,
                                        legalMinCutoffUtc,
                                        legalMinCutoffDate,
                                        BlockingPaths: [],
                                        ErasureFilter: erasureFilter,
                                        RecordRowKeys: false,
                                        TimeZone: timeZone
                                    )
                                )
                            );
                        }
                    }

                    var fkGraph = await foreignKeyGraphReader
                        .ReadAsync(registry, cancellationToken)
                        .ConfigureAwait(false);

                    var workItemsByEntityId = new Dictionary<Guid, ErasureWorkItem>(
                        workItems.Count
                    );
                    foreach (var workItem in workItems)
                    {
                        if (workItem is PurgeWorkItem purgeItem)
                        {
                            var blockingPaths = fkGraph.EntityPlans.TryGetValue(
                                purgeItem.Entity.EntityId,
                                out var entityPlan
                            )
                                ? entityPlan.BlockingPaths
                                : [];
                            workItemsByEntityId[purgeItem.Entity.EntityId] = new PurgeWorkItem(
                                purgeItem.WorkItem with
                                {
                                    BlockingPaths = blockingPaths,
                                }
                            );
                        }
                        else
                        {
                            workItemsByEntityId[workItem.Entity.EntityId] = workItem;
                        }
                    }

                    var orderedWorkItems = new List<ErasureWorkItem>(workItems.Count);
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
                            "erasure",
                            startedAt,
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                    try
                    {
                        foreach (var item in orderedWorkItems)
                        {
                            var count = item switch
                            {
                                PurgeWorkItem purge => await purgeBatchStore
                                    .ExecuteEntityAsync(
                                        registry.CohortSchema,
                                        runId,
                                        tenantId,
                                        asOf,
                                        purge.WorkItem,
                                        cancellationToken
                                    )
                                    .ConfigureAwait(false),
                                AnonymiseWorkItem anonymise => await anonymiseBatchStore
                                    .ExecuteEntityAsync(
                                        registry.CohortSchema,
                                        runId,
                                        tenantId,
                                        asOf,
                                        anonymise.WorkItem,
                                        cancellationToken
                                    )
                                    .ConfigureAwait(false),
                                _ => throw new InvalidOperationException(
                                    $"Unsupported erasure work item '{item.GetType().FullName}'."
                                ),
                            };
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

        return new ErasurePipelineResult(runId, startedAt, completedAt, counts, entityFailures);
    }

    private (
        RetentionExecutionContext ExecutionContext,
        TenantContext? TenantContext,
        Guid? TenantId,
        IReadOnlyList<RetainedEntityMetadata> Entities
    ) ResolveScope(ErasurePipelineRequest request, IRetentionRegistry registry)
    {
        IEnumerable<RetainedEntityMetadata> tenancyEntities;
        RetentionExecutionContext executionContext;
        TenantContext? tenantContext;
        Guid? tenantId;

        if (request.Tenant is { } tenant)
        {
            if (options.TenancyMode == TenancyMode.SingleTenant)
            {
                throw new InvalidOperationException(
                    "Tenanted erasure requests are not allowed when Cohort is configured for SingleTenant mode."
                );
            }

            if (tenant.Id == Guid.Empty)
            {
                throw new ArgumentException("Tenant.Id cannot be empty.", nameof(request));
            }

            executionContext = new RetentionExecutionContext.Tenant(tenant.Id);
            tenantContext = tenant;
            tenantId = tenant.Id;
            tenancyEntities = registry.Entities.Where(e => !e.IsTenantless);
        }
        else
        {
            executionContext = new RetentionExecutionContext.System(
                RetentionSystemWork.TenantlessPass
            );
            tenantContext = null;
            tenantId = null;
            tenancyEntities =
                options.TenancyMode == TenancyMode.SingleTenant
                    ? registry.Entities
                    : registry.Entities.Where(e => e.IsTenantless);
        }

        var matchingEntities = tenancyEntities
            .Where(e =>
                e.ErasureSubjectColumns.Any(c =>
                    string.Equals(c.Kind, request.Scope.Kind, StringComparison.Ordinal)
                )
            )
            .ToList();

        return (executionContext, tenantContext, tenantId, matchingEntities);
    }

    private abstract record ErasureWorkItem(RetainedEntityMetadata Entity);

    private sealed record PurgeWorkItem(PurgeEntityWorkItem WorkItem)
        : ErasureWorkItem(WorkItem.Entity);

    private sealed record AnonymiseWorkItem(AnonymiseEntityWorkItem WorkItem)
        : ErasureWorkItem(WorkItem.Entity);
}
