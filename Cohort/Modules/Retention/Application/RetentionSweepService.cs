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
    ISoftDeleteBatchStore softDeleteBatchStore,
    IAnonymiseBatchStore anonymiseBatchStore,
    IRetentionExecutionScope executionScope,
    CohortOptions options,
    TimeProvider timeProvider,
    IAnonymiseValueFactoryResolver factoryResolver,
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
                    var workItems = new List<SweepWorkItem>(inScopeEntities.Count);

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

                        var scopedTenantId =
                            tenantId is not null
                            && !entity.IsTenantless
                            && entity.TenantColumn is not null
                                ? tenantId
                                : null;

                        switch (rule.Strategy)
                        {
                            case RetentionStrategy.Purge:
                                workItems.Add(
                                    new PurgeWorkItem(
                                        new PurgeEntityWorkItem(
                                            entity,
                                            rule,
                                            effectiveCutoffUtc,
                                            effectiveCutoffDate,
                                            BlockingPaths: []
                                        )
                                    )
                                );
                                break;

                            case RetentionStrategy.SoftDelete:
                                if (
                                    TryBuildSoftDeleteWorkItem(
                                        entity,
                                        rule,
                                        effectiveCutoffUtc,
                                        effectiveCutoffDate,
                                        scopedTenantId,
                                        asOf,
                                        timeZone,
                                        entityFailures,
                                        out var softDeleteWorkItem
                                    )
                                )
                                {
                                    workItems.Add(new SoftDeleteWorkItem(softDeleteWorkItem));
                                }

                                break;

                            case RetentionStrategy.Anonymise:
                                if (
                                    TryBuildAnonymiseWorkItem(
                                        entity,
                                        rule,
                                        effectiveCutoffUtc,
                                        effectiveCutoffDate,
                                        scopedTenantId,
                                        asOf,
                                        timeZone,
                                        entityFailures,
                                        out var anonymiseWorkItem
                                    )
                                )
                                {
                                    workItems.Add(new AnonymiseWorkItem(anonymiseWorkItem));
                                }

                                break;

                            default:
                                entityFailures.Add(
                                    $"Unsupported retention strategy '{rule.Strategy}' for entity '{entity.EntityType.Name}'."
                                );
                                break;
                        }
                    }

                    var fkGraph = await foreignKeyGraphReader
                        .ReadAsync(registry, cancellationToken)
                        .ConfigureAwait(false);

                    var workItemsByEntityId = new Dictionary<Guid, SweepWorkItem>(workItems.Count);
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

                    var orderedWorkItems = new List<SweepWorkItem>(workItems.Count);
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
                                SoftDeleteWorkItem softDelete => await softDeleteBatchStore
                                    .ExecuteEntityAsync(
                                        registry.CohortSchema,
                                        runId,
                                        tenantId,
                                        asOf,
                                        softDelete.WorkItem,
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
                                    $"Unsupported sweep work item '{item.GetType().FullName}'."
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

        return new RetentionSweepResult(runId, startedAt, completedAt, counts, entityFailures);
    }

    private bool TryBuildSoftDeleteWorkItem(
        RetainedEntityMetadata entity,
        RetentionRule rule,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        List<string> entityFailures,
        out SoftDeleteEntityWorkItem workItem
    )
    {
        workItem = null!;

        if (options.SoftDeleteWriter is not { } writer)
        {
            entityFailures.Add(
                $"SoftDelete strategy for entity '{entity.EntityType.Name}' requires a configured ISoftDeleteWriter."
            );
            return false;
        }

        if (string.IsNullOrWhiteSpace(writer.MarkerPropertyName))
        {
            entityFailures.Add(
                $"SoftDelete writer for entity '{entity.EntityType.Name}' has an empty MarkerPropertyName."
            );
            return false;
        }

        if (!HasMappedProperty(entity, writer.MarkerPropertyName))
        {
            entityFailures.Add(
                $"SoftDelete marker property '{writer.MarkerPropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
            );
            return false;
        }

        var assignments = writer.GetAssignments(
            new ColumnAssignmentContext(entity.EntityType, entity.Category, scopedTenantId, asOf)
        );
        if (assignments is null || assignments.Count == 0)
        {
            entityFailures.Add(
                $"SoftDelete writer returned no column assignments for entity '{entity.EntityType.Name}'."
            );
            return false;
        }

        var targetsMarkerProperty = false;
        for (var i = 0; i < assignments.Count; i++)
        {
            var assignment = assignments[i];
            if (assignment is null || string.IsNullOrWhiteSpace(assignment.PropertyName))
            {
                entityFailures.Add(
                    $"SoftDelete writer returned a column assignment with an empty property name for entity '{entity.EntityType.Name}'."
                );
                return false;
            }

            if (!HasMappedProperty(entity, assignment.PropertyName))
            {
                entityFailures.Add(
                    $"SoftDelete assignment property '{assignment.PropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                );
                return false;
            }

            if (StringComparer.Ordinal.Equals(assignment.PropertyName, writer.MarkerPropertyName))
            {
                targetsMarkerProperty = true;
            }
        }

        if (!targetsMarkerProperty)
        {
            entityFailures.Add(
                $"SoftDelete writer for entity '{entity.EntityType.Name}' did not include a column assignment targeting marker property '{writer.MarkerPropertyName}'."
            );
            return false;
        }

        workItem = new SoftDeleteEntityWorkItem(
            entity,
            rule,
            effectiveCutoffUtc,
            effectiveCutoffDate,
            writer.MarkerPropertyName,
            assignments,
            timeZone
        );
        return true;
    }

    private bool TryBuildAnonymiseWorkItem(
        RetainedEntityMetadata entity,
        RetentionRule rule,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        List<string> entityFailures,
        out AnonymiseEntityWorkItem workItem
    )
    {
        workItem = null!;

        var anonymisedAtPropertyName = entity.AnonymisedAtPropertyName
            ?? options.AnonymisedAtPropertyName;
        if (string.IsNullOrWhiteSpace(anonymisedAtPropertyName))
        {
            entityFailures.Add(
                $"Anonymise strategy for entity '{entity.EntityType.Name}' requires a [RetentionAnonymisedAt] property or configured AnonymisedAtPropertyName."
            );
            return false;
        }

        if (!HasMappedProperty(entity, anonymisedAtPropertyName))
        {
            entityFailures.Add(
                $"Anonymise marker property '{anonymisedAtPropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
            );
            return false;
        }

        IReadOnlyList<ColumnAssignment> hookAssignments = [];
        if (options.AnonymiseUpdateHook is { } hook)
        {
            hookAssignments = hook.GetAssignments(
                new ColumnAssignmentContext(
                    entity.EntityType,
                    entity.Category,
                    scopedTenantId,
                    asOf
                )
            ) ?? [];

            for (var i = 0; i < hookAssignments.Count; i++)
            {
                var assignment = hookAssignments[i];
                if (assignment is null || string.IsNullOrWhiteSpace(assignment.PropertyName))
                {
                    entityFailures.Add(
                        $"Anonymise update hook returned a column assignment with an empty property name for entity '{entity.EntityType.Name}'."
                    );
                    return false;
                }

                if (!HasMappedProperty(entity, assignment.PropertyName))
                {
                    entityFailures.Add(
                        $"Anonymise update hook property '{assignment.PropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                    );
                    return false;
                }
            }
        }

        var resolvedFactories = new Dictionary<Type, IAnonymiseValueFactory>();
        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            if (member.Kind != AnonymiseMemberKind.Factory)
            {
                continue;
            }

            if (member.FactoryType is null)
            {
                entityFailures.Add(
                    $"Anonymise member '{member.PropertyName}' on entity '{entity.EntityType.Name}' has no factory type configured."
                );
                return false;
            }

            if (resolvedFactories.ContainsKey(member.FactoryType))
            {
                continue;
            }

            try
            {
                resolvedFactories[member.FactoryType] = factoryResolver.Resolve(member.FactoryType);
            }
            catch (Exception ex)
            {
                entityFailures.Add(
                    $"Anonymise factory '{member.FactoryType.Name}' for member '{member.PropertyName}' on entity '{entity.EntityType.Name}' could not be resolved: {ex.Message}"
                );
                return false;
            }
        }

        workItem = new AnonymiseEntityWorkItem(
            entity,
            rule,
            effectiveCutoffUtc,
            effectiveCutoffDate,
            anonymisedAtPropertyName,
            hookAssignments,
            timeZone,
            resolvedFactories
        );
        return true;
    }

    private static bool HasMappedProperty(RetainedEntityMetadata entity, string propertyName)
    {
        if (!entity.MappedProperties.ContainsKey(propertyName))
        {
            return false;
        }

        if (entity.MappingKind == EntityMappingKind.Tpc)
        {
            for (var i = 0; i < entity.PhysicalTables.Count; i++)
            {
                var target = entity.PhysicalTables[i];
                if (
                    target.MappedProperties is null
                    || !target.MappedProperties.ContainsKey(propertyName)
                )
                {
                    return false;
                }
            }
        }

        return true;
    }

    private abstract record SweepWorkItem(RetainedEntityMetadata Entity);

    private sealed record PurgeWorkItem(PurgeEntityWorkItem WorkItem)
        : SweepWorkItem(WorkItem.Entity);

    private sealed record SoftDeleteWorkItem(SoftDeleteEntityWorkItem WorkItem)
        : SweepWorkItem(WorkItem.Entity);

    private sealed record AnonymiseWorkItem(AnonymiseEntityWorkItem WorkItem)
        : SweepWorkItem(WorkItem.Entity);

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
