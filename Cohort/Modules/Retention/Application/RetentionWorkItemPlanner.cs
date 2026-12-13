using System.Diagnostics.CodeAnalysis;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

/// <summary>
/// Shared request validation, rule resolution, cutoff calculation, and strategy work-item
/// construction for live sweeps, data-subject erasure, and read-only previews.
/// </summary>
internal static class RetentionWorkItemPlanner
{
    internal static TenantContext? ExtractSweepTenant(
        RetentionSweepRequest request,
        TenancyMode tenancyMode,
        string paramName
    )
    {
        ArgumentNullException.ThrowIfNull(request, paramName);

        var tenant = request switch
        {
            RetentionSweepRequest.TenantedRequest tenanted => tenanted.Tenant,
            RetentionSweepRequest.UntenantedRequest => null,
            _ => throw new ArgumentException(
                $"Unsupported sweep request type '{request.GetType().FullName}'.",
                paramName
            ),
        };

        RetentionRunPipeline.ValidateTenant(tenant, tenancyMode, "sweep", paramName);
        return tenant;
    }

    internal static TenantContext? ValidateAndExtractErasureTenant(
        RetentionErasureRequest request,
        TenancyMode tenancyMode,
        string paramName
    )
    {
        ArgumentNullException.ThrowIfNull(request, paramName);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Scope.Kind, paramName);

        if (!Enum.IsDefined(request.Transaction))
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                request.Transaction,
                $"Unsupported erasure transaction mode '{request.Transaction}'."
            );
        }

        var tenant = request switch
        {
            RetentionErasureRequest.TenantedRequest tenanted => tenanted.Tenant,
            RetentionErasureRequest.UntenantedRequest => null,
            _ => throw new ArgumentException(
                $"Unsupported erasure request type '{request.GetType().FullName}'.",
                paramName
            ),
        };

        RetentionRunPipeline.ValidateTenant(tenant, tenancyMode, "erasure", paramName);
        return tenant;
    }

    internal static async Task<IReadOnlyList<RetentionWorkItem>> BuildSweepWorkItemsAsync(
        RetentionRunScope scope,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        CohortOptions options,
        IAnonymiseValueFactoryResolver factoryResolver,
        IRetentionRuleProvider ruleProvider,
        List<string> entityFailures,
        CancellationToken cancellationToken
    )
    {
        var workItems = new List<RetentionWorkItem>(scope.Entities.Count);

        foreach (var entity in scope.Entities)
        {
            var resolutionContext = new RetentionResolutionContext(
                entity.Category,
                scope.TenantContext,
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

            var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(entity, scope.TenantId);

            switch (rule.Strategy)
            {
                case RetentionStrategy.Purge:
                    workItems.Add(
                        new PurgeRetentionWorkItem(
                            new PurgeEntityWorkItem(
                                entity,
                                effectiveCutoffUtc,
                                effectiveCutoffDate,
                                BlockingGraphs: []
                            )
                        )
                    );
                    break;

                case RetentionStrategy.SoftDelete:
                    if (
                        TryBuildSoftDeleteWorkItem(
                            entity,
                            effectiveCutoffUtc,
                            effectiveCutoffDate,
                            scopedTenantId,
                            asOf,
                            timeZone,
                            options,
                            entityFailures,
                            out var softDeleteWorkItem
                        )
                    )
                    {
                        workItems.Add(new SoftDeleteRetentionWorkItem(softDeleteWorkItem));
                    }

                    break;

                case RetentionStrategy.Anonymise:
                    if (
                        AnonymiseWorkItemBuilder.TryBuild(
                            entity,
                            effectiveCutoffUtc,
                            effectiveCutoffDate,
                            scopedTenantId,
                            asOf,
                            timeZone,
                            options,
                            factoryResolver,
                            entityFailures,
                            out var anonymiseWorkItem
                        )
                    )
                    {
                        workItems.Add(new AnonymiseRetentionWorkItem(anonymiseWorkItem));
                    }

                    break;

                default:
                    entityFailures.Add(
                        $"Unsupported retention strategy '{rule.Strategy}' for entity '{entity.EntityType.Name}'."
                    );
                    break;
            }
        }

        return workItems;
    }

    internal static async Task<IReadOnlyList<RetentionWorkItem>> BuildErasureWorkItemsAsync(
        RetentionRunScope scope,
        ErasureScope erasureScope,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        CohortOptions options,
        IAnonymiseValueFactoryResolver factoryResolver,
        IRetentionRuleProvider ruleProvider,
        List<string> entityFailures,
        CancellationToken cancellationToken,
        Action<RetainedEntityMetadata, string>? onEntityFailure = null,
        bool stopOnFirstFailure = false
    )
    {
        var inScopeEntities = scope
            .Entities.Where(e =>
                e.ErasureSubjectColumns.Any(c =>
                    string.Equals(c.Kind, erasureScope.Kind, StringComparison.Ordinal)
                )
            )
            .ToList();

        var workItems = new List<RetentionWorkItem>(inScopeEntities.Count);

        foreach (var entity in inScopeEntities)
        {
            var resolutionContext = new RetentionResolutionContext(
                entity.Category,
                scope.TenantContext,
                asOf
            );
            var rule = await ruleProvider
                .ResolveAsync(resolutionContext, cancellationToken)
                .ConfigureAwait(false);

            if (rule is null)
            {
                var failureMessage =
                    $"No retention rule resolved for category '{entity.Category}' (entity '{entity.EntityType.Name}').";
                entityFailures.Add(failureMessage);
                onEntityFailure?.Invoke(entity, failureMessage);
                if (stopOnFirstFailure)
                {
                    return workItems;
                }

                continue;
            }

            var hasLegalMinCutoff = rule.LegalMin is { } lm && lm != RetentionPeriod.Zero;
            var legalMinCutoffUtc = hasLegalMinCutoff
                ? CalendarCutoff.Compute(asOf, rule.LegalMin!, timeZone)
                : default;
            var legalMinCutoffDate = hasLegalMinCutoff
                ? CalendarCutoff.ComputeDate(asOf, rule.LegalMin!, timeZone)
                : default;

            var matchingSubjectColumns = entity
                .ErasureSubjectColumns.Where(c =>
                    string.Equals(c.Kind, erasureScope.Kind, StringComparison.Ordinal)
                )
                .ToList();
            var erasureFilter = new ErasureFilter(
                matchingSubjectColumns,
                erasureScope.Subject,
                hasLegalMinCutoff
            );

            var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(entity, scope.TenantId);

            if (entity.AnonymiseMembers.Count > 0)
            {
                var failuresBefore = entityFailures.Count;
                if (
                    AnonymiseWorkItemBuilder.TryBuild(
                        entity,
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
                    workItems.Add(new AnonymiseRetentionWorkItem(anonymiseWorkItem));
                }
                else if (entityFailures.Count > failuresBefore)
                {
                    for (var i = failuresBefore; i < entityFailures.Count; i++)
                    {
                        onEntityFailure?.Invoke(entity, entityFailures[i]);
                    }

                    if (stopOnFirstFailure)
                    {
                        return workItems;
                    }
                }
            }
            else
            {
                workItems.Add(
                    new PurgeRetentionWorkItem(
                        new PurgeEntityWorkItem(
                            entity,
                            legalMinCutoffUtc,
                            legalMinCutoffDate,
                            BlockingGraphs: [],
                            ErasureFilter: erasureFilter,
                            RecordRowKeys: false,
                            TimeZone: timeZone
                        )
                    )
                );
            }
        }

        return workItems;
    }

    private static bool TryBuildSoftDeleteWorkItem(
        RetainedEntityMetadata entity,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        CohortOptions options,
        List<string> entityFailures,
        [NotNullWhen(true)] out SoftDeleteEntityWorkItem? workItem
    )
    {
        workItem = null;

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

        if (!AnonymiseWorkItemBuilder.HasMappedProperty(entity, writer.MarkerPropertyName))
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

            if (!AnonymiseWorkItemBuilder.HasMappedProperty(entity, assignment.PropertyName))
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
            effectiveCutoffUtc,
            effectiveCutoffDate,
            writer.MarkerPropertyName,
            assignments,
            timeZone
        );
        return true;
    }
}
