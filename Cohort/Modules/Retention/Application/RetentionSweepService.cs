using System.Diagnostics.CodeAnalysis;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

/// <summary>
/// Application service implementing <see cref="Cohort.Application.IRetentionSweep"/>: resolves
/// retention rules per category inside
/// <see cref="Cohort.Application.IRetentionExecutionScope"/>, computes calendar cutoffs, and
/// delegates batched retirement to <see cref="RetentionRunPipeline"/>.
/// </summary>
internal sealed class RetentionSweepService(
    ICohortReadiness readiness,
    RetentionRunPipeline runPipeline,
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

        var tenant = request switch
        {
            RetentionSweepRequest.TenantedRequest tenanted => tenanted.Tenant,
            RetentionSweepRequest.UntenantedRequest => null,
            _ => throw new ArgumentException(
                $"Unsupported sweep request type '{request.GetType().FullName}'.",
                nameof(request)
            ),
        };

        RetentionRunPipeline.ValidateTenant(tenant, options.TenancyMode, "sweep", nameof(request));

        if (ruleProvider is null)
        {
            throw new InvalidOperationException(
                "No IRetentionRuleProvider is registered in the service container."
            );
        }

        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);
        var scope = RetentionRunPipeline.ResolveScope(
            tenant,
            options.TenancyMode,
            registry,
            "sweep",
            nameof(request)
        );

        var asOf = request.At ?? timeProvider.GetUtcNow();
        var timeZone = CohortTimeZone.Resolve(options.TimeZone);

        var entityFailures = new List<string>();
        RetentionRunOutcome? outcome = null;

        await executionScope
            .RunAsync(
                scope.ExecutionContext,
                async () =>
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

                        var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(
                            entity,
                            scope.TenantId
                        );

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
                                        entityFailures,
                                        out var softDeleteWorkItem
                                    )
                                )
                                {
                                    workItems.Add(
                                        new SoftDeleteRetentionWorkItem(softDeleteWorkItem)
                                    );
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
                                    workItems.Add(
                                        new AnonymiseRetentionWorkItem(anonymiseWorkItem)
                                    );
                                }

                                break;

                            default:
                                entityFailures.Add(
                                    $"Unsupported retention strategy '{rule.Strategy}' for entity '{entity.EntityType.Name}'."
                                );
                                break;
                        }
                    }

                    outcome = await runPipeline
                        .ExecuteRunAsync(
                            registry,
                            scope.TenantId,
                            "sweep",
                            asOf,
                            workItems,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        if (outcome is null)
        {
            throw new InvalidOperationException(
                "Retention sweep execution scope completed without producing a run outcome."
            );
        }

        return new RetentionSweepResult(
            outcome.RunId,
            outcome.StartedAt,
            outcome.CompletedAt,
            outcome.Counts,
            entityFailures
        );
    }

    private bool TryBuildSoftDeleteWorkItem(
        RetainedEntityMetadata entity,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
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
