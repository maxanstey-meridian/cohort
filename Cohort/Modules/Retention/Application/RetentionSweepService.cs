using System.Diagnostics.CodeAnalysis;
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

        var tenant = request switch
        {
            RetentionSweepRequest.TenantedRequest tenanted => tenanted.Tenant,
            RetentionSweepRequest.UntenantedRequest => null,
            _ => throw new ArgumentException(
                $"Unsupported sweep request type '{request.GetType().FullName}'.",
                nameof(request)
            ),
        };
        var scope = RetentionRunPipeline.ResolveScope(
            tenant,
            options.TenancyMode,
            registry,
            "sweep",
            nameof(request)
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
        RetentionRunOutcome? outcome = null;

        await executionScope
            .RunAsync(
                scope.ExecutionContext,
                async () =>
                {
                    var workItems = new List<SweepWorkItem>(scope.Entities.Count);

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
                                    AnonymiseWorkItemBuilder.TryBuild(
                                        entity,
                                        rule,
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

                    outcome = await RetentionRunPipeline
                        .ExecuteRunAsync(
                            registry,
                            scope.TenantId,
                            "sweep",
                            workItems,
                            static item => item.Entity,
                            static item => item is PurgeWorkItem,
                            static (item, blockingPaths) =>
                                item is PurgeWorkItem purge
                                    ? new PurgeWorkItem(
                                        purge.WorkItem with
                                        {
                                            BlockingPaths = blockingPaths,
                                        }
                                    )
                                    : item,
                            (runId, item, ct) =>
                                item switch
                                {
                                    PurgeWorkItem purge => purgeBatchStore.ExecuteEntityAsync(
                                        registry.CohortSchema,
                                        runId,
                                        scope.TenantId,
                                        asOf,
                                        purge.WorkItem,
                                        ct
                                    ),
                                    SoftDeleteWorkItem softDelete =>
                                        softDeleteBatchStore.ExecuteEntityAsync(
                                            registry.CohortSchema,
                                            runId,
                                            scope.TenantId,
                                            asOf,
                                            softDelete.WorkItem,
                                            ct
                                        ),
                                    AnonymiseWorkItem anonymise =>
                                        anonymiseBatchStore.ExecuteEntityAsync(
                                            registry.CohortSchema,
                                            runId,
                                            scope.TenantId,
                                            asOf,
                                            anonymise.WorkItem,
                                            ct
                                        ),
                                    _ => throw new InvalidOperationException(
                                        $"Unsupported sweep work item '{item.GetType().FullName}'."
                                    ),
                                },
                            foreignKeyGraphReader,
                            ledger,
                            timeProvider,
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
        RetentionRule rule,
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
            rule,
            effectiveCutoffUtc,
            effectiveCutoffDate,
            writer.MarkerPropertyName,
            assignments,
            timeZone
        );
        return true;
    }

    private abstract record SweepWorkItem(RetainedEntityMetadata Entity);

    private sealed record PurgeWorkItem(PurgeEntityWorkItem WorkItem)
        : SweepWorkItem(WorkItem.Entity);

    private sealed record SoftDeleteWorkItem(SoftDeleteEntityWorkItem WorkItem)
        : SweepWorkItem(WorkItem.Entity);

    private sealed record AnonymiseWorkItem(AnonymiseEntityWorkItem WorkItem)
        : SweepWorkItem(WorkItem.Entity);
}
