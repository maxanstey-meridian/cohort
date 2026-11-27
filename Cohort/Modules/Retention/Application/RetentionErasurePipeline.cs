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

        var scope = RetentionRunPipeline.ResolveScope(
            request.Tenant,
            options.TenancyMode,
            registry,
            "erasure",
            nameof(request)
        );
        var inScopeEntities = scope
            .Entities.Where(e =>
                e.ErasureSubjectColumns.Any(c =>
                    string.Equals(c.Kind, request.Scope.Kind, StringComparison.Ordinal)
                )
            )
            .ToList();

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
                    var hasActiveCallerTransaction = await callerTransactionCheck
                        .HasActiveCallerTransactionAsync(cancellationToken)
                        .ConfigureAwait(false);

                    if (
                        request.Transaction == ErasureTransaction.Caller
                        && !hasActiveCallerTransaction
                    )
                    {
                        throw new InvalidOperationException(
                            "ErasureTransaction.Caller requires an active PostgreSQL transaction on the DbContext or connection."
                        );
                    }

                    if (
                        request.Transaction == ErasureTransaction.Owned
                        && hasActiveCallerTransaction
                    )
                    {
                        throw new InvalidOperationException(
                            "ErasureTransaction.Owned cannot execute inside an active caller transaction; pass ErasureTransaction.Caller to enlist in it."
                        );
                    }

                    var workItems = new List<ErasureWorkItem>(inScopeEntities.Count);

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

                        var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(
                            entity,
                            scope.TenantId
                        );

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

                    outcome = await RetentionRunPipeline
                        .ExecuteRunAsync(
                            registry,
                            scope.TenantId,
                            "erasure",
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
                                        $"Unsupported erasure work item '{item.GetType().FullName}'."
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
                "Retention erasure execution scope completed without producing a run outcome."
            );
        }

        return new ErasurePipelineResult(
            outcome.RunId,
            outcome.StartedAt,
            outcome.CompletedAt,
            outcome.Counts,
            entityFailures
        );
    }

    private abstract record ErasureWorkItem(RetainedEntityMetadata Entity);

    private sealed record PurgeWorkItem(PurgeEntityWorkItem WorkItem)
        : ErasureWorkItem(WorkItem.Entity);

    private sealed record AnonymiseWorkItem(AnonymiseEntityWorkItem WorkItem)
        : ErasureWorkItem(WorkItem.Entity);
}
