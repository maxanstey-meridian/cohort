using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

/// <summary>
/// Application service implementing <see cref="Cohort.Application.IRetentionErasure"/>: selects
/// retained entities matching an <c>[ErasureSubject]</c> kind, overrides soft delete to strict
/// purge or anonymise, enforces positive <c>LegalMin</c>, holds, and unsafe FKs, and delegates to
/// <see cref="RetentionRunPipeline"/> with count-only ledger logging (zero
/// <c>retention_run_rows</c>).
/// </summary>
internal sealed class RetentionErasureService(
    ICohortReadiness readiness,
    RetentionRunPipeline runPipeline,
    IRetentionExecutionScope executionScope,
    CohortOptions options,
    TimeProvider timeProvider,
    IAnonymiseValueFactoryResolver factoryResolver,
    ICallerTransactionCheck callerTransactionCheck,
    IRetentionRuleProvider? ruleProvider = null
) : IRetentionErasure
{
    public async Task<ErasureResult> ExecuteAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Scope.Kind, nameof(request));

        if (!Enum.IsDefined(request.Transaction))
        {
            throw new ArgumentOutOfRangeException(
                nameof(request),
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
                nameof(request)
            ),
        };

        RetentionRunPipeline.ValidateTenant(
            tenant,
            options.TenancyMode,
            "erasure",
            nameof(request)
        );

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

        var asOf = request.At ?? timeProvider.GetUtcNow();
        var timeZone = CohortTimeZone.Resolve(options.TimeZone);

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

                    outcome = await runPipeline
                        .ExecuteRunAsync(
                            registry,
                            scope.TenantId,
                            "erasure",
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
                "Retention erasure execution scope completed without producing a run outcome."
            );
        }

        var complete =
            entityFailures.Count == 0
            && outcome.Counts.All(count =>
                count.HeldCount == 0
                && count.BlockedCount == 0
                && count.SkippedCount == 0
                && count.DeferredCount == 0
                && count.RetainedCount == 0
            );

        return new ErasureResult(
            outcome.RunId,
            outcome.StartedAt,
            outcome.CompletedAt,
            request.Scope,
            outcome.Counts,
            entityFailures,
            complete
        );
    }
}
