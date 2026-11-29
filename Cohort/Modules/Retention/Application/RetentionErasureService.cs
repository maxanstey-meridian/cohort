using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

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
        var tenant = RetentionWorkItemPlanner.ValidateAndExtractErasureTenant(
            request,
            options.TenancyMode,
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

                    var workItems = await RetentionWorkItemPlanner
                        .BuildErasureWorkItemsAsync(
                            scope,
                            request.Scope,
                            asOf,
                            timeZone,
                            options,
                            factoryResolver,
                            ruleProvider,
                            entityFailures,
                            cancellationToken
                        )
                        .ConfigureAwait(false);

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
