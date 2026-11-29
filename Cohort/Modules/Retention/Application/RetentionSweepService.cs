using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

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
        var tenant = RetentionWorkItemPlanner.ExtractSweepTenant(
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
                    var workItems = await RetentionWorkItemPlanner
                        .BuildSweepWorkItemsAsync(
                            scope,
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
}
