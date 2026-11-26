using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

internal sealed class RetentionSweepService(
    ICohortReadiness readiness,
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
        var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);

        var workItems = new List<PurgeEntityWorkItem>(inScopeEntities.Count);
        var entityFailures = new List<string>();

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
                throw new NotImplementedException("Not implemented: slice 'sweep-strategies'");
            }

            if (
                entity.MappingKind != EntityMappingKind.Plain
                || entity.TableName is null
                || entity.Schema is null
            )
            {
                throw new NotImplementedException("Not implemented: slice 'sweep-purge'");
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
                new PurgeEntityWorkItem(entity, rule, effectiveCutoffUtc, effectiveCutoffDate)
            );
        }

        var plan = new PurgeSweepPlan(registry.CohortSchema, tenantId, asOf, workItems);

        PurgeSweepRunOutcome? outcome = null;
        await executionScope
            .RunAsync(
                executionContext,
                async () =>
                {
                    outcome = await purgeBatchStore
                        .ExecuteAsync(plan, cancellationToken)
                        .ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        return new RetentionSweepResult(
            outcome!.SweepId,
            outcome.StartedAt,
            outcome.CompletedAt,
            outcome.Counts,
            entityFailures
        );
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
