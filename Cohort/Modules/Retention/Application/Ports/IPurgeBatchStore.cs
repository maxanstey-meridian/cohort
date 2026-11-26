using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record PurgeEntityWorkItem(
    RetainedEntityMetadata Entity,
    RetentionRule Rule,
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate
);

internal sealed record PurgeSweepPlan(
    string CohortSchema,
    Guid? TenantId,
    DateTimeOffset AsOf,
    IReadOnlyList<PurgeEntityWorkItem> Entities
);

internal sealed record PurgeSweepRunOutcome(
    Guid SweepId,
    DateTimeOffset StartedAt,
    DateTimeOffset CompletedAt,
    IReadOnlyList<EntitySweepCount> Counts
);

internal interface IPurgeBatchStore
{
    public Task<PurgeSweepRunOutcome> ExecuteAsync(
        PurgeSweepPlan plan,
        CancellationToken cancellationToken = default
    );
}
