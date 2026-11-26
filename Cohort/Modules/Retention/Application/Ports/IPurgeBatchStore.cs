using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record PurgeEntityWorkItem(
    RetainedEntityMetadata Entity,
    RetentionRule Rule,
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate
);

internal interface IPurgeBatchStore
{
    public Task EnsureTablesSupportedAsync(
        IReadOnlyList<RetainedEntityMetadata> entities,
        CancellationToken cancellationToken = default
    );

    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        CancellationToken cancellationToken = default
    );
}
