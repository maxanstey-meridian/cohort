using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record SoftDeleteEntityWorkItem(
    RetainedEntityMetadata Entity,
    RetentionRule Rule,
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate,
    string MarkerPropertyName,
    IReadOnlyList<ColumnAssignment> Assignments,
    TimeZoneInfo? TimeZone = null
);

internal interface ISoftDeleteBatchStore
{
    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
        CancellationToken cancellationToken = default
    );
}
