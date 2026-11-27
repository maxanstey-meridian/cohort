using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record ErasureFilter(
    IReadOnlyList<ErasureSubjectColumnMetadata> SubjectColumns,
    object SubjectValue,
    bool HasLegalMinCutoff
);

internal sealed record PurgeEntityWorkItem(
    RetainedEntityMetadata Entity,
    RetentionRule Rule,
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate,
    IReadOnlyList<BlockingForeignKeyPath> BlockingPaths,
    ErasureFilter? ErasureFilter = null,
    bool RecordRowKeys = true,
    TimeZoneInfo? TimeZone = null
);

internal interface IPurgeBatchStore
{
    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        PurgeEntityWorkItem item,
        CancellationToken cancellationToken = default
    );
}
