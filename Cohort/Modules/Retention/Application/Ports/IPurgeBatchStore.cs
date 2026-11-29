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
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate,
    IReadOnlyList<BlockingForeignKeyGraph> BlockingGraphs,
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
