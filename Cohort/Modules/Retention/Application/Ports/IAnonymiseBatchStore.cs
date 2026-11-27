using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record AnonymiseEntityWorkItem(
    RetainedEntityMetadata Entity,
    RetentionRule Rule,
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate,
    string AnonymisedAtPropertyName,
    IReadOnlyList<ColumnAssignment> HookAssignments,
    TimeZoneInfo? TimeZone = null,
    IReadOnlyDictionary<Type, IAnonymiseValueFactory>? ResolvedFactories = null,
    ErasureFilter? ErasureFilter = null,
    bool RecordRowKeys = true
);

internal interface IAnonymiseBatchStore
{
    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        AnonymiseEntityWorkItem item,
        CancellationToken cancellationToken = default
    );
}
