using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record AnonymiseEntityWorkItem(
    RetainedEntityMetadata Entity,
    RetentionRule Rule,
    DateTimeOffset EffectiveCutoffUtc,
    DateOnly EffectiveCutoffDate,
    string AnonymisedAtPropertyName,
    IReadOnlyList<ColumnAssignment> HookAssignments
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
