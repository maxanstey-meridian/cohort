using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal interface IRetentionRunLedger
{
    public Task<Guid> BeginRunAsync(
        string cohortSchema,
        Guid? tenantId,
        string runKind,
        DateTimeOffset startedAt,
        CancellationToken cancellationToken = default
    );

    public Task RecordEntitySummaryAsync(
        string cohortSchema,
        Guid runId,
        RetainedEntityMetadata entity,
        EntitySweepCount count,
        CancellationToken cancellationToken = default
    );

    public Task CompleteRunAsync(
        string cohortSchema,
        Guid runId,
        DateTimeOffset completedAt,
        CancellationToken cancellationToken = default
    );

    public Task FailRunAsync(
        string cohortSchema,
        Guid runId,
        DateTimeOffset failedAt,
        CancellationToken cancellationToken = default
    );
}
