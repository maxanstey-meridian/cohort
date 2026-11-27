using Cohort.Application;
using Cohort.Domain;

namespace Cohort.Modules.Retention.Contracts;

internal sealed record ErasurePipelineRequest(
    ErasureScope Scope,
    TenantContext? Tenant,
    DateTimeOffset? At,
    ErasureTransaction Transaction
);

internal sealed record ErasurePipelineResult(
    Guid SweepId,
    DateTimeOffset StartedAt,
    DateTimeOffset CompletedAt,
    IReadOnlyList<EntitySweepCount> Counts,
    IReadOnlyList<string> EntityFailures
);

internal interface IRetentionErasurePipeline
{
    public Task<ErasurePipelineResult> ExecuteAsync(
        ErasurePipelineRequest request,
        CancellationToken cancellationToken = default
    );
}
