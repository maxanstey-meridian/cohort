using Cohort.Application;
using Cohort.Domain;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class StubRetentionSweep : IRetentionSweep
{
    public Task<RetentionSweepResult> ExecuteAsync(
        RetentionSweepRequest request,
        CancellationToken cancellationToken = default
    ) => throw new NotImplementedException("Not implemented: slice 'sweep-purge'");
}
