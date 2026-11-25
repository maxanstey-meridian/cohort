using Cohort.Application;
using Cohort.Domain;

namespace Cohort.Modules.Erasure.Infrastructure;

internal sealed class StubRetentionErasure : IRetentionErasure
{
    public Task<ErasureResult> ExecuteAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    ) => throw new NotImplementedException("Not implemented: slice 'erasure'");
}
