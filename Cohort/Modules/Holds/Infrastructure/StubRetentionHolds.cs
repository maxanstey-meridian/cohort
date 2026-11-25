using Cohort.Application;
using Cohort.Domain;

namespace Cohort.Modules.Holds.Infrastructure;

internal sealed class StubRetentionHolds : IRetentionHolds
{
    public Task<PlaceHoldOutcome> PlaceAsync(
        PlaceHoldRequest request,
        CancellationToken cancellationToken = default
    ) => throw new NotImplementedException("Not implemented: slice 'holds'");

    public Task RemoveAsync(Guid holdId, CancellationToken cancellationToken = default) =>
        throw new NotImplementedException("Not implemented: slice 'holds'");
}
