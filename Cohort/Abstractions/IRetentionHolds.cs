using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Manages legal and operational holds on retained rows.</summary>
public interface IRetentionHolds
{
    /// <summary>Places a hold on the requested retained row.</summary>
    public Task<PlaceHoldOutcome> PlaceAsync(
        PlaceHoldRequest request,
        CancellationToken cancellationToken = default
    );

    /// <summary>Removes an existing hold by its identifier.</summary>
    public Task RemoveAsync(
        Guid holdId,
        TenantContext? tenant = null,
        CancellationToken cancellationToken = default
    );
}
