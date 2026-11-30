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

    /// <summary>
    /// Lists all active (unremoved and unexpired) holds currently protecting the requested retained
    /// row, ordered by <see cref="RetentionHold.CreatedAt"/> ascending and then
    /// <see cref="RetentionHold.HoldId"/> ascending.
    /// </summary>
    public Task<IReadOnlyList<RetentionHold>> ListActiveAsync(
        RetainedRow row,
        CancellationToken cancellationToken = default
    );
}
