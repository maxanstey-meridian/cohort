namespace Cohort.Domain;

/// <summary>Describes a request to place a legal or operational hold on a retained row.</summary>
/// <param name="HoldId">The unique identifier for the hold.</param>
/// <param name="Row">The retained row to protect.</param>
/// <param name="Reason">The recorded reason for placing the hold.</param>
/// <param name="ExpiresAt">The optional UTC expiry timestamp for the hold.</param>
public sealed record PlaceHoldRequest(
    Guid HoldId,
    RetainedRow Row,
    string Reason,
    DateTimeOffset? ExpiresAt = null
);
