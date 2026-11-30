namespace Cohort.Domain;

/// <summary>Describes an active legal or operational hold on a retained row.</summary>
/// <param name="HoldId">The unique identifier for the hold.</param>
/// <param name="Row">The retained row protected by the hold.</param>
/// <param name="Reason">The recorded reason for placing the hold.</param>
/// <param name="CreatedAt">The UTC timestamp when the hold was placed.</param>
/// <param name="ExpiresAt">The optional UTC expiry timestamp for the hold.</param>
public sealed record RetentionHold(
    Guid HoldId,
    RetainedRow Row,
    string Reason,
    DateTimeOffset CreatedAt,
    DateTimeOffset? ExpiresAt
);
