namespace Cohort.Domain;

/// <summary>
/// Represents a persisted hold protecting a retained row from retirement or deletion.
/// </summary>
/// <param name="HoldId">The unique identifier of the hold.</param>
/// <param name="EntityId">The stable retention entity identifier of the held row.</param>
/// <param name="RecordKey">The encoded primary key text of the held row.</param>
/// <param name="TenantId">The optional tenant identifier owning the held row.</param>
/// <param name="Reason">The recorded reason for the hold.</param>
/// <param name="CreatedAt">The timestamp when the hold was created.</param>
/// <param name="ExpiresAt">The optional timestamp when the hold expires.</param>
/// <param name="RemovedAt">The optional timestamp when the hold was removed.</param>
public sealed record RetentionHold(
    Guid HoldId,
    Guid EntityId,
    string RecordKey,
    Guid? TenantId,
    string Reason,
    DateTimeOffset CreatedAt,
    DateTimeOffset? ExpiresAt,
    DateTimeOffset? RemovedAt
);
