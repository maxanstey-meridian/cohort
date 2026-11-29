namespace Cohort.Domain;

/// <summary>
/// Summarizes projected row counts for a single retained entity during a retention preview.
/// </summary>
/// <param name="EntityType">The CLR entity type evaluated.</param>
/// <param name="Category">The retention category of the entity.</param>
/// <param name="TenantId">The optional tenant identifier for the preview pass.</param>
/// <param name="Strategy">The retirement strategy evaluated.</param>
/// <param name="WouldAffect">
/// The number of eligible due rows that are neither held nor currently blocked by foreign keys.
/// </param>
/// <param name="HeldCount">The number of eligible due rows protected by an active hold.</param>
/// <param name="CurrentlyBlockedCount">
/// The number of eligible due, unheld rows currently blocked by referencing rows under a
/// restricting foreign key or by a protected child reachable via <c>ON DELETE CASCADE</c>.
/// </param>
/// <param name="SkippedCount">
/// The number of in-scope rows that fail the strategy's eligibility predicate (for example, already
/// soft-deleted or already anonymised); always <c>0</c> for <see cref="RetentionStrategy.Purge"/>.
/// </param>
/// <param name="NullAnchorCount">
/// The number of eligible rows skipped because their anchor timestamp was null.
/// </param>
/// <param name="RetainedCount">The number of eligible rows not yet due for retirement.</param>
public sealed record EntityPreviewCount(
    Type EntityType,
    string Category,
    Guid? TenantId,
    RetentionStrategy Strategy,
    long WouldAffect,
    long HeldCount,
    long CurrentlyBlockedCount,
    long SkippedCount,
    long NullAnchorCount,
    long RetainedCount
);
