namespace Cohort.Domain;

/// <summary>
/// Summarizes row counts processed for a single retained entity during a sweep or erasure.
/// </summary>
/// <param name="EntityType">The CLR entity type processed.</param>
/// <param name="Category">The retention category of the entity.</param>
/// <param name="TenantId">The optional tenant identifier for the pass.</param>
/// <param name="Strategy">The retirement strategy applied.</param>
/// <param name="Affected">The number of rows retired.</param>
/// <param name="HeldCount">The number of due rows protected by an active hold.</param>
/// <param name="SkippedCount">
/// The number of due rows skipped due to row-level lock contention.
/// </param>
/// <param name="NullAnchorCount">
/// The number of rows skipped because their anchor timestamp was null.
/// </param>
/// <param name="RetainedCount">The number of rows not yet due for retirement.</param>
/// <param name="DeferredCount">
/// The number of batches or table passes deferred due to a lock timeout, deadlock, or
/// serialization conflict.
/// </param>
/// <param name="BlockedCount">
/// The number of rows blocked by referencing rows under a restricting foreign key or by a protected
/// child reachable via <c>ON DELETE CASCADE</c>.
/// </param>
public sealed record EntitySweepCount(
    Type EntityType,
    string Category,
    Guid? TenantId,
    RetentionStrategy Strategy,
    long Affected,
    long HeldCount,
    long SkippedCount,
    long NullAnchorCount,
    long RetainedCount,
    long DeferredCount,
    long BlockedCount
);
