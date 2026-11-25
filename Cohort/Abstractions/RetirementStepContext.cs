namespace Cohort.Domain;

/// <summary>
/// Provides context to an in-transaction retirement step executing for a retiring row.
/// </summary>
/// <param name="SweepId">The unique identifier for the sweep or erasure run.</param>
/// <param name="Category">The retention category of the retiring entity.</param>
/// <param name="Strategy">The retirement strategy being executed.</param>
/// <param name="TenantId">The optional tenant identifier owning the row.</param>
/// <param name="At">The UTC timestamp of the retirement operation.</param>
public sealed record RetirementStepContext(
    Guid SweepId,
    string Category,
    RetentionStrategy Strategy,
    Guid? TenantId,
    DateTimeOffset At
);
