namespace Cohort.Domain;

/// <summary>
/// Defines the retention duration, retirement strategy, and optional legal minimum for a category.
/// </summary>
/// <param name="Period">The retention duration after which rows become due for retirement.</param>
/// <param name="Strategy">The retirement strategy to apply to due rows.</param>
/// <param name="LegalMin">
/// An optional statutory minimum retention duration that must also have elapsed.
/// </param>
public sealed record RetentionRule(
    RetentionPeriod Period,
    RetentionStrategy Strategy,
    RetentionPeriod? LegalMin = null
);
