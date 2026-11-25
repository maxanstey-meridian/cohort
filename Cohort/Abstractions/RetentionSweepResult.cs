namespace Cohort.Domain;

/// <summary>Reports the outcome of a completed retention sweep.</summary>
/// <param name="SweepId">The unique identifier for the sweep run.</param>
/// <param name="StartedAt">The UTC timestamp when the sweep began.</param>
/// <param name="CompletedAt">The UTC timestamp when the sweep finished.</param>
/// <param name="Counts">Per-entity row counts produced during the sweep.</param>
/// <param name="EntityFailures">
/// Failure messages recorded for entities that could not be processed.
/// </param>
public sealed record RetentionSweepResult(
    Guid SweepId,
    DateTimeOffset StartedAt,
    DateTimeOffset CompletedAt,
    IReadOnlyList<EntitySweepCount> Counts,
    IReadOnlyList<string> EntityFailures
);
