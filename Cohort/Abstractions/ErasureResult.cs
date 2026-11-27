namespace Cohort.Domain;

/// <summary>Reports the outcome of a data-subject erasure request.</summary>
/// <param name="SweepId">The unique identifier for the erasure run.</param>
/// <param name="StartedAt">The timestamp when the erasure began.</param>
/// <param name="CompletedAt">The timestamp when the erasure finished.</param>
/// <param name="Scope">The data-subject scope targeted by the erasure.</param>
/// <param name="Counts">Per-entity row counts produced during the erasure.</param>
/// <param name="EntityFailures">
/// Failure messages recorded for entities that could not be processed.
/// </param>
/// <param name="Complete">
/// Whether all matching rows were retired without holds, blocks, skips, deferrals,
/// legal-minimum retentions, or failures.
/// </param>
public sealed record ErasureResult(
    Guid SweepId,
    DateTimeOffset StartedAt,
    DateTimeOffset CompletedAt,
    ErasureScope Scope,
    IReadOnlyList<EntitySweepCount> Counts,
    IReadOnlyList<string> EntityFailures,
    bool Complete
);
