namespace Cohort.Domain;

/// <summary>Reports the projected outcome of a read-only retention preview.</summary>
/// <param name="PreviewedAt">The UTC timestamp when the preview was taken.</param>
/// <param name="Counts">Per-entity projected row counts produced by the preview.</param>
/// <param name="EntityFailures">
/// Failure messages recorded for entities that could not be previewed.
/// </param>
/// <param name="Caveats">
/// Cohort-owned caveats describing snapshot and foreign-key-chain limitations of the preview.
/// </param>
public sealed record RetentionPreviewResult(
    DateTimeOffset PreviewedAt,
    IReadOnlyList<EntityPreviewCount> Counts,
    IReadOnlyList<string> EntityFailures,
    IReadOnlyList<string> Caveats
);
