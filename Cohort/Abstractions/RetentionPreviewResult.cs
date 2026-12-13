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
)
{
    /// <summary>
    /// Gets the combined erasure blocking reasons observed across <see cref="Counts"/> and
    /// <see cref="EntityFailures"/>.
    /// </summary>
    public ErasureBlockReason ErasureBlockReasons
    {
        get
        {
            var reasons = ErasureBlockReason.None;
            if (EntityFailures.Count > 0)
            {
                reasons |= ErasureBlockReason.EntityFailure;
            }

            for (var i = 0; i < Counts.Count; i++)
            {
                var count = Counts[i];
                if (count.HeldCount > 0)
                {
                    reasons |= ErasureBlockReason.Held;
                }

                if (count.CurrentlyBlockedCount > 0)
                {
                    reasons |= ErasureBlockReason.ForeignKeyBlocked;
                }

                if (count.RetainedCount > 0)
                {
                    reasons |= ErasureBlockReason.LegalMinRetained;
                }
            }

            return reasons;
        }
    }

    /// <summary>
    /// Gets a value indicating whether an erasure preview encountered no blocking reasons.
    /// </summary>
    public bool WouldCompleteErasure => ErasureBlockReasons == ErasureBlockReason.None;
}
