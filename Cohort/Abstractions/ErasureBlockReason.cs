namespace Cohort.Domain;

/// <summary>Identifies why a data-subject erasure cannot complete right now.</summary>
/// <remarks>
/// <see cref="ErasureCheckResult.BlockReason"/> carries either <see cref="None"/> or the single
/// first blocking reason encountered, whereas
/// <see cref="RetentionPreviewResult.ErasureBlockReasons"/> carries the bitwise combination of all
/// blocking reasons across every previewed entity.
/// </remarks>
[Flags]
public enum ErasureBlockReason
{
    /// <summary>No erasure blockers were found.</summary>
    None = 0,

    /// <summary>At least one eligible, due row is protected by an active legal hold.</summary>
    Held = 1 << 0,

    /// <summary>
    /// At least one eligible, due purge row is blocked by a referencing foreign-key constraint or a
    /// protected cascade-reachable child row.
    /// </summary>
    ForeignKeyBlocked = 1 << 1,

    /// <summary>
    /// At least one eligible row is still within its positive legal-minimum retention period (or
    /// has a <see langword="null"/> anchor under a positive legal minimum).
    /// </summary>
    LegalMinRetained = 1 << 2,

    /// <summary>
    /// At least one in-scope entity could not be planned or evaluated (for example, a missing
    /// retention rule or invalid anonymisation metadata).
    /// </summary>
    EntityFailure = 1 << 3,
}
