namespace Cohort.Domain;

/// <summary>
/// Reports the outcome of a short-circuiting, read-only data-subject erasure readiness check.
/// </summary>
/// <param name="CheckedAt">The UTC timestamp when the check was taken.</param>
/// <param name="CanErase">
/// <see langword="true"/> when no erasure blocker was found; otherwise <see langword="false"/>.
/// </param>
/// <param name="BlockReason">
/// <see cref="ErasureBlockReason.None"/> when <paramref name="CanErase"/> is
/// <see langword="true"/>, or the first blocking reason encountered.
/// </param>
/// <param name="BlockingEntityType">
/// The CLR entity type that first blocked erasure, or <see langword="null"/> when
/// <paramref name="CanErase"/> is <see langword="true"/>.
/// </param>
/// <param name="BlockingCategory">
/// The retention category of the entity that first blocked erasure, or <see langword="null"/> when
/// <paramref name="CanErase"/> is <see langword="true"/>.
/// </param>
/// <param name="FailureMessage">
/// The planning failure message when <paramref name="BlockReason"/> is
/// <see cref="ErasureBlockReason.EntityFailure"/>; otherwise <see langword="null"/>.
/// </param>
/// <param name="Caveats">
/// Cohort-owned caveats describing snapshot and foreign-key-chain limitations of the check.
/// </param>
public sealed record ErasureCheckResult(
    DateTimeOffset CheckedAt,
    bool CanErase,
    ErasureBlockReason BlockReason,
    Type? BlockingEntityType,
    string? BlockingCategory,
    string? FailureMessage,
    IReadOnlyList<string> Caveats
);
