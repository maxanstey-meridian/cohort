using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Previews what retention sweeps and data-subject erasures would affect without modifying data or
/// acquiring row locks.
/// </summary>
public interface IRetentionPreview
{
    /// <summary>
    /// Previews a retention sweep for the specified request without modifying data or acquiring row
    /// locks.
    /// </summary>
    public Task<RetentionPreviewResult> PreviewSweepAsync(
        RetentionSweepRequest request,
        CancellationToken cancellationToken = default
    );

    /// <summary>
    /// Previews a data-subject erasure for the specified request without modifying data or
    /// acquiring row locks.
    /// </summary>
    public Task<RetentionPreviewResult> PreviewErasureAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    );

    /// <summary>
    /// Checks whether a data-subject erasure can complete right now without modifying data or
    /// acquiring row locks, stopping at the first blocking entity or row.
    /// </summary>
    public Task<ErasureCheckResult> CheckErasureAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    );
}
