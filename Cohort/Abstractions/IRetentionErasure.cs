using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Executes data-subject erasure requests across retained entities carrying
/// <see cref="RetainAttribute"/> and <see cref="ErasureSubjectAttribute"/>.
/// </summary>
public interface IRetentionErasure
{
    /// <summary>
    /// Erases all matching rows for the requested data subject, except rows protected by an active
    /// hold or a positive legal-minimum retention period (<see cref="RetentionRule.LegalMin"/>).
    /// </summary>
    public Task<ErasureResult> ExecuteAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    );
}
