using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Executes data-subject erasure requests across retained entities.</summary>
public interface IRetentionErasure
{
    /// <summary>Erases all matching rows for the requested data subject.</summary>
    public Task<ErasureResult> ExecuteAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    );
}
