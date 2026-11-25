using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Executes retention sweeps over registered entities.</summary>
public interface IRetentionSweep
{
    /// <summary>Executes a retention sweep for the specified request.</summary>
    public Task<RetentionSweepResult> ExecuteAsync(
        RetentionSweepRequest request,
        CancellationToken cancellationToken = default
    );
}
