namespace Cohort.Application;

/// <summary>
/// Wraps Cohort database operations with host-defined session or row-level security isolation.
/// </summary>
public interface IRetentionExecutionScope
{
    /// <summary>Runs the provided work delegate inside the requested execution context.</summary>
    public Task RunAsync(
        RetentionExecutionContext context,
        Func<Task> work,
        CancellationToken cancellationToken = default
    );
}
