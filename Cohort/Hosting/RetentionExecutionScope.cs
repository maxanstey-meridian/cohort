using Cohort.Application;

namespace Cohort.Hosting;

/// <summary>Provides built-in <see cref="IRetentionExecutionScope"/> implementations.</summary>
public static class RetentionExecutionScope
{
    /// <summary>
    /// Gets the default execution scope that invokes work directly without session isolation.
    /// </summary>
    public static IRetentionExecutionScope Unisolated { get; } =
        new UnisolatedRetentionExecutionScope();

    private sealed class UnisolatedRetentionExecutionScope : IRetentionExecutionScope
    {
        public Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(work);
            cancellationToken.ThrowIfCancellationRequested();
            return work();
        }
    }
}
