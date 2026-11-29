using Cohort.Application;

namespace Cohort.Tests.Support;

public sealed class RecordingExecutionScope : IRetentionExecutionScope
{
    private readonly List<RetentionExecutionContext> _contexts = [];

    public IReadOnlyList<RetentionExecutionContext> Contexts => _contexts;

    public Task RunAsync(
        RetentionExecutionContext context,
        Func<Task> work,
        CancellationToken cancellationToken = default
    )
    {
        _contexts.Add(context);
        return work();
    }
}
