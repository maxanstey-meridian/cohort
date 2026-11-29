using Cohort.Application;

namespace Cohort.Tests.Support;

public sealed class RecordingExecutionScope(
    Func<RetentionExecutionContext, Func<Task>, CancellationToken, Task>? onRun = null
) : IRetentionExecutionScope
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
        return onRun is not null ? onRun(context, work, cancellationToken) : work();
    }
}
