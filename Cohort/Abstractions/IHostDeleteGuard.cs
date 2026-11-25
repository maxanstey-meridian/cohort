using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Guards host-initiated deletes against active holds on target rows.</summary>
public interface IHostDeleteGuard
{
    /// <summary>
    /// Executes the delete action only when none of the specified rows are under an active hold.
    /// </summary>
    public Task<HostDeleteOutcome> ExecuteAsync(
        IReadOnlyCollection<RetainedRow> rows,
        Func<CancellationToken, Task> deleteAction,
        CancellationToken cancellationToken = default
    );
}
