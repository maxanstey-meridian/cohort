using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Guards host-initiated deletes against active holds and statutory legal-minimum retention periods
/// on target rows and cascade-reachable retained children.
/// </summary>
public interface IHostDeleteGuard
{
    /// <summary>
    /// Executes the delete action only when none of the specified rows (or cascade-reachable
    /// retained children) are protected by an active hold or a positive legal-minimum retention
    /// period.
    /// </summary>
    public Task<HostDeleteOutcome> ExecuteAsync(
        IReadOnlyCollection<RetainedRow> rows,
        Func<CancellationToken, Task> deleteAction,
        TenantContext? tenant = null,
        CancellationToken cancellationToken = default
    );
}
