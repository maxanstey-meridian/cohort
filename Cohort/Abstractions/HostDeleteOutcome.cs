namespace Cohort.Application;

/// <summary>
/// Represents the outcome of executing a host delete through <see cref="IHostDeleteGuard"/>.
/// </summary>
public enum HostDeleteOutcome
{
    /// <summary>
    /// None of the target rows (or cascade-reachable retained children) were protected by an active
    /// hold or positive legal-minimum retention period, and the host delete action ran.
    /// </summary>
    Executed = 0,

    /// <summary>
    /// At least one target row (or cascade-reachable retained child) was protected by an active
    /// hold or positive legal-minimum retention period, and the host delete action was suppressed.
    /// </summary>
    Protected = 1,
}
