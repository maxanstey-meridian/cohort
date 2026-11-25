namespace Cohort.Application;

/// <summary>
/// Represents the outcome of executing a host delete through <see cref="IHostDeleteGuard"/>.
/// </summary>
public enum HostDeleteOutcome
{
    /// <summary>None of the target rows were held and the host delete action ran.</summary>
    Executed = 0,

    /// <summary>
    /// At least one target row was held and the host delete action was suppressed.
    /// </summary>
    Protected = 1,
}
