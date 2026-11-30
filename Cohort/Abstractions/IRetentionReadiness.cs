namespace Cohort.Application;

/// <summary>
/// Validates Cohort's model, options, and PostgreSQL schema readiness and ensures hold-guard
/// functions and triggers are installed.
/// </summary>
public interface IRetentionReadiness
{
    /// <summary>
    /// Validates Cohort readiness and installs any missing hold-guard functions and triggers.
    /// </summary>
    public Task EnsureReadyAsync(CancellationToken cancellationToken = default);
}
