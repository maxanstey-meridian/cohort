namespace Cohort.Application;

/// <summary>
/// Identifies the execution context passed to <see cref="IRetentionExecutionScope"/>.
/// </summary>
public abstract record RetentionExecutionContext
{
    private RetentionExecutionContext() { }

    /// <summary>Executes work under a single tenant's database session context.</summary>
    /// <param name="TenantId">The tenant identifier to bind.</param>
    public sealed record Tenant(Guid TenantId) : RetentionExecutionContext;

    /// <summary>Executes system-level Cohort work outside a single tenant context.</summary>
    /// <param name="Work">The kind of system work being executed.</param>
    public sealed record System(RetentionSystemWork Work) : RetentionExecutionContext;
}
