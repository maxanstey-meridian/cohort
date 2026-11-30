namespace Cohort.Application;

/// <summary>Identifies system-level Cohort work executed outside a single tenant context.</summary>
public enum RetentionSystemWork
{
    /// <summary>
    /// Startup or runtime readiness validation across registered entities and schema.
    /// </summary>
    Readiness = 0,

    /// <summary>
    /// A retention sweep pass over entities marked with
    /// <see cref="Cohort.Domain.RetentionTenantlessAttribute"/>.
    /// </summary>
    TenantlessPass = 1,

    /// <summary>
    /// System-level tenant discovery via <see cref="IRetentionTenantSource"/>.
    /// </summary>
    TenantEnumeration = 2,
}
