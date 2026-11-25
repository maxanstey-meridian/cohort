namespace Cohort.Hosting;

/// <summary>Specifies the tenancy mode configured for a Cohort host.</summary>
public enum TenancyMode
{
    /// <summary>No tenancy mode has been configured; readiness refuses to start.</summary>
    Unconfigured = 0,

    /// <summary>The host stores data for a single tenant without tenant-id filtering.</summary>
    SingleTenant = 1,

    /// <summary>
    /// The host isolates retained rows by a configured <see cref="Guid"/> tenant property.
    /// </summary>
    MultiTenant = 2,
}
