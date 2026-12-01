namespace Cohort.Domain;

/// <summary>Specifies whether a retained entity is scoped per tenant or shared globally.</summary>
public enum RetentionTenancyScope
{
    /// <summary>Rows belong to a specific tenant and are swept per tenant.</summary>
    TenantScoped = 0,

    /// <summary>
    /// Rows are not tenant-scoped (either in single-tenant mode or decorated with
    /// <see cref="RetentionTenantlessAttribute" />).
    /// </summary>
    Tenantless = 1,
}
