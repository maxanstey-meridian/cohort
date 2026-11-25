namespace Cohort.Domain;

/// <summary>Marks a retained entity as shared across tenants in multi-tenant mode.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class RetentionTenantlessAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionTenantlessAttribute" />.</summary>
    public RetentionTenantlessAttribute() { }
}
