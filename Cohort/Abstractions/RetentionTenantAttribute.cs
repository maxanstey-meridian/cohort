namespace Cohort.Domain;

/// <summary>Marks the property that holds the tenant identifier on a retained entity.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class RetentionTenantAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionTenantAttribute" />.</summary>
    public RetentionTenantAttribute() { }
}
