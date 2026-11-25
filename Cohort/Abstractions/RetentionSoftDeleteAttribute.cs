namespace Cohort.Domain;

/// <summary>Marks the boolean soft-delete flag property on a retained entity.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class RetentionSoftDeleteAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionSoftDeleteAttribute" />.</summary>
    public RetentionSoftDeleteAttribute() { }
}
