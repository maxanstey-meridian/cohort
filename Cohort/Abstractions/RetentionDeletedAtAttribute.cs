namespace Cohort.Domain;

/// <summary>Marks the soft-delete timestamp property on a retained entity.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class RetentionDeletedAtAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionDeletedAtAttribute" />.</summary>
    public RetentionDeletedAtAttribute() { }
}
