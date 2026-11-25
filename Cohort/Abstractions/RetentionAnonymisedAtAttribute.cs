namespace Cohort.Domain;

/// <summary>Marks the anonymisation timestamp property on a retained entity.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class RetentionAnonymisedAtAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionAnonymisedAtAttribute" />.</summary>
    public RetentionAnonymisedAtAttribute() { }
}
