namespace Cohort.Domain;

/// <summary>Marks an entity type as explicitly exempt from retention sweeps.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class ExemptFromRetentionAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="ExemptFromRetentionAttribute" />.</summary>
    public ExemptFromRetentionAttribute(string reason)
    {
        Reason = reason;
    }

    /// <summary>Gets the recorded reason for exempting the entity from retention.</summary>
    public string Reason { get; }
}
