namespace Cohort.Domain;

/// <summary>Assigns a stable GUID identifier to a retained entity type.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class RetentionEntityIdAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionEntityIdAttribute" />.</summary>
    public RetentionEntityIdAttribute(string id)
    {
        Id = Guid.Parse(id);
    }

    /// <summary>Gets the parsed stable entity identifier.</summary>
    public Guid Id { get; }
}
