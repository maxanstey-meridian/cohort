namespace Cohort.Domain;

/// <summary>Assigns a stable GUID identifier to a retained entity type.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class RetentionEntityIdAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetentionEntityIdAttribute" />.</summary>
    public RetentionEntityIdAttribute(string id)
    {
        // Stored verbatim so readiness can collect empty or malformed GUIDs into one exception.
        Id = id;
    }

    /// <summary>Gets the raw stable entity identifier string.</summary>
    public string Id { get; }
}
