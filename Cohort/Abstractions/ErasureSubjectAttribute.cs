namespace Cohort.Domain;

/// <summary>Marks a property as an erasure subject identifier for a named subject kind.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class ErasureSubjectAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="ErasureSubjectAttribute" />.</summary>
    public ErasureSubjectAttribute(string kind)
    {
        // Stored verbatim so readiness can collect empty or whitespace kinds into one exception.
        Kind = kind;
    }

    /// <summary>Gets the erasure subject kind.</summary>
    public string Kind { get; }
}
