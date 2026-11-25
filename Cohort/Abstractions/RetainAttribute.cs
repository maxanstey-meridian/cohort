namespace Cohort.Domain;

/// <summary>Marks an entity type as governed by a retention category and anchor member.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class RetainAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="RetainAttribute" />.</summary>
    public RetainAttribute(string category, string anchorMember)
    {
        Category = category;
        AnchorMember = anchorMember;
    }

    /// <summary>Gets the retention category name.</summary>
    public string Category { get; }

    /// <summary>Gets the name of the anchor timestamp member.</summary>
    public string AnchorMember { get; }
}
