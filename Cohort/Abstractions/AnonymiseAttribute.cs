namespace Cohort.Domain;

/// <summary>Marks a property to be anonymised using a built-in replacement method.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class AnonymiseAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="AnonymiseAttribute" />.</summary>
    public AnonymiseAttribute(AnonymiseMethod method, string? literal = null)
    {
        Method = method;
        Literal = literal;
    }

    /// <summary>Gets the anonymisation method.</summary>
    public AnonymiseMethod Method { get; }

    /// <summary>Gets the optional literal value for fixed-literal anonymisation.</summary>
    public string? Literal { get; }
}
