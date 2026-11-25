namespace Cohort.Domain;

/// <summary>Marks a property to be anonymised by a custom value factory type.</summary>
[AttributeUsage(AttributeTargets.Property, Inherited = false, AllowMultiple = false)]
public sealed class AnonymiseWithAttribute : Attribute
{
    /// <summary>Initializes a new <see cref="AnonymiseWithAttribute" />.</summary>
    public AnonymiseWithAttribute(Type factoryType)
    {
        FactoryType = factoryType;
    }

    /// <summary>Gets the value factory type used to produce replacement values.</summary>
    public Type FactoryType { get; }
}
