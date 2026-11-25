namespace Cohort.Domain;

/// <summary>Specifies how a property value is replaced during anonymisation.</summary>
public enum AnonymiseMethod
{
    /// <summary>Replaces the property value with <see langword="null" />.</summary>
    Null = 0,

    /// <summary>Replaces the property value with an empty string.</summary>
    EmptyString = 1,

    /// <summary>Replaces the property value with a fixed literal string.</summary>
    FixedLiteral = 2,
}
