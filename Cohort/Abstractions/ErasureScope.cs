namespace Cohort.Domain;

/// <summary>Identifies a data subject by kind and identifier for an erasure request.</summary>
public sealed record ErasureScope
{
    private ErasureScope(string kind, object subject)
    {
        Kind = kind;
        Subject = subject;
    }

    /// <summary>Gets the subject kind matching an <see cref="ErasureSubjectAttribute"/>.</summary>
    public string Kind { get; }

    /// <summary>Gets the subject identifier value to match.</summary>
    public object Subject { get; }

    /// <summary>Creates an erasure scope for the given subject kind and identifier.</summary>
    public static ErasureScope For(string kind, object subject)
    {
        ArgumentNullException.ThrowIfNull(kind);
        ArgumentNullException.ThrowIfNull(subject);
        return new ErasureScope(kind, subject);
    }
}
