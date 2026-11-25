using System.Collections.ObjectModel;

namespace Cohort.Domain;

/// <summary>
/// Identifies a tenant and its policy resolution metadata for a retention operation.
/// </summary>
public sealed record TenantContext
{
    /// <summary>Initializes a new <see cref="TenantContext"/> instance.</summary>
    /// <param name="id">The tenant identifier.</param>
    /// <param name="jurisdiction">
    /// The optional jurisdiction code used during rule resolution.
    /// </param>
    /// <param name="tags">Optional tenant metadata tags used during rule resolution.</param>
    public TenantContext(
        Guid id,
        string? jurisdiction = null,
        IReadOnlyDictionary<string, string>? tags = null
    )
    {
        Id = id;
        Jurisdiction = jurisdiction;
        Tags = tags ?? ReadOnlyDictionary<string, string>.Empty;
    }

    /// <summary>Gets the tenant identifier.</summary>
    public Guid Id { get; }

    /// <summary>Gets the optional jurisdiction code for the tenant.</summary>
    public string? Jurisdiction { get; }

    /// <summary>Gets the tenant metadata tags.</summary>
    public IReadOnlyDictionary<string, string> Tags { get; }
}
