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
        Tags = tags is { Count: > 0 }
            ? new ReadOnlyDictionary<string, string>(
                new Dictionary<string, string>(tags, StringComparer.Ordinal)
            )
            : ReadOnlyDictionary<string, string>.Empty;
    }

    /// <summary>Gets the tenant identifier.</summary>
    public Guid Id { get; }

    /// <summary>Gets the optional jurisdiction code for the tenant.</summary>
    public string? Jurisdiction { get; }

    /// <summary>Gets the tenant metadata tags.</summary>
    public IReadOnlyDictionary<string, string> Tags { get; }

    /// <inheritdoc />
    public bool Equals(TenantContext? other)
    {
        if (other is null)
        {
            return false;
        }

        if (
            Id != other.Id
            || !string.Equals(Jurisdiction, other.Jurisdiction, StringComparison.Ordinal)
            || Tags.Count != other.Tags.Count
        )
        {
            return false;
        }

        foreach (var (key, value) in Tags)
        {
            if (
                !other.Tags.TryGetValue(key, out var otherValue)
                || !string.Equals(value, otherValue, StringComparison.Ordinal)
            )
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var tagsHash = 0;
        foreach (var (key, value) in Tags)
        {
            tagsHash ^= HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(key),
                value is null ? 0 : StringComparer.Ordinal.GetHashCode(value)
            );
        }

        return HashCode.Combine(
            Id,
            Jurisdiction is null ? 0 : StringComparer.Ordinal.GetHashCode(Jurisdiction),
            tagsHash
        );
    }
}
