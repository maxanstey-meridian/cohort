namespace Cohort.Domain;

/// <summary>Identifies a single retained database row by entity, tenant, and key values.</summary>
public sealed record RetainedRow
{
    private RetainedRow(Guid entityId, Guid? tenantId, IReadOnlyList<object> keyValues)
    {
        EntityId = entityId;
        TenantId = tenantId;
        KeyValues = keyValues;
    }

    /// <summary>Gets the stable retention entity identifier.</summary>
    public Guid EntityId { get; }

    /// <summary>Gets the optional tenant identifier that owns the row.</summary>
    public Guid? TenantId { get; }

    /// <summary>Gets the primary key values identifying the row.</summary>
    public IReadOnlyList<object> KeyValues { get; }

    /// <summary>Creates a row reference for the given entity, tenant, and key values.</summary>
    public static RetainedRow ForKey(Guid entityId, Guid? tenantId, params object[] keyValues)
    {
        ArgumentNullException.ThrowIfNull(keyValues);
        return new RetainedRow(entityId, tenantId, keyValues.ToArray());
    }

    /// <inheritdoc />
    public bool Equals(RetainedRow? other) =>
        other is not null
        && EntityId == other.EntityId
        && TenantId == other.TenantId
        && KeyValues.SequenceEqual(other.KeyValues);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(EntityId);
        hash.Add(TenantId);
        foreach (var keyValue in KeyValues)
        {
            hash.Add(keyValue);
        }

        return hash.ToHashCode();
    }
}
