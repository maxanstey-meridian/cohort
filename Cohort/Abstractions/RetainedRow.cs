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

        var copied = new object[keyValues.Length];
        for (var i = 0; i < keyValues.Length; i++)
        {
            copied[i] = keyValues[i] is byte[] bytes ? bytes.ToArray() : keyValues[i];
        }

        return new RetainedRow(entityId, tenantId, copied);
    }

    /// <inheritdoc />
    public bool Equals(RetainedRow? other)
    {
        if (
            other is null
            || EntityId != other.EntityId
            || TenantId != other.TenantId
            || KeyValues.Count != other.KeyValues.Count
        )
        {
            return false;
        }

        for (var i = 0; i < KeyValues.Count; i++)
        {
            if (!KeyValuesEqual(KeyValues[i], other.KeyValues[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(EntityId);
        hash.Add(TenantId);
        foreach (var keyValue in KeyValues)
        {
            if (keyValue is byte[] bytes)
            {
                hash.AddBytes(bytes);
            }
            else
            {
                hash.Add(keyValue);
            }
        }

        return hash.ToHashCode();
    }

    private static bool KeyValuesEqual(object? left, object? right) =>
        left is byte[] leftBytes && right is byte[] rightBytes
            ? leftBytes.AsSpan().SequenceEqual(rightBytes)
            : Equals(left, right);
}
