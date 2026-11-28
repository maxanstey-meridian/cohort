using System.Diagnostics.CodeAnalysis;
using System.Reflection;

namespace Cohort.Domain;

/// <summary>Resolves stable retention entity identifiers for entity types.</summary>
public static class RetentionEntityIds
{
    /// <summary>
    /// Returns the stable retention entity identifier for <typeparamref name="TEntity" />.
    /// </summary>
    public static Guid Of<TEntity>()
    {
        if (!TryGetEntityId(typeof(TEntity), out var id, out var errorMessage))
        {
            throw new InvalidOperationException(errorMessage);
        }

        return id;
    }

    internal static bool TryGetEntityId(
        Type entityType,
        out Guid entityId,
        [NotNullWhen(false)] out string? errorMessage
    )
    {
        ArgumentNullException.ThrowIfNull(entityType);

        var attribute = entityType.GetCustomAttribute<RetentionEntityIdAttribute>(inherit: false);
        if (attribute is null)
        {
            entityId = Guid.Empty;
            errorMessage =
                $"Entity type '{entityType.Name}' is missing a [{nameof(RetentionEntityIdAttribute)}] attribute.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(attribute.Id))
        {
            entityId = Guid.Empty;
            errorMessage =
                $"Entity type '{entityType.Name}' has a blank [{nameof(RetentionEntityIdAttribute)}] value.";
            return false;
        }

        if (!Guid.TryParse(attribute.Id, out var id) || id == Guid.Empty)
        {
            entityId = Guid.Empty;
            errorMessage =
                $"Entity type '{entityType.Name}' has an invalid or empty [{nameof(RetentionEntityIdAttribute)}] value '{attribute.Id}'.";
            return false;
        }

        entityId = id;
        errorMessage = null;
        return true;
    }
}
