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
        var entityType = typeof(TEntity);
        var attribute = entityType.GetCustomAttribute<RetentionEntityIdAttribute>(inherit: false);
        if (attribute is null)
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.Name}' is missing a [{nameof(RetentionEntityIdAttribute)}] attribute."
            );
        }

        if (string.IsNullOrWhiteSpace(attribute.Id))
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.Name}' has a blank [{nameof(RetentionEntityIdAttribute)}] value."
            );
        }

        if (!Guid.TryParse(attribute.Id, out var id) || id == Guid.Empty)
        {
            throw new InvalidOperationException(
                $"Entity type '{entityType.Name}' has an invalid or empty [{nameof(RetentionEntityIdAttribute)}] value '{attribute.Id}'."
            );
        }

        return id;
    }
}
