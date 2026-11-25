namespace Cohort.Domain;

/// <summary>Resolves stable retention entity identifiers for entity types.</summary>
public static class RetentionEntityIds
{
    /// <summary>
    /// Returns the stable retention entity identifier for <typeparamref name="TEntity" />.
    /// </summary>
    public static Guid Of<TEntity>() =>
        throw new NotImplementedException("Not implemented: slice 'readiness'");
}
