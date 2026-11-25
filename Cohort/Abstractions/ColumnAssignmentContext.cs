namespace Cohort.Domain;

/// <summary>
/// Provides context for computing column assignments during soft-delete or anonymise updates.
/// </summary>
/// <param name="EntityType">The CLR entity type being updated.</param>
/// <param name="Category">The retention category of the entity.</param>
/// <param name="TenantId">The optional tenant identifier for the batch.</param>
/// <param name="Now">The UTC timestamp of the retirement operation.</param>
public sealed record ColumnAssignmentContext(
    Type EntityType,
    string Category,
    Guid? TenantId,
    DateTimeOffset Now
);
