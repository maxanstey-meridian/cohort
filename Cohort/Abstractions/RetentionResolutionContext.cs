namespace Cohort.Domain;

/// <summary>Provides context for resolving a retention rule for a category and tenant.</summary>
/// <param name="Category">The retention category declared on the entity.</param>
/// <param name="Tenant">The tenant context for the sweep.</param>
/// <param name="Now">The UTC evaluation timestamp for the sweep.</param>
public sealed record RetentionResolutionContext(
    string Category,
    TenantContext Tenant,
    DateTimeOffset Now
);
