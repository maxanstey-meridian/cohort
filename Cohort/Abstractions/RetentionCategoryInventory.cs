namespace Cohort.Domain;

/// <summary>
/// Groups all retained entities registered under a single retention category.
/// </summary>
/// <param name="Category">The retention category name.</param>
/// <param name="Entities">The retained entities belonging to this category.</param>
/// <param name="RequiresTenant">
/// Whether at least one entity in the category is
/// <see cref="RetentionTenancyScope.TenantScoped" />.
/// </param>
public sealed record RetentionCategoryInventory(
    string Category,
    IReadOnlyList<RetainedEntityDescriptor> Entities,
    bool RequiresTenant
);
