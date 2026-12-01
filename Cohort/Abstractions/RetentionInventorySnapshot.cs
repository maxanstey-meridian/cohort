namespace Cohort.Domain;

/// <summary>
/// A structural snapshot of every retention category, retained entity, and exempt entity registered
/// in Cohort's compiled EF Core model.
/// </summary>
/// <param name="Categories">
/// Registered retention categories with their grouped entities, ordered ordinally by category name.
/// </param>
/// <param name="Entities">
/// All retained entities, ordered ordinally by CLR type name and then entity ID.
/// </param>
/// <param name="ExemptEntities">
/// All entities decorated with <see cref="ExemptFromRetentionAttribute" />, ordered ordinally by
/// CLR type name.
/// </param>
public sealed record RetentionInventorySnapshot(
    IReadOnlyList<RetentionCategoryInventory> Categories,
    IReadOnlyList<RetainedEntityDescriptor> Entities,
    IReadOnlyList<ExemptEntityDescriptor> ExemptEntities
)
{
    /// <summary>
    /// Compares Cohort's registered categories against the host's known category catalog using
    /// ordinal string comparison.
    /// </summary>
    /// <param name="knownCategories">The category names known to the host application.</param>
    /// <returns>
    /// A coverage report listing any uncovered registered categories and any unknown host
    /// categories, each sorted ordinally.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="knownCategories" /> is <see langword="null" />.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="knownCategories" /> contains a <see langword="null" /> element.
    /// </exception>
    public RetentionCategoryCoverageReport ValidateHostCategories(
        IEnumerable<string> knownCategories
    )
    {
        ArgumentNullException.ThrowIfNull(knownCategories);

        var hostCategories = new HashSet<string>(StringComparer.Ordinal);
        foreach (var category in knownCategories)
        {
            if (category is null)
            {
                throw new ArgumentException(
                    "Known categories must not contain null elements.",
                    nameof(knownCategories)
                );
            }

            hostCategories.Add(category);
        }

        var registeredCategories = new HashSet<string>(
            Categories.Select(c => c.Category),
            StringComparer.Ordinal
        );

        var uncoveredRegistered = registeredCategories
            .Where(c => !hostCategories.Contains(c))
            .Order(StringComparer.Ordinal)
            .ToArray();

        var unknownHost = hostCategories
            .Where(c => !registeredCategories.Contains(c))
            .Order(StringComparer.Ordinal)
            .ToArray();

        return new RetentionCategoryCoverageReport(uncoveredRegistered, unknownHost);
    }
}
