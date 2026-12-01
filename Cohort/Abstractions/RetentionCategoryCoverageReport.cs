namespace Cohort.Domain;

/// <summary>
/// Reports category coverage drift between Cohort's registered model categories and a host's known
/// category catalog.
/// </summary>
/// <param name="UncoveredRegisteredCategories">
/// Categories registered in Cohort that were missing from the host's known categories, sorted
/// ordinally.
/// </param>
/// <param name="UnknownHostCategories">
/// Categories supplied by the host that are not registered in Cohort, sorted ordinally.
/// </param>
public sealed record RetentionCategoryCoverageReport(
    IReadOnlyList<string> UncoveredRegisteredCategories,
    IReadOnlyList<string> UnknownHostCategories
)
{
    /// <summary>
    /// Whether the registered categories and the host's known categories match exactly.
    /// </summary>
    public bool IsComplete =>
        UncoveredRegisteredCategories.Count == 0 && UnknownHostCategories.Count == 0;
}
