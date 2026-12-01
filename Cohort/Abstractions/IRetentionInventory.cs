using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Inspects Cohort's compiled Entity Framework Core retention model without opening a database
/// connection.
/// </summary>
public interface IRetentionInventory
{
    /// <summary>
    /// Validates Cohort's provider, options, and compiled model and returns a structural snapshot
    /// of every retained category, retained entity, and exempt entity.
    /// </summary>
    public RetentionInventorySnapshot GetSnapshot();
}
