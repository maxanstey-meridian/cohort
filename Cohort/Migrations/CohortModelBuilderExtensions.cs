using Microsoft.EntityFrameworkCore;

namespace Cohort.Migrations;

/// <summary>EF Core model builder extensions for Cohort metadata and ledger tables.</summary>
public static class CohortModelBuilderExtensions
{
    /// <summary>Configures Cohort's internal tables on the host EF Core model.</summary>
    public static ModelBuilder ConfigureCohortTables(
        this ModelBuilder modelBuilder,
        string? schema = null
    ) => throw new NotImplementedException("Not implemented: slice 'readiness'");
}
