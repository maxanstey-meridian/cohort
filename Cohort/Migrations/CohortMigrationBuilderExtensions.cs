using Microsoft.EntityFrameworkCore.Migrations;

namespace Cohort.Migrations;

/// <summary>EF Core migration builder extensions for installing PostgreSQL hold-guard triggers.</summary>
public static class CohortMigrationBuilderExtensions
{
    /// <summary>Creates the shared PostgreSQL trigger function that blocks deletes on held rows.</summary>
    public static MigrationBuilder CreateCohortHoldGuard(
        this MigrationBuilder migrationBuilder,
        string cohortSchema = "public"
    )
    {
        ArgumentNullException.ThrowIfNull(migrationBuilder);
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        migrationBuilder.Sql(CohortHoldGuardSql.BuildCreateHoldGuardFunctionsSql(cohortSchema));
        return migrationBuilder;
    }

    /// <summary>Attaches the hold-guard trigger to the specified retained table.</summary>
    public static MigrationBuilder GuardHeldRows(
        this MigrationBuilder migrationBuilder,
        string table,
        Guid entityId,
        string? schema = null,
        string cohortSchema = "public"
    )
    {
        ArgumentNullException.ThrowIfNull(migrationBuilder);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        if (entityId == Guid.Empty)
        {
            throw new ArgumentException("Entity ID cannot be empty.", nameof(entityId));
        }

        if (schema is not null && string.IsNullOrWhiteSpace(schema))
        {
            throw new ArgumentException("Schema cannot be empty or whitespace.", nameof(schema));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        migrationBuilder.Sql(
            CohortHoldGuardSql.BuildGuardHeldRowsSql(table, entityId, schema, cohortSchema)
        );
        return migrationBuilder;
    }
}
