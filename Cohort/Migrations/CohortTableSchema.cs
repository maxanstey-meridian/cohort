namespace Cohort.Migrations;

internal sealed record CohortTableDefinition(string Name, IReadOnlyList<string> Columns);

internal static class CohortTableSchema
{
    internal const string SchemaAnnotationKey = "Cohort:Schema";
    internal const string DefaultSchema = "public";

    internal const string RetentionHoldsTable = "retention_holds";
    internal const string RetentionHoldsActiveIndexName =
        "ix_retention_holds_active_entity_record_key";
    internal const string RetentionRunsTable = "retention_runs";
    internal const string RetentionRunEntitySummariesTable = "retention_run_entity_summaries";
    internal const string RetentionRunRowsTable = "retention_run_rows";

    internal static readonly IReadOnlyList<CohortTableDefinition> Tables =
    [
        new(
            RetentionHoldsTable,
            [
                "hold_id",
                "entity_id",
                "record_key",
                "tenant_id",
                "reason",
                "created_at",
                "expires_at",
                "removed_at",
            ]
        ),
        new(
            RetentionRunsTable,
            ["run_id", "tenant_id", "run_kind", "status", "started_at", "completed_at"]
        ),
        new(
            RetentionRunEntitySummariesTable,
            [
                "run_id",
                "entity_id",
                "category",
                "strategy",
                "affected",
                "held",
                "blocked",
                "deferred",
                "null_anchor",
            ]
        ),
        new(RetentionRunRowsTable, ["run_id", "entity_id", "record_key"]),
    ];

    internal static string NormalizeSchema(string? schema, string paramName)
    {
        if (schema is null)
        {
            return DefaultSchema;
        }

        if (string.IsNullOrWhiteSpace(schema))
        {
            throw new ArgumentException("Schema cannot be empty or whitespace.", paramName);
        }

        return schema;
    }

    internal sealed class CohortRetentionHoldRecord;

    internal sealed class CohortRetentionRunRecord;

    internal sealed class CohortRetentionRunEntitySummaryRecord;

    internal sealed class CohortRetentionRunRowRecord;
}
