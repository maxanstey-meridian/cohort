namespace Cohort.Tests.LayerB;

public static class LayerBCohortTables
{
    public static string BuildCreateTablesAndGrantsSql(string schema = "public")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);

        var quotedSchema = $"\"{schema.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";

        return $"""
            CREATE TABLE {quotedSchema}.retention_holds (
                hold_id uuid PRIMARY KEY,
                entity_id uuid NOT NULL,
                record_key text NOT NULL,
                tenant_id uuid NULL,
                reason text NOT NULL,
                created_at timestamptz NOT NULL,
                expires_at timestamptz NULL,
                removed_at timestamptz NULL
            );

            CREATE TABLE {quotedSchema}.retention_runs (
                run_id uuid PRIMARY KEY,
                tenant_id uuid NULL,
                run_kind text NOT NULL,
                status text NOT NULL,
                started_at timestamptz NOT NULL,
                completed_at timestamptz NULL
            );

            CREATE TABLE {quotedSchema}.retention_run_entity_summaries (
                run_id uuid NOT NULL REFERENCES {quotedSchema}.retention_runs(run_id),
                entity_id uuid NOT NULL,
                category text NOT NULL,
                strategy text NOT NULL,
                affected bigint NOT NULL,
                held bigint NOT NULL,
                blocked bigint NOT NULL,
                deferred bigint NOT NULL,
                null_anchor bigint NOT NULL,
                PRIMARY KEY (run_id, entity_id)
            );

            CREATE TABLE {quotedSchema}.retention_run_rows (
                run_id uuid NOT NULL REFERENCES {quotedSchema}.retention_runs(run_id),
                entity_id uuid NOT NULL,
                record_key text NOT NULL,
                PRIMARY KEY (run_id, entity_id, record_key)
            );

            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cohort_app_tenant')
                    AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cohort_app_system') THEN
                    GRANT SELECT, INSERT, UPDATE, DELETE
                        ON {quotedSchema}.retention_holds,
                           {quotedSchema}.retention_runs,
                           {quotedSchema}.retention_run_entity_summaries,
                           {quotedSchema}.retention_run_rows
                        TO cohort_app_tenant, cohort_app_system;
                END IF;
            END $$;
            """;
    }
}
