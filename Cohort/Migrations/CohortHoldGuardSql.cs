using System.Globalization;
using Cohort.Domain;

namespace Cohort.Migrations;

internal static class CohortHoldGuardSql
{
    internal const string KeyValueFunctionName = "cohort_key_value";
    internal const string KeyTextFunctionName = "cohort_key_text";
    internal const string DeleteGuardFunctionName = "cohort_guard_delete";
    internal const string TruncateGuardFunctionName = "cohort_guard_truncate";

    internal static string DeleteTriggerName(Guid entityId) =>
        $"cohort_guard_delete_{entityId.ToString("N", CultureInfo.InvariantCulture)}";

    internal static string TruncateTriggerName(Guid entityId) =>
        $"cohort_guard_truncate_{entityId.ToString("N", CultureInfo.InvariantCulture)}";

    internal static string QuoteIdentifier(string identifier)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(identifier);
        return $"\"{identifier.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
    }

    internal static string QuoteLiteral(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return $"'{value.Replace("'", "''", StringComparison.Ordinal)}'";
    }

    internal static string BuildKeyTextExpression(
        string cohortSchema,
        IEnumerable<string> quotedColumnExpressions
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(quotedColumnExpressions);

        var quotedCohortSchema = QuoteIdentifier(cohortSchema);
        var keyValueExpressions = new List<string>();
        foreach (var expression in quotedColumnExpressions)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(expression);
            keyValueExpressions.Add($"{quotedCohortSchema}.{KeyValueFunctionName}({expression})");
        }

        if (keyValueExpressions.Count == 0)
        {
            throw new ArgumentException(
                "At least one quoted column expression is required.",
                nameof(quotedColumnExpressions)
            );
        }

        return $"{quotedCohortSchema}.{KeyTextFunctionName}({string.Join(", ", keyValueExpressions)})";
    }

    internal static string BuildCreateHoldGuardFunctionsSql(
        string cohortSchema = CohortTableSchema.DefaultSchema
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        const string emptyJsonPath = "{}";
        var quotedCohortSchema = QuoteIdentifier(cohortSchema);
        var sqlStateLiteral = QuoteLiteral(HoldGuard.SqlState);

        return $"""
            CREATE OR REPLACE FUNCTION {quotedCohortSchema}.{KeyValueFunctionName}(val anyelement)
            RETURNS text
            LANGUAGE sql
            IMMUTABLE
            STRICT
            SET DateStyle = 'ISO, YMD'
            SET TimeZone = 'UTC'
            SET IntervalStyle = 'iso_8601'
            SET extra_float_digits = 3
            SET bytea_output = 'hex'
            SET lc_monetary = 'C'
            AS $$
                SELECT to_jsonb(val) #>> '{emptyJsonPath}';
            $$;

            CREATE OR REPLACE FUNCTION {quotedCohortSchema}.{KeyTextFunctionName}(VARIADIC vals text[])
            RETURNS text
            LANGUAGE sql
            IMMUTABLE
            SET DateStyle = 'ISO, YMD'
            SET TimeZone = 'UTC'
            SET IntervalStyle = 'iso_8601'
            SET extra_float_digits = 3
            SET bytea_output = 'hex'
            SET lc_monetary = 'C'
            AS $$
                SELECT CASE
                    WHEN vals IS NULL OR cardinality(vals) = 0 THEN NULL
                    WHEN cardinality(vals) = 1 THEN vals[1]
                    ELSE to_jsonb(vals)::text
                END;
            $$;

            CREATE OR REPLACE FUNCTION {quotedCohortSchema}.{DeleteGuardFunctionName}()
            RETURNS trigger
            LANGUAGE plpgsql
            SECURITY DEFINER
            SET search_path = {quotedCohortSchema}, pg_catalog
            SET DateStyle = 'ISO, YMD'
            SET TimeZone = 'UTC'
            SET IntervalStyle = 'iso_8601'
            SET extra_float_digits = 3
            SET bytea_output = 'hex'
            SET lc_monetary = 'C'
            AS $$
            DECLARE
                target_entity_id uuid := TG_ARGV[0]::uuid;
                pk_cols text[];
                blocked_key text;
            BEGIN
                SELECT array_agg(a.attname ORDER BY k.ord)
                INTO pk_cols
                FROM pg_catalog.pg_index i
                CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_catalog.pg_attribute a
                    ON a.attrelid = i.indrelid
                   AND a.attnum = k.attnum
                WHERE i.indrelid = TG_RELID
                  AND i.indisprimary
                  AND k.ord <= i.indnkeyatts;

                IF pk_cols IS NULL OR cardinality(pk_cols) = 0 THEN
                    RETURN NULL;
                END IF;

                SELECT h.record_key
                INTO blocked_key
                FROM old_rows r
                CROSS JOIN LATERAL (SELECT to_jsonb(r) AS row_json) j
                CROSS JOIN LATERAL (
                    SELECT {quotedCohortSchema}.{KeyTextFunctionName}(
                        VARIADIC (
                            SELECT array_agg(j.row_json ->> col ORDER BY ord)
                            FROM unnest(pk_cols) WITH ORDINALITY AS u(col, ord)
                        )
                    ) AS record_key
                ) rk
                JOIN {quotedCohortSchema}.{CohortTableSchema.RetentionHoldsTable} h
                    ON h.entity_id = target_entity_id
                   AND h.record_key = rk.record_key
                   AND h.removed_at IS NULL
                   AND (h.expires_at IS NULL OR h.expires_at > clock_timestamp())
                LIMIT 1;

                IF FOUND THEN
                    RAISE EXCEPTION 'Cannot delete held row (entity_id=%, record_key=%)', target_entity_id, blocked_key
                        USING ERRCODE = {sqlStateLiteral};
                END IF;

                RETURN NULL;
            END;
            $$;

            CREATE OR REPLACE FUNCTION {quotedCohortSchema}.{TruncateGuardFunctionName}()
            RETURNS trigger
            LANGUAGE plpgsql
            SECURITY DEFINER
            SET search_path = {quotedCohortSchema}, pg_catalog
            AS $$
            DECLARE
                target_entity_id uuid := TG_ARGV[0]::uuid;
            BEGIN
                IF EXISTS (
                    SELECT 1
                    FROM {quotedCohortSchema}.{CohortTableSchema.RetentionHoldsTable} h
                    WHERE h.entity_id = target_entity_id
                      AND h.removed_at IS NULL
                      AND (h.expires_at IS NULL OR h.expires_at > clock_timestamp())
                ) THEN
                    RAISE EXCEPTION 'Cannot truncate table with active holds (entity_id=%)', target_entity_id
                        USING ERRCODE = {sqlStateLiteral};
                END IF;

                RETURN NULL;
            END;
            $$;
            """;
    }

    internal static string BuildGuardHeldRowsSql(
        string table,
        Guid entityId,
        string? schema = null,
        string cohortSchema = CohortTableSchema.DefaultSchema
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        if (entityId == Guid.Empty)
        {
            throw new ArgumentException("Entity ID cannot be empty.", nameof(entityId));
        }

        var resolvedTableSchema = CohortTableSchema.NormalizeSchema(schema, nameof(schema));
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        var tableSchemaLiteral = QuoteLiteral(resolvedTableSchema);
        var tableLiteral = QuoteLiteral(table);
        var cohortSchemaLiteral = QuoteLiteral(cohortSchema);
        var deleteTriggerLiteral = QuoteLiteral(DeleteTriggerName(entityId));
        var truncateTriggerLiteral = QuoteLiteral(TruncateTriggerName(entityId));
        var entityIdLiteral = QuoteLiteral(entityId.ToString("D", CultureInfo.InvariantCulture));

        return $"""
            DO $cohort_guard$
            DECLARE
                target_oid oid;
                target_relkind text;
                part record;
                target_schema text := {tableSchemaLiteral};
                target_table text := {tableLiteral};
                cohort_schema_name text := {cohortSchemaLiteral};
                delete_trigger text := {deleteTriggerLiteral};
                truncate_trigger text := {truncateTriggerLiteral};
                entity_id_literal text := {entityIdLiteral};
            BEGIN
                SELECT c.oid, c.relkind::text
                INTO target_oid, target_relkind
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = target_schema
                  AND c.relname = target_table;

                IF target_oid IS NULL THEN
                    RAISE EXCEPTION 'Target table %.% does not exist.', target_schema, target_table
                        USING ERRCODE = '42P01';
                END IF;

                IF target_relkind = 'p' THEN
                    FOR part IN
                        WITH RECURSIVE partition_tree AS (
                            SELECT c.oid, c.relkind::text AS relkind, n.nspname, c.relname
                            FROM pg_catalog.pg_class c
                            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                            WHERE c.oid = target_oid
                            UNION ALL
                            SELECT c.oid, c.relkind::text AS relkind, n.nspname, c.relname
                            FROM partition_tree pt
                            JOIN pg_catalog.pg_inherits i ON i.inhparent = pt.oid
                            JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
                            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                            WHERE pt.relkind = 'p'
                        )
                        SELECT DISTINCT pt.nspname, pt.relname, pt.relkind
                        FROM partition_tree pt
                        WHERE pt.relkind IN ('p', 'r')
                        ORDER BY pt.nspname, pt.relname
                    LOOP
                        EXECUTE format(
                            'DROP TRIGGER IF EXISTS %I ON %I.%I',
                            delete_trigger,
                            part.nspname,
                            part.relname
                        );
                        EXECUTE format(
                            'CREATE TRIGGER %I AFTER DELETE ON %I.%I REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION %I.{DeleteGuardFunctionName}(%L)',
                            delete_trigger,
                            part.nspname,
                            part.relname,
                            cohort_schema_name,
                            entity_id_literal
                        );
                        IF part.relkind = 'r' THEN
                            EXECUTE format(
                                'DROP TRIGGER IF EXISTS %I ON %I.%I',
                                truncate_trigger,
                                part.nspname,
                                part.relname
                            );
                            EXECUTE format(
                                'CREATE TRIGGER %I BEFORE TRUNCATE ON %I.%I FOR EACH STATEMENT EXECUTE FUNCTION %I.{TruncateGuardFunctionName}(%L)',
                                truncate_trigger,
                                part.nspname,
                                part.relname,
                                cohort_schema_name,
                                entity_id_literal
                            );
                        END IF;
                    END LOOP;
                ELSE
                    EXECUTE format(
                        'DROP TRIGGER IF EXISTS %I ON %I.%I',
                        delete_trigger,
                        target_schema,
                        target_table
                    );
                    EXECUTE format(
                        'CREATE TRIGGER %I AFTER DELETE ON %I.%I REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION %I.{DeleteGuardFunctionName}(%L)',
                        delete_trigger,
                        target_schema,
                        target_table,
                        cohort_schema_name,
                        entity_id_literal
                    );
                    EXECUTE format(
                        'DROP TRIGGER IF EXISTS %I ON %I.%I',
                        truncate_trigger,
                        target_schema,
                        target_table
                    );
                    EXECUTE format(
                        'CREATE TRIGGER %I BEFORE TRUNCATE ON %I.%I FOR EACH STATEMENT EXECUTE FUNCTION %I.{TruncateGuardFunctionName}(%L)',
                        truncate_trigger,
                        target_schema,
                        target_table,
                        cohort_schema_name,
                        entity_id_literal
                    );
                END IF;
            END;
            $cohort_guard$;
            """;
    }
}
