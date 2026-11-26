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

        var quotedTableSchema = QuoteIdentifier(resolvedTableSchema);
        var quotedTable = QuoteIdentifier(table);
        var quotedCohortSchema = QuoteIdentifier(cohortSchema);
        var quotedDeleteTrigger = QuoteIdentifier(DeleteTriggerName(entityId));
        var quotedTruncateTrigger = QuoteIdentifier(TruncateTriggerName(entityId));
        var entityIdLiteral = QuoteLiteral(entityId.ToString("D", CultureInfo.InvariantCulture));

        return $"""
            DROP TRIGGER IF EXISTS {quotedDeleteTrigger} ON {quotedTableSchema}.{quotedTable};
            CREATE TRIGGER {quotedDeleteTrigger}
                AFTER DELETE ON {quotedTableSchema}.{quotedTable}
                REFERENCING OLD TABLE AS old_rows
                FOR EACH STATEMENT
                EXECUTE FUNCTION {quotedCohortSchema}.{DeleteGuardFunctionName}({entityIdLiteral});

            DROP TRIGGER IF EXISTS {quotedTruncateTrigger} ON {quotedTableSchema}.{quotedTable};
            CREATE TRIGGER {quotedTruncateTrigger}
                BEFORE TRUNCATE ON {quotedTableSchema}.{quotedTable}
                FOR EACH STATEMENT
                EXECUTE FUNCTION {quotedCohortSchema}.{TruncateGuardFunctionName}({entityIdLiteral});
            """;
    }
}
