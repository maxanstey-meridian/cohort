using System.Data;
using System.Globalization;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresPurgeBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    TimeProvider timeProvider,
    IHoldSqlContract holdSqlContract
) : IPurgeBatchStore
{
    public async Task<PurgeSweepRunOutcome> ExecuteAsync(
        PurgeSweepPlan plan,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(plan);

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var connection = lease.Connection;

        // Verify all target tables before creating the run row or mutating any data.
        foreach (var item in plan.Entities)
        {
            await EnsureTableSupportedForPhase3PurgeAsync(
                    connection,
                    item.Entity,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        var runId = Guid.NewGuid();
        var startedAt = timeProvider.GetUtcNow().ToUniversalTime();

        await InsertRunAsync(
                connection,
                plan.CohortSchema,
                runId,
                plan.TenantId,
                startedAt,
                cancellationToken
            )
            .ConfigureAwait(false);

        var counts = new List<EntitySweepCount>(plan.Entities.Count);

        foreach (var item in plan.Entities)
        {
            var count = await PurgeEntityAsync(
                    connection,
                    plan.CohortSchema,
                    runId,
                    plan.TenantId,
                    plan.AsOf.ToUniversalTime(),
                    item,
                    cancellationToken
                )
                .ConfigureAwait(false);
            counts.Add(count);
        }

        var completedAt = timeProvider.GetUtcNow().ToUniversalTime();
        await CompleteRunAsync(connection, plan.CohortSchema, runId, completedAt, cancellationToken)
            .ConfigureAwait(false);

        return new PurgeSweepRunOutcome(runId, startedAt, completedAt, counts);
    }

    private static async Task EnsureTableSupportedForPhase3PurgeAsync(
        NpgsqlConnection connection,
        RetainedEntityMetadata entity,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT c.relkind::text,
                   EXISTS (
                       SELECT 1
                       FROM pg_catalog.pg_constraint con
                       WHERE con.contype = 'f'
                         AND con.confrelid = c.oid
                   ) AS has_incoming_fk
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = @schema
              AND c.relname = @table;
            """,
            connection
        );
        cmd.Parameters.AddWithValue("schema", entity.Schema!);
        cmd.Parameters.AddWithValue("table", entity.TableName!);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        var relkind = reader.GetString(0);
        var hasIncomingFk = reader.GetBoolean(1);

        if (string.Equals(relkind, "p", StringComparison.Ordinal))
        {
            throw new NotImplementedException("Not implemented: slice 'sweep-purge'");
        }

        if (hasIncomingFk)
        {
            throw new NotImplementedException("Not implemented: slice 'fk-graph'");
        }
    }

    private static async Task InsertRunAsync(
        NpgsqlConnection connection,
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset startedAt,
        CancellationToken cancellationToken
    )
    {
        var runsTable = QualifyTable(cohortSchema, CohortTableSchema.RetentionRunsTable);

        await using var cmd = new NpgsqlCommand(
            $"""
            INSERT INTO {runsTable}
                (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES
                (@runId, @tenantId, 'sweep', 'running', @startedAt, NULL);
            """,
            connection
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.Add(
            new NpgsqlParameter("tenantId", NpgsqlDbType.Uuid)
            {
                Value = tenantId is { } tid ? tid : DBNull.Value,
            }
        );
        cmd.Parameters.AddWithValue("startedAt", startedAt);

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task CompleteRunAsync(
        NpgsqlConnection connection,
        string cohortSchema,
        Guid runId,
        DateTimeOffset completedAt,
        CancellationToken cancellationToken
    )
    {
        var runsTable = QualifyTable(cohortSchema, CohortTableSchema.RetentionRunsTable);

        await using var cmd = new NpgsqlCommand(
            $"""
            UPDATE {runsTable}
            SET status = 'completed',
                completed_at = @completedAt
            WHERE run_id = @runId;
            """,
            connection
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("completedAt", completedAt);

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<EntitySweepCount> PurgeEntityAsync(
        NpgsqlConnection connection,
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var isTenanted =
            tenantId is not null && !entity.IsTenantless && entity.TenantColumn is not null;
        var cutoffParameter = CreateCutoffParameter(item);
        var tenantParameter = isTenanted
            ? CreateTenantParameter(entity.TenantColumn!, tenantId!.Value)
            : null;

        var (nullAnchorCount, retainedCount) = await CountNonDueRowsAsync(
                connection,
                entity,
                cutoffParameter,
                tenantParameter,
                cancellationToken
            )
            .ConfigureAwait(false);

        long totalAffected = 0;
        long totalHeld = 0;
        object[]? lastPkValues = null;

        while (true)
        {
            var batch = await ExecuteBatchAsync(
                    connection,
                    cohortSchema,
                    runId,
                    asOfUtc,
                    entity,
                    cutoffParameter,
                    tenantParameter,
                    lastPkValues,
                    cancellationToken
                )
                .ConfigureAwait(false);

            totalAffected += batch.Affected;
            totalHeld += batch.Held;

            if (batch.BatchCount < options.BatchSize)
            {
                break;
            }

            lastPkValues = batch.LastPkValues;
        }

        await InsertEntitySummaryAsync(
                connection,
                cohortSchema,
                runId,
                entity,
                totalAffected,
                totalHeld,
                nullAnchorCount,
                cancellationToken
            )
            .ConfigureAwait(false);

        return new EntitySweepCount(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: isTenanted ? tenantId : null,
            Strategy: RetentionStrategy.Purge,
            Affected: totalAffected,
            HeldCount: totalHeld,
            SkippedCount: 0,
            NullAnchorCount: nullAnchorCount,
            RetainedCount: retainedCount,
            DeferredCount: 0,
            BlockedCount: 0
        );
    }

    private static async Task<(long NullAnchorCount, long RetainedCount)> CountNonDueRowsAsync(
        NpgsqlConnection connection,
        RetainedEntityMetadata entity,
        ParameterSpec cutoffParameter,
        ParameterSpec? tenantParameter,
        CancellationToken cancellationToken
    )
    {
        var qualifiedTable = QualifyTable(entity.Schema!, entity.TableName!);
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(entity.AnchorColumn.ColumnName);
        var whereClause = tenantParameter is not null
            ? $"WHERE {CohortHoldGuardSql.QuoteIdentifier(entity.TenantColumn!.ColumnName)} = @tenantId"
            : string.Empty;

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT
                COUNT(*) FILTER (WHERE {quotedAnchor} IS NULL),
                COUNT(*) FILTER (WHERE {quotedAnchor} IS NOT NULL AND {quotedAnchor} > @cutoff)
            FROM {qualifiedTable}
            {whereClause};
            """,
            connection
        );
        cmd.Parameters.Add(cutoffParameter.ToParameter("cutoff"));
        if (tenantParameter is not null)
        {
            cmd.Parameters.Add(tenantParameter.ToParameter("tenantId"));
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return (0, 0);
        }

        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private async Task<BatchOutcome> ExecuteBatchAsync(
        NpgsqlConnection connection,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        RetainedEntityMetadata entity,
        ParameterSpec cutoffParameter,
        ParameterSpec? tenantParameter,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var quotedCohortSchema = CohortHoldGuardSql.QuoteIdentifier(cohortSchema);
        var qualifiedTable = QualifyTable(entity.Schema!, entity.TableName!);
        var qualifiedRunRowsTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(entity.AnchorColumn.ColumnName);

        var pkCount = entity.PrimaryKeyColumns.Count;
        var quotedPkCols = new string[pkCount];
        var keyValueExprs = new string[pkCount];
        var orderAscParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(entity.PrimaryKeyColumns[i].ColumnName);
            quotedPkCols[i] = q;
            keyValueExprs[i] =
                $"{quotedCohortSchema}.{CohortHoldGuardSql.KeyValueFunctionName}({q})";
            orderAscParts[i] = $"{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
        }

        var pkColsList = string.Join(", ", quotedPkCols);
        var orderAsc = string.Join(", ", orderAscParts);
        var orderDesc = string.Join(", ", orderDescParts);
        var lastRowColsList = string.Join(", ", lastRowSelectCols);
        var keyTextExpr =
            $"{quotedCohortSchema}.{CohortHoldGuardSql.KeyTextFunctionName}({string.Join(", ", keyValueExprs)})";

        var tenantPredicate = tenantParameter is not null
            ? $"AND {CohortHoldGuardSql.QuoteIdentifier(entity.TenantColumn!.ColumnName)} = @tenantId"
            : string.Empty;

        var keysetPredicate = string.Empty;
        if (lastPkValues is not null)
        {
            if (pkCount == 1)
            {
                keysetPredicate = $"AND {quotedPkCols[0]} > @lastPk0";
            }
            else
            {
                var paramNames = new string[pkCount];
                for (var i = 0; i < pkCount; i++)
                {
                    paramNames[i] = $"@lastPk{i.ToString(CultureInfo.InvariantCulture)}";
                }

                keysetPredicate = $"AND ({pkColsList}) > ({string.Join(", ", paramNames)})";
            }
        }

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "candidates.__cohort_record_key",
            "asOf"
        );

        var sql = $"""
            WITH candidates AS (
                SELECT ctid,
                       {pkColsList},
                       {keyTextExpr} AS __cohort_record_key
                FROM {qualifiedTable}
                WHERE {quotedAnchor} IS NOT NULL
                  AND {quotedAnchor} <= @cutoff
                  {tenantPredicate}
                  {keysetPredicate}
                ORDER BY {orderAsc}
                LIMIT @batchSize
                FOR UPDATE SKIP LOCKED
            ),
            classified AS (
                SELECT candidates.ctid,
                       {string.Join(", ", quotedPkCols.Select(c => $"candidates.{c}"))},
                       candidates.__cohort_record_key,
                       {activeHoldExists} AS __cohort_is_held
                FROM candidates
            ),
            deleted AS (
                DELETE FROM {qualifiedTable} t
                USING classified c
                WHERE t.ctid = c.ctid
                  AND NOT c.__cohort_is_held
                RETURNING c.__cohort_record_key
            ),
            logged AS (
                INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                SELECT @runId, @entityId, d.__cohort_record_key
                FROM deleted d
                ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                RETURNING 1
            ),
            last_row AS (
                SELECT {pkColsList}
                FROM classified
                ORDER BY {orderDesc}
                LIMIT 1
            )
            SELECT
                (SELECT COUNT(*) FROM classified)::bigint,
                (SELECT COUNT(*) FROM deleted)::bigint,
                (SELECT COUNT(*) FROM classified WHERE __cohort_is_held)::bigint,
                (SELECT COUNT(*) FROM logged)::bigint,
                {lastRowColsList}
            FROM last_row lr;
            """;

        await using var transaction = await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        var lockTimeoutMs = (long)options.LockTimeout.TotalMilliseconds;
        await using (
            var lockCmd = new NpgsqlCommand(
                $"SET LOCAL lock_timeout = '{lockTimeoutMs.ToString(CultureInfo.InvariantCulture)}ms';",
                connection,
                transaction
            )
        )
        {
            await lockCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        BatchOutcome outcome;
        await using (var cmd = new NpgsqlCommand(sql, connection, transaction))
        {
            cmd.Parameters.Add(cutoffParameter.ToParameter("cutoff"));
            cmd.Parameters.AddWithValue("batchSize", options.BatchSize);
            cmd.Parameters.AddWithValue("entityId", entity.EntityId);
            cmd.Parameters.AddWithValue("asOf", asOfUtc);
            cmd.Parameters.AddWithValue("runId", runId);

            if (tenantParameter is not null)
            {
                cmd.Parameters.Add(tenantParameter.ToParameter("tenantId"));
            }

            if (lastPkValues is not null)
            {
                for (var i = 0; i < pkCount; i++)
                {
                    cmd.Parameters.AddWithValue(
                        $"lastPk{i.ToString(CultureInfo.InvariantCulture)}",
                        lastPkValues[i]
                    );
                }
            }

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                outcome = new BatchOutcome(0, 0, 0, null);
            }
            else
            {
                var batchCount = reader.GetInt64(0);
                var affected = reader.GetInt64(1);
                var held = reader.GetInt64(2);
                var nextPk = new object[pkCount];
                for (var i = 0; i < pkCount; i++)
                {
                    nextPk[i] = reader.GetValue(4 + i);
                }

                outcome = new BatchOutcome(batchCount, affected, held, nextPk);
            }
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return outcome;
    }

    private static async Task InsertEntitySummaryAsync(
        NpgsqlConnection connection,
        string cohortSchema,
        Guid runId,
        RetainedEntityMetadata entity,
        long affected,
        long held,
        long nullAnchor,
        CancellationToken cancellationToken
    )
    {
        var summariesTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunEntitySummariesTable
        );

        await using var cmd = new NpgsqlCommand(
            $"""
            INSERT INTO {summariesTable}
                (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
            VALUES
                (@runId, @entityId, @category, 'purge', @affected, @held, 0, 0, @nullAnchor);
            """,
            connection
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("entityId", entity.EntityId);
        cmd.Parameters.AddWithValue("category", entity.Category);
        cmd.Parameters.AddWithValue("affected", affected);
        cmd.Parameters.AddWithValue("held", held);
        cmd.Parameters.AddWithValue("nullAnchor", nullAnchor);

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static ParameterSpec CreateCutoffParameter(PurgeEntityWorkItem item)
    {
        var column = item.Entity.AnchorColumn;
        var underlyingClrType = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
        var isTimestampWithoutTimeZone = IsTimestampWithoutTimeZone(column.StoreType);

        object modelValue;
        if (underlyingClrType == typeof(DateOnly))
        {
            modelValue = item.EffectiveCutoffDate;
        }
        else if (underlyingClrType == typeof(DateTime))
        {
            modelValue = isTimestampWithoutTimeZone
                ? DateTime.SpecifyKind(
                    item.EffectiveCutoffUtc.UtcDateTime,
                    DateTimeKind.Unspecified
                )
                : item.EffectiveCutoffUtc.UtcDateTime;
        }
        else
        {
            modelValue = item.EffectiveCutoffUtc;
        }

        var providerValue = ConvertColumnValue(column, modelValue);

        if (providerValue is DateOnly dateOnly)
        {
            return new ParameterSpec(dateOnly, NpgsqlDbType.Date);
        }

        if (providerValue is DateTime dateTime)
        {
            if (isTimestampWithoutTimeZone)
            {
                return new ParameterSpec(
                    DateTime.SpecifyKind(dateTime, DateTimeKind.Unspecified),
                    NpgsqlDbType.Timestamp
                );
            }

            return new ParameterSpec(
                DateTime.SpecifyKind(dateTime, DateTimeKind.Utc),
                NpgsqlDbType.TimestampTz
            );
        }

        if (providerValue is DateTimeOffset dto)
        {
            if (isTimestampWithoutTimeZone)
            {
                return new ParameterSpec(
                    DateTime.SpecifyKind(dto.UtcDateTime, DateTimeKind.Unspecified),
                    NpgsqlDbType.Timestamp
                );
            }

            return new ParameterSpec(dto.ToUniversalTime(), NpgsqlDbType.TimestampTz);
        }

        return new ParameterSpec(providerValue, null);
    }

    private static ParameterSpec CreateTenantParameter(ColumnMetadata tenantColumn, Guid tenantId)
    {
        var providerValue = ConvertColumnValue(tenantColumn, tenantId);
        return new ParameterSpec(providerValue, providerValue is Guid ? NpgsqlDbType.Uuid : null);
    }

    private static bool IsTimestampWithoutTimeZone(string storeType)
    {
        if (string.IsNullOrWhiteSpace(storeType))
        {
            return false;
        }

        if (
            storeType.Contains("timestamptz", StringComparison.OrdinalIgnoreCase)
            || storeType.Contains("with time zone", StringComparison.OrdinalIgnoreCase)
        )
        {
            return false;
        }

        return storeType.Contains("timestamp", StringComparison.OrdinalIgnoreCase);
    }

    private static object ConvertColumnValue(ColumnMetadata column, object value)
    {
        if (column.ValueConverter is not { } converter)
        {
            return value;
        }

        if (converter.ModelClrType.IsInstanceOfType(value))
        {
            return converter.ConvertToProvider(value) ?? value;
        }

        if (converter.ProviderClrType.IsInstanceOfType(value))
        {
            return value;
        }

        return converter.ConvertToProvider(value) ?? value;
    }

    private static string QualifyTable(string schema, string table) =>
        $"{CohortHoldGuardSql.QuoteIdentifier(schema)}.{CohortHoldGuardSql.QuoteIdentifier(table)}";

    private sealed record ParameterSpec(object Value, NpgsqlDbType? DbType)
    {
        public NpgsqlParameter ToParameter(string name) =>
            DbType is { } dbType
                ? new NpgsqlParameter(name, dbType) { Value = Value }
                : new NpgsqlParameter(name, Value);
    }

    private sealed record BatchOutcome(
        long BatchCount,
        long Affected,
        long Held,
        object[]? LastPkValues
    );
}
