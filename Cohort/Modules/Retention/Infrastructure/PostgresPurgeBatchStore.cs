using System.Globalization;
using System.Runtime.ExceptionServices;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresPurgeBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract
) : IPurgeBatchStore
{
    public async Task EnsureTablesSupportedAsync(
        IReadOnlyList<RetainedEntityMetadata> entities,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(entities);
        if (entities.Count == 0)
        {
            return;
        }

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);
        var currentTransaction =
            dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

        foreach (var entity in entities)
        {
            await EnsureTableSupportedAsync(
                    lease.Connection,
                    currentTransaction,
                    entity,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    public async Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(item);

        var entity = item.Entity;
        var isTenanted =
            tenantId is not null && !entity.IsTenantless && entity.TenantColumn is not null;
        var dbContext = dbContextAccessor.GetRequiredDbContext();

        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var nonDue = await CountNonDueRowsAsync(
                dbContext,
                lease,
                item,
                isTenanted ? tenantId : null,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (nonDue.Deferred)
        {
            return new EntitySweepCount(
                EntityType: entity.EntityType,
                Category: entity.Category,
                TenantId: isTenanted ? tenantId : null,
                Strategy: RetentionStrategy.Purge,
                Affected: 0,
                HeldCount: 0,
                SkippedCount: 0,
                NullAnchorCount: 0,
                RetainedCount: 0,
                DeferredCount: 1,
                BlockedCount: 0
            );
        }

        long totalAffected = 0;
        long totalHeld = 0;
        long totalSkipped = 0;
        long totalDeferred = 0;
        object[]? lastPkValues = null;

        while (true)
        {
            var batch = await ExecuteBatchAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOfUtc,
                    item,
                    isTenanted ? tenantId : null,
                    lastPkValues,
                    cancellationToken
                )
                .ConfigureAwait(false);

            totalAffected += batch.Affected;
            totalHeld += batch.Held;
            totalSkipped += batch.Skipped;
            totalDeferred += batch.Deferred;

            if (batch.BreakLoop)
            {
                break;
            }

            lastPkValues = batch.LastPkValues;
        }

        return new EntitySweepCount(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: isTenanted ? tenantId : null,
            Strategy: RetentionStrategy.Purge,
            Affected: totalAffected,
            HeldCount: totalHeld,
            SkippedCount: totalSkipped,
            NullAnchorCount: nonDue.NullAnchorCount,
            RetainedCount: nonDue.RetainedCount,
            DeferredCount: totalDeferred,
            BlockedCount: 0
        );
    }

    private static async Task EnsureTableSupportedAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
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
            connection,
            transaction
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("schema", NpgsqlDbType.Text) { Value = entity.Schema! }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("table", NpgsqlDbType.Text) { Value = entity.TableName! }
        );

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

    private async Task<NonDueCountsOutcome> CountNonDueRowsAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        PurgeEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var qualifiedTable = QualifyTable(entity.Schema!, entity.TableName!);
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(entity.AnchorColumn.ColumnName);
        var whereClause = tenantId is not null
            ? $"WHERE {CohortHoldGuardSql.QuoteIdentifier(entity.TenantColumn!.ColumnName)} = @tenantId"
            : string.Empty;

        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            long nullAnchorCount = 0;
            long retainedCount = 0;

            await using (
                var cmd = new NpgsqlCommand(
                    $"""
                    SELECT
                        COUNT(*) FILTER (WHERE {quotedAnchor} IS NULL),
                        COUNT(*) FILTER (WHERE {quotedAnchor} IS NOT NULL AND {quotedAnchor} > @cutoff)
                    FROM {qualifiedTable}
                    {whereClause};
                    """,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                )
            )
            {
                cmd.Parameters.Add(
                    PostgresParameterBinder.CreateCutoffParameter(
                        entity.AnchorColumn,
                        item.EffectiveCutoffUtc,
                        item.EffectiveCutoffDate
                    )
                );
                if (tenantId is { } tid)
                {
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateTenantParameter(entity.TenantColumn!, tid)
                    );
                }

                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    nullAnchorCount = reader.GetInt64(0);
                    retainedCount = reader.GetInt64(1);
                }
            }

            await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
            return new NonDueCountsOutcome(Deferred: false, nullAnchorCount, retainedCount);
        }
        catch (PostgresException ex) when (IsDeferrableLockOrSerializationError(ex))
        {
            await RollbackAndVerifyCallerTransactionAsync(unitOfWork, ex).ConfigureAwait(false);
            return new NonDueCountsOutcome(Deferred: true, 0, 0);
        }
    }

    private async Task<BatchOutcome> ExecuteBatchAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        Guid? tenantId,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var qualifiedTable = QualifyTable(entity.Schema!, entity.TableName!);
        var qualifiedRunRowsTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(entity.AnchorColumn.ColumnName);

        var pkCount = entity.PrimaryKeyColumns.Count;
        var quotedPkCols = new string[pkCount];
        var quotedPkOnT = new string[pkCount];
        var pkJoinParts = new string[pkCount];
        var orderAscParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(entity.PrimaryKeyColumns[i].ColumnName);
            quotedPkCols[i] = q;
            quotedPkOnT[i] = $"t.{q}";
            pkJoinParts[i] = $"t.{q} = w.{q}";
            orderAscParts[i] = $"{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
        }

        var pkColsList = string.Join(", ", quotedPkCols);
        var pkJoinPredicate = string.Join(" AND ", pkJoinParts);
        var orderAsc = string.Join(", ", orderAscParts);
        var orderDesc = string.Join(", ", orderDescParts);
        var lastRowColsList = string.Join(", ", lastRowSelectCols);
        var keyTextExprOnT = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkOnT);

        var tenantPredicate = tenantId is not null
            ? $"AND {CohortHoldGuardSql.QuoteIdentifier(entity.TenantColumn!.ColumnName)} = @tenantId"
            : string.Empty;
        var tenantPredicateOnT = tenantId is not null
            ? $"AND t.{CohortHoldGuardSql.QuoteIdentifier(entity.TenantColumn!.ColumnName)} = @tenantId"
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

        var statement1Sql = $"""
            WITH win AS (
                SELECT {pkColsList}
                FROM {qualifiedTable}
                WHERE {quotedAnchor} IS NOT NULL
                  AND {quotedAnchor} <= @cutoff
                  {tenantPredicate}
                  {keysetPredicate}
                ORDER BY {orderAsc}
                LIMIT @batchSize
            ),
            locked AS (
                SELECT t.ctid::text AS row_ctid,
                       {keyTextExprOnT} AS __cohort_record_key
                FROM win w
                JOIN {qualifiedTable} t ON {pkJoinPredicate}
                WHERE t.{quotedAnchor} IS NOT NULL
                  AND t.{quotedAnchor} <= @cutoff
                  {tenantPredicateOnT}
                FOR UPDATE OF t SKIP LOCKED
            ),
            locked_agg AS (
                SELECT
                    COALESCE(array_agg(row_ctid), ARRAY[]::text[]) AS locked_ctids,
                    COALESCE(array_agg(__cohort_record_key), ARRAY[]::text[]) AS locked_keys
                FROM locked
            ),
            last_row AS (
                SELECT {pkColsList}
                FROM win
                ORDER BY {orderDesc}
                LIMIT 1
            )
            SELECT
                (SELECT COUNT(*) FROM win)::bigint,
                la.locked_ctids,
                la.locked_keys,
                {lastRowColsList}
            FROM last_row lr
            CROSS JOIN locked_agg la;
            """;

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var statement2Sql = $"""
            WITH locked AS (
                SELECT u.row_ctid::tid AS row_ctid,
                       u.__cohort_record_key
                FROM unnest(@lockedCtids, @lockedKeys) AS u(row_ctid, __cohort_record_key)
            ),
            classified AS (
                SELECT locked.row_ctid,
                       locked.__cohort_record_key,
                       {activeHoldExists} AS __cohort_is_held
                FROM locked
            ),
            deleted AS (
                DELETE FROM {qualifiedTable} t
                USING classified c
                WHERE t.ctid = c.row_ctid
                  AND NOT c.__cohort_is_held
                RETURNING c.__cohort_record_key
            ),
            logged AS (
                INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                SELECT @runId, @entityId, d.__cohort_record_key
                FROM deleted d
                ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                RETURNING 1
            )
            SELECT
                (SELECT COUNT(*) FROM deleted)::bigint,
                (SELECT COUNT(*) FROM classified WHERE __cohort_is_held)::bigint,
                (SELECT COUNT(*) FROM logged)::bigint;
            """;

        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        var statement1Succeeded = false;
        long windowCount = 0;
        string[] lockedCtids = [];
        string[] lockedKeys = [];
        object[]? nextPk = null;

        try
        {
            await using (
                var lockCmd = new NpgsqlCommand(
                    statement1Sql,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                )
            )
            {
                lockCmd.Parameters.Add(
                    PostgresParameterBinder.CreateCutoffParameter(
                        entity.AnchorColumn,
                        item.EffectiveCutoffUtc,
                        item.EffectiveCutoffDate
                    )
                );
                lockCmd.Parameters.Add(
                    new NpgsqlParameter("batchSize", NpgsqlDbType.Integer)
                    {
                        Value = options.BatchSize,
                    }
                );

                if (tenantId is { } tid)
                {
                    lockCmd.Parameters.Add(
                        PostgresParameterBinder.CreateTenantParameter(entity.TenantColumn!, tid)
                    );
                }

                if (lastPkValues is not null)
                {
                    for (var i = 0; i < pkCount; i++)
                    {
                        lockCmd.Parameters.Add(
                            PostgresParameterBinder.CreateProviderParameter(
                                entity.PrimaryKeyColumns[i],
                                $"lastPk{i.ToString(CultureInfo.InvariantCulture)}",
                                lastPkValues[i]
                            )
                        );
                    }
                }

                await using var reader = await lockCmd
                    .ExecuteReaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    await reader.DisposeAsync().ConfigureAwait(false);
                    await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return BatchOutcome.Empty;
                }

                windowCount = reader.GetInt64(0);
                lockedCtids = reader.GetFieldValue<string[]>(1);
                lockedKeys = reader.GetFieldValue<string[]>(2);
                nextPk = new object[pkCount];
                for (var i = 0; i < pkCount; i++)
                {
                    nextPk[i] = reader.GetValue(3 + i);
                }
            }

            statement1Succeeded = true;

            long affected = 0;
            long held = 0;
            var skipped = windowCount - lockedCtids.Length;

            if (lockedCtids.Length > 0)
            {
                // Statement 2 runs in its own statement after Statement 1's FOR UPDATE locks are
                // held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold committed
                // before the row lock was acquired.
                await using var deleteCmd = new NpgsqlCommand(
                    statement2Sql,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                );
                deleteCmd.Parameters.Add(
                    new NpgsqlParameter("lockedCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                    {
                        Value = lockedCtids,
                    }
                );
                deleteCmd.Parameters.Add(
                    new NpgsqlParameter("lockedKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                    {
                        Value = lockedKeys,
                    }
                );
                deleteCmd.Parameters.Add(
                    new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entity.EntityId }
                );
                deleteCmd.Parameters.Add(
                    new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
                );
                deleteCmd.Parameters.Add(
                    new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                );

                await using var reader = await deleteCmd
                    .ExecuteReaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    affected = reader.GetInt64(0);
                    held = reader.GetInt64(1);
                }
            }

            await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);

            return new BatchOutcome(
                Affected: affected,
                Held: held,
                Skipped: skipped,
                Deferred: 0,
                LastPkValues: nextPk,
                BreakLoop: windowCount < options.BatchSize
            );
        }
        catch (PostgresException ex) when (IsDeferrableLockOrSerializationError(ex))
        {
            await RollbackAndVerifyCallerTransactionAsync(unitOfWork, ex).ConfigureAwait(false);

            if (!statement1Succeeded)
            {
                return new BatchOutcome(
                    Affected: 0,
                    Held: 0,
                    Skipped: 0,
                    Deferred: 1,
                    LastPkValues: null,
                    BreakLoop: true
                );
            }

            return new BatchOutcome(
                Affected: 0,
                Held: 0,
                Skipped: windowCount - lockedCtids.Length,
                Deferred: lockedCtids.Length,
                LastPkValues: nextPk,
                BreakLoop: windowCount < options.BatchSize
            );
        }
    }

    private static async Task RollbackAndVerifyCallerTransactionAsync(
        PostgresUnitOfWork unitOfWork,
        PostgresException originalException
    )
    {
        try
        {
            await unitOfWork.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (PostgresException rollbackEx)
            when (string.Equals(
                    rollbackEx.SqlState,
                    PostgresErrorCodes.InFailedSqlTransaction,
                    StringComparison.Ordinal
                )
            )
        {
            ExceptionDispatchInfo.Capture(originalException).Throw();
        }

        if (!unitOfWork.HasCallerTransaction)
        {
            return;
        }

        if (
            string.Equals(
                originalException.SqlState,
                PostgresErrorCodes.SerializationFailure,
                StringComparison.Ordinal
            )
        )
        {
            // A caller-owned SERIALIZABLE or REPEATABLE READ transaction cannot safely continue
            // past 40001; propagate the original PostgresException rather than deferring or
            // letting a subsequent command fail with 25P02.
            ExceptionDispatchInfo.Capture(originalException).Throw();
        }

        // PostgresUnitOfWork.RollbackAsync tolerates 25P02 during savepoint rollback. Probe the
        // outer caller transaction so an aborted caller transaction propagates the original
        // PostgresException instead of failing with 25P02 on the next call.
        try
        {
            await using var probe = new NpgsqlCommand(
                "SELECT 1;",
                unitOfWork.Connection,
                unitOfWork.Transaction
            );
            await probe.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (PostgresException probeEx)
            when (string.Equals(
                    probeEx.SqlState,
                    PostgresErrorCodes.InFailedSqlTransaction,
                    StringComparison.Ordinal
                )
            )
        {
            ExceptionDispatchInfo.Capture(originalException).Throw();
        }
    }

    private static bool IsDeferrableLockOrSerializationError(PostgresException ex) =>
        string.Equals(ex.SqlState, PostgresErrorCodes.LockNotAvailable, StringComparison.Ordinal)
        || string.Equals(ex.SqlState, PostgresErrorCodes.DeadlockDetected, StringComparison.Ordinal)
        || string.Equals(
            ex.SqlState,
            PostgresErrorCodes.SerializationFailure,
            StringComparison.Ordinal
        );

    private static string QualifyTable(string schema, string table) =>
        $"{CohortHoldGuardSql.QuoteIdentifier(schema)}.{CohortHoldGuardSql.QuoteIdentifier(table)}";

    private sealed record NonDueCountsOutcome(
        bool Deferred,
        long NullAnchorCount,
        long RetainedCount
    );

    private sealed record BatchOutcome(
        long Affected,
        long Held,
        long Skipped,
        long Deferred,
        object[]? LastPkValues,
        bool BreakLoop
    )
    {
        public static readonly BatchOutcome Empty = new(0, 0, 0, 0, null, BreakLoop: true);
    }
}
