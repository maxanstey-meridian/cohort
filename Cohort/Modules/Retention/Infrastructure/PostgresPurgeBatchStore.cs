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
    private const int MaxParametersPerDeleteStatement = 30000;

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
            await EnsureEntityTablesSupportedAsync(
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
        var scopedTenantId = isTenanted ? tenantId : null;

        if (entity.PhysicalTables.Count == 0)
        {
            return ZeroCount(entity, scopedTenantId);
        }

        if (
            entity.MappingKind == EntityMappingKind.Tph
            && entity.TphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return ZeroCount(entity, scopedTenantId);
        }

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        switch (entity.MappingKind)
        {
            case EntityMappingKind.Tpt:
                return await ExecuteTptEntityAsync(
                        dbContext,
                        lease,
                        cohortSchema,
                        runId,
                        asOfUtc,
                        item,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            case EntityMappingKind.Tpc:
                return await ExecuteTpcEntityAsync(
                        dbContext,
                        lease,
                        cohortSchema,
                        runId,
                        asOfUtc,
                        item,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            default:
                var target = entity.PhysicalTables[0];
                var tphFilter =
                    entity.MappingKind == EntityMappingKind.Tph ? entity.TphFilter : null;
                var totals = await ExecuteSingleTableAsync(
                        dbContext,
                        lease,
                        cohortSchema,
                        runId,
                        asOfUtc,
                        item,
                        target,
                        tphFilter,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return ToEntitySweepCount(entity, scopedTenantId, totals);
        }
    }

    private static async Task EnsureEntityTablesSupportedAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        RetainedEntityMetadata entity,
        CancellationToken cancellationToken
    )
    {
        var inheritanceLinks =
            entity.MappingKind == EntityMappingKind.Tpt
                ? entity.TptHierarchy?.InheritanceLinks
                : null;

        foreach (var target in entity.PhysicalTables)
        {
            await using var cmd = new NpgsqlCommand(
                """
                WITH RECURSIVE target_hierarchy AS (
                    SELECT c.oid, c.relname, c.relnamespace, c.relkind
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n
                      ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema
                      AND c.relname = @table
                    UNION ALL
                    SELECT child.oid, child.relname, child.relnamespace, child.relkind
                    FROM target_hierarchy parent
                    JOIN pg_catalog.pg_inherits inh
                      ON inh.inhparent = parent.oid
                    JOIN pg_catalog.pg_class child
                      ON child.oid = inh.inhrelid
                    WHERE parent.relkind = 'p'
                      AND child.relkind IN ('p', 'r')
                )
                SELECT
                    child_ns.nspname::text AS child_schema,
                    child_cls.relname::text AS child_table,
                    (
                        SELECT array_agg(a.attname::text ORDER BY u.ord)
                        FROM unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
                        JOIN pg_catalog.pg_attribute a
                          ON a.attrelid = con.conrelid
                         AND a.attnum = u.attnum
                    ) AS child_cols,
                    parent_ns.nspname::text AS parent_schema,
                    parent_cls.relname::text AS parent_table,
                    (
                        SELECT array_agg(a.attname::text ORDER BY u.ord)
                        FROM unnest(con.confkey) WITH ORDINALITY AS u(attnum, ord)
                        JOIN pg_catalog.pg_attribute a
                          ON a.attrelid = con.confrelid
                         AND a.attnum = u.attnum
                    ) AS parent_cols
                FROM target_hierarchy parent_cls
                JOIN pg_catalog.pg_namespace parent_ns
                  ON parent_ns.oid = parent_cls.relnamespace
                JOIN pg_catalog.pg_constraint con
                  ON con.contype = 'f'
                 AND con.confrelid = parent_cls.oid
                JOIN pg_catalog.pg_class child_cls
                  ON child_cls.oid = con.conrelid
                JOIN pg_catalog.pg_namespace child_ns
                  ON child_ns.oid = child_cls.relnamespace;
                """,
                connection,
                transaction
            );
            cmd.Parameters.Add(
                new NpgsqlParameter("schema", NpgsqlDbType.Text) { Value = target.Schema }
            );
            cmd.Parameters.Add(
                new NpgsqlParameter("table", NpgsqlDbType.Text) { Value = target.TableName }
            );

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var childSchema = reader.GetString(0);
                var childTable = reader.GetString(1);
                var childCols = reader.GetFieldValue<string[]>(2);
                var parentSchema = reader.GetString(3);
                var parentTable = reader.GetString(4);
                var parentCols = reader.GetFieldValue<string[]>(5);

                if (
                    inheritanceLinks is null
                    || !MatchesTptInheritanceLink(
                        inheritanceLinks,
                        childSchema,
                        childTable,
                        childCols,
                        parentSchema,
                        parentTable,
                        parentCols
                    )
                )
                {
                    throw new NotImplementedException("Not implemented: slice 'fk-graph'");
                }
            }
        }
    }

    private static bool MatchesTptInheritanceLink(
        IReadOnlyList<TptInheritanceLink> inheritanceLinks,
        string childSchema,
        string childTable,
        string[] childCols,
        string parentSchema,
        string parentTable,
        string[] parentCols
    )
    {
        for (var i = 0; i < inheritanceLinks.Count; i++)
        {
            var link = inheritanceLinks[i];
            if (
                string.Equals(link.ChildSchema, childSchema, StringComparison.Ordinal)
                && string.Equals(link.ChildTable, childTable, StringComparison.Ordinal)
                && string.Equals(link.ParentSchema, parentSchema, StringComparison.Ordinal)
                && string.Equals(link.ParentTable, parentTable, StringComparison.Ordinal)
                && ColumnsMatch(link.ChildPkColumns, childCols)
                && ColumnsMatch(link.ParentPkColumns, parentCols)
            )
            {
                return true;
            }
        }

        return false;
    }

    private static bool ColumnsMatch(IReadOnlyList<string> expected, string[] actual)
    {
        if (expected.Count != actual.Length)
        {
            return false;
        }

        for (var i = 0; i < expected.Count; i++)
        {
            if (!string.Equals(expected[i], actual[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private async Task<EntitySweepCount> ExecuteTpcEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        long totalAffected = 0;
        long totalHeld = 0;
        long totalSkipped = 0;
        long totalNullAnchor = 0;
        long totalRetained = 0;
        long totalDeferred = 0;

        foreach (var target in item.Entity.PhysicalTables)
        {
            var tableTotals = await ExecuteSingleTableAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOfUtc,
                    item,
                    target,
                    tphFilter: null,
                    scopedTenantId,
                    cancellationToken
                )
                .ConfigureAwait(false);

            totalAffected += tableTotals.Affected;
            totalHeld += tableTotals.Held;
            totalSkipped += tableTotals.Skipped;
            totalNullAnchor += tableTotals.NullAnchor;
            totalRetained += tableTotals.Retained;
            totalDeferred += tableTotals.Deferred;
        }

        return ToEntitySweepCount(
            item.Entity,
            scopedTenantId,
            new TableSweepTotals(
                totalAffected,
                totalHeld,
                totalSkipped,
                totalNullAnchor,
                totalRetained,
                totalDeferred
            )
        );
    }

    private async Task<TableSweepTotals> ExecuteSingleTableAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var anchorColumn = target.AnchorColumn ?? item.Entity.AnchorColumn;
        var tenantColumn = scopedTenantId is not null
            ? target.TenantColumn ?? item.Entity.TenantColumn
            : null;

        var nonDue = await CountSingleTableNonDueRowsAsync(
                dbContext,
                lease,
                target,
                anchorColumn,
                tenantColumn,
                tphFilter,
                item,
                scopedTenantId,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (nonDue.Deferred)
        {
            return new TableSweepTotals(0, 0, 0, 0, 0, Deferred: 1);
        }

        long totalAffected = 0;
        long totalHeld = 0;
        long totalSkipped = 0;
        long totalDeferred = 0;
        object[]? lastPkValues = null;

        while (true)
        {
            var batch = await ExecuteSingleTableBatchAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOfUtc,
                    item,
                    target,
                    anchorColumn,
                    tenantColumn,
                    tphFilter,
                    scopedTenantId,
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

        return new TableSweepTotals(
            totalAffected,
            totalHeld,
            totalSkipped,
            nonDue.NullAnchorCount,
            nonDue.RetainedCount,
            totalDeferred
        );
    }

    private async Task<NonDueCountsOutcome> CountSingleTableNonDueRowsAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        PhysicalTableTarget target,
        ColumnMetadata anchorColumn,
        ColumnMetadata? tenantColumn,
        TphFilterMetadata? tphFilter,
        PurgeEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName);

        var predicates = new List<string>(2);
        if (tenantId is not null && tenantColumn is not null)
        {
            predicates.Add(
                $"{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)} = @tenantId"
            );
        }

        if (tphFilter is { MatchesAllRows: false } filter)
        {
            predicates.Add(BuildTphDiscriminatorPredicate(filter, aliasPrefix: null));
        }

        var whereClause =
            predicates.Count > 0 ? $"WHERE {string.Join(" AND ", predicates)}" : string.Empty;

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
                        anchorColumn,
                        item.EffectiveCutoffUtc,
                        item.EffectiveCutoffDate
                    )
                );
                if (tenantId is { } tid && tenantColumn is not null)
                {
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateTenantParameter(tenantColumn, tid)
                    );
                }

                AddTphDiscriminatorParameters(cmd, tphFilter);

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

    private async Task<BatchOutcome> ExecuteSingleTableBatchAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        PhysicalTableTarget target,
        ColumnMetadata anchorColumn,
        ColumnMetadata? tenantColumn,
        TphFilterMetadata? tphFilter,
        Guid? tenantId,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
        var qualifiedRunRowsTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName);

        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var quotedPkCols = new string[pkCount];
        var quotedPkOnT = new string[pkCount];
        var pkJoinParts = new string[pkCount];
        var orderAscParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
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

        var tenantPredicate =
            tenantId is not null && tenantColumn is not null
                ? $"AND {CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)} = @tenantId"
                : string.Empty;
        var tenantPredicateOnT =
            tenantId is not null && tenantColumn is not null
                ? $"AND t.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)} = @tenantId"
                : string.Empty;

        var tphPredicate = tphFilter is { MatchesAllRows: false } filter
            ? $"AND {BuildTphDiscriminatorPredicate(filter, aliasPrefix: null)}"
            : string.Empty;
        var tphPredicateOnT = tphFilter is { MatchesAllRows: false } filterOnT
            ? $"AND {BuildTphDiscriminatorPredicate(filterOnT, aliasPrefix: "t")}"
            : string.Empty;

        var keysetPredicate = BuildKeysetPredicate(quotedPkCols, lastPkValues);

        var statement1Sql = $"""
            WITH win AS (
                SELECT {pkColsList}
                FROM {qualifiedTable}
                WHERE {quotedAnchor} IS NOT NULL
                  AND {quotedAnchor} <= @cutoff
                  {tenantPredicate}
                  {tphPredicate}
                  {keysetPredicate}
                ORDER BY {orderAsc}
                LIMIT @batchSize
            ),
            locked AS (
                SELECT t.tableoid::text AS row_tableoid,
                       t.ctid::text AS row_ctid,
                       {keyTextExprOnT} AS __cohort_record_key
                FROM win w
                JOIN {qualifiedTable} t ON {pkJoinPredicate}
                WHERE t.{quotedAnchor} IS NOT NULL
                  AND t.{quotedAnchor} <= @cutoff
                  {tenantPredicateOnT}
                  {tphPredicateOnT}
                FOR UPDATE OF t SKIP LOCKED
            ),
            locked_agg AS (
                SELECT
                    COALESCE(array_agg(row_tableoid), ARRAY[]::text[]) AS locked_tableoids,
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
                la.locked_tableoids,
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
                SELECT u.row_tableoid::oid AS row_tableoid,
                       u.row_ctid::tid AS row_ctid,
                       u.__cohort_record_key
                FROM unnest(@lockedTableOids, @lockedCtids, @lockedKeys)
                    AS u(row_tableoid, row_ctid, __cohort_record_key)
            ),
            classified AS (
                SELECT locked.row_tableoid,
                       locked.row_ctid,
                       locked.__cohort_record_key,
                       {activeHoldExists} AS __cohort_is_held
                FROM locked
            ),
            deleted AS (
                DELETE FROM {qualifiedTable} t
                USING classified c
                WHERE t.tableoid = c.row_tableoid
                  AND t.ctid = c.row_ctid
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
        string[] lockedTableOids = [];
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
                        anchorColumn,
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

                if (tenantId is { } tid && tenantColumn is not null)
                {
                    lockCmd.Parameters.Add(
                        PostgresParameterBinder.CreateTenantParameter(tenantColumn, tid)
                    );
                }

                AddTphDiscriminatorParameters(lockCmd, tphFilter);
                AddLastPkParameters(lockCmd, pkColumns, lastPkValues);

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
                lockedTableOids = reader.GetFieldValue<string[]>(1);
                lockedCtids = reader.GetFieldValue<string[]>(2);
                lockedKeys = reader.GetFieldValue<string[]>(3);
                nextPk = new object[pkCount];
                for (var i = 0; i < pkCount; i++)
                {
                    nextPk[i] = reader.GetValue(4 + i);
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
                    new NpgsqlParameter("lockedTableOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                    {
                        Value = lockedTableOids,
                    }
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

    private async Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        if (
            entity.TptHierarchy is not { } hierarchy
            || entity.Schema is null
            || entity.TableName is null
        )
        {
            return ZeroCount(entity, scopedTenantId);
        }

        var tptPlan = BuildTptSqlPlan(entity, hierarchy, scopedTenantId is not null);

        var nonDue = await CountTptNonDueRowsAsync(
                dbContext,
                lease,
                tptPlan,
                item,
                scopedTenantId,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (nonDue.Deferred)
        {
            return ToEntitySweepCount(
                entity,
                scopedTenantId,
                new TableSweepTotals(0, 0, 0, 0, 0, Deferred: 1)
            );
        }

        long totalAffected = 0;
        long totalHeld = 0;
        long totalSkipped = 0;
        long totalDeferred = 0;
        object[]? lastPkValues = null;

        while (true)
        {
            var batch = await ExecuteTptBatchAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOfUtc,
                    item,
                    hierarchy,
                    tptPlan,
                    scopedTenantId,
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

        return ToEntitySweepCount(
            entity,
            scopedTenantId,
            new TableSweepTotals(
                totalAffected,
                totalHeld,
                totalSkipped,
                nonDue.NullAnchorCount,
                nonDue.RetainedCount,
                totalDeferred
            )
        );
    }

    private async Task<NonDueCountsOutcome> CountTptNonDueRowsAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        TptSqlPlan plan,
        PurgeEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var predicates = new List<string>(1 + plan.ExcludedPredicates.Count);
        if (tenantId is not null && plan.TenantExpr is not null)
        {
            predicates.Add($"{plan.TenantExpr} = @tenantId");
        }

        predicates.AddRange(plan.ExcludedPredicates);

        var whereClause =
            predicates.Count > 0 ? $"WHERE {string.Join(" AND ", predicates)}" : string.Empty;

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
                        COUNT(*) FILTER (WHERE {plan.AnchorExpr} IS NULL),
                        COUNT(*) FILTER (WHERE {plan.AnchorExpr} IS NOT NULL AND {plan.AnchorExpr} > @cutoff)
                    FROM {plan.QualifiedOwningTable} t
                    {plan.AncestorJoinClause}
                    {whereClause};
                    """,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                )
            )
            {
                cmd.Parameters.Add(
                    PostgresParameterBinder.CreateCutoffParameter(
                        plan.AnchorColumn,
                        item.EffectiveCutoffUtc,
                        item.EffectiveCutoffDate
                    )
                );
                if (tenantId is { } tid && plan.TenantColumn is not null)
                {
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateTenantParameter(plan.TenantColumn, tid)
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

    private async Task<BatchOutcome> ExecuteTptBatchAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOfUtc,
        PurgeEntityWorkItem item,
        TptHierarchyMetadata hierarchy,
        TptSqlPlan plan,
        Guid? tenantId,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var pkColumns = entity.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var qualifiedRunRowsTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );

        var keyTextExprOnT = CohortHoldGuardSql.BuildKeyTextExpression(
            cohortSchema,
            plan.QuotedPkOnT
        );
        var tenantPredicate =
            tenantId is not null && plan.TenantExpr is not null
                ? $"AND {plan.TenantExpr} = @tenantId"
                : string.Empty;
        var excludedPredicateClause =
            plan.ExcludedPredicates.Count > 0
                ? string.Join("\n", plan.ExcludedPredicates.Select(predicate => $"AND {predicate}"))
                : string.Empty;
        var keysetPredicate = BuildKeysetPredicate(plan.QuotedPkOnT, lastPkValues);

        var statement1Sql = $"""
            WITH win AS (
                SELECT {plan.OwningPkOnTList}
                FROM {plan.QualifiedOwningTable} t
                {plan.AncestorJoinClause}
                WHERE {plan.AnchorExpr} IS NOT NULL
                  AND {plan.AnchorExpr} <= @cutoff
                  {tenantPredicate}
                  {excludedPredicateClause}
                  {keysetPredicate}
                ORDER BY {plan.OrderAscOnT}
                LIMIT @batchSize
            ),
            locked AS (
                SELECT t.tableoid::text AS row_tableoid,
                       t.ctid::text AS row_ctid,
                       {keyTextExprOnT} AS __cohort_record_key
                FROM win w
                JOIN {plan.QualifiedOwningTable} t ON {plan.PkJoinWithWin}
                {plan.AncestorJoinClause}
                WHERE {plan.AnchorExpr} IS NOT NULL
                  AND {plan.AnchorExpr} <= @cutoff
                  {tenantPredicate}
                  {excludedPredicateClause}
                FOR UPDATE OF {plan.LockTargetsList} SKIP LOCKED
            ),
            locked_agg AS (
                SELECT
                    COALESCE(array_agg(row_tableoid), ARRAY[]::text[]) AS locked_tableoids,
                    COALESCE(array_agg(row_ctid), ARRAY[]::text[]) AS locked_ctids,
                    COALESCE(array_agg(__cohort_record_key), ARRAY[]::text[]) AS locked_keys
                FROM locked
            ),
            last_row AS (
                SELECT {plan.PkColsList}
                FROM win
                ORDER BY {plan.OrderDesc}
                LIMIT 1
            )
            SELECT
                (SELECT COUNT(*) FROM win)::bigint,
                la.locked_tableoids,
                la.locked_ctids,
                la.locked_keys,
                {plan.LastRowColsList}
            FROM last_row lr
            CROSS JOIN locked_agg la;
            """;

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var classifySql = $"""
            WITH locked AS (
                SELECT u.row_tableoid::oid AS row_tableoid,
                       u.row_ctid::tid AS row_ctid,
                       u.__cohort_record_key
                FROM unnest(@lockedTableOids, @lockedCtids, @lockedKeys)
                    AS u(row_tableoid, row_ctid, __cohort_record_key)
            ),
            classified AS (
                SELECT locked.row_tableoid,
                       locked.row_ctid,
                       locked.__cohort_record_key,
                       {activeHoldExists} AS __cohort_is_held
                FROM locked
            )
            SELECT
                c.__cohort_is_held,
                c.__cohort_record_key,
                {plan.OwningPkOnTList}
            FROM classified c
            LEFT JOIN {plan.QualifiedOwningTable} t
              ON NOT c.__cohort_is_held
             AND t.tableoid = c.row_tableoid
             AND t.ctid = c.row_ctid;
            """;

        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        var statement1Succeeded = false;
        long windowCount = 0;
        string[] lockedTableOids = [];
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
                        plan.AnchorColumn,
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

                if (tenantId is { } tid && plan.TenantColumn is not null)
                {
                    lockCmd.Parameters.Add(
                        PostgresParameterBinder.CreateTenantParameter(plan.TenantColumn, tid)
                    );
                }

                AddLastPkParameters(lockCmd, pkColumns, lastPkValues);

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
                lockedTableOids = reader.GetFieldValue<string[]>(1);
                lockedCtids = reader.GetFieldValue<string[]>(2);
                lockedKeys = reader.GetFieldValue<string[]>(3);
                nextPk = new object[pkCount];
                for (var i = 0; i < pkCount; i++)
                {
                    nextPk[i] = reader.GetValue(4 + i);
                }
            }

            statement1Succeeded = true;

            long affected = 0;
            long held = 0;
            var skipped = windowCount - lockedCtids.Length;

            if (lockedCtids.Length > 0)
            {
                var unheldRows = new List<TptUnheldRow>(lockedCtids.Length);

                // Statement 2a runs in its own statement after Statement 1's FOR UPDATE locks are
                // held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold committed
                // before the row locks were acquired.
                await using (
                    var classifyCmd = new NpgsqlCommand(
                        classifySql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter(
                            "lockedTableOids",
                            NpgsqlDbType.Array | NpgsqlDbType.Text
                        )
                        {
                            Value = lockedTableOids,
                        }
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("lockedCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = lockedCtids,
                        }
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("lockedKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = lockedKeys,
                        }
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
                    );

                    await using var reader = await classifyCmd
                        .ExecuteReaderAsync(cancellationToken)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        if (reader.GetBoolean(0))
                        {
                            held++;
                            continue;
                        }

                        if (reader.IsDBNull(2))
                        {
                            continue;
                        }

                        var recordKey = reader.GetString(1);
                        var rowPkValues = new object[pkCount];
                        for (var i = 0; i < pkCount; i++)
                        {
                            rowPkValues[i] = reader.GetValue(2 + i);
                        }

                        unheldRows.Add(new TptUnheldRow(recordKey, rowPkValues));
                    }
                }

                if (unheldRows.Count > 0)
                {
                    // Delete sequentially in strict leaf-to-root order so CASCADE, NO ACTION, and
                    // RESTRICT TPT foreign keys all succeed atomically in this unit of work.
                    foreach (var descendant in hierarchy.OwnedDescendantTables)
                    {
                        await DeleteByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                descendant,
                                unheldRows,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }

                    var owningTarget = new PhysicalTableTarget(
                        entity.Schema!,
                        entity.TableName!,
                        entity.PrimaryKeyColumns,
                        AnchorColumn: null,
                        TenantColumn: null
                    );
                    affected = await DeleteByPrimaryKeyValuesAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            owningTarget,
                            unheldRows,
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                    foreach (var ancestor in hierarchy.AncestorTables)
                    {
                        await DeleteByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                ancestor,
                                unheldRows,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }

                    var deletedKeys = new string[unheldRows.Count];
                    for (var i = 0; i < unheldRows.Count; i++)
                    {
                        deletedKeys[i] = unheldRows[i].RecordKey;
                    }

                    await using var logCmd = new NpgsqlCommand(
                        $"""
                        INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                        SELECT @runId, @entityId, k
                        FROM unnest(@deletedKeys) AS k
                        ON CONFLICT (run_id, entity_id, record_key) DO NOTHING;
                        """,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    );
                    logCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    logCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    logCmd.Parameters.Add(
                        new NpgsqlParameter("deletedKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = deletedKeys,
                        }
                    );
                    await logCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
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

    private static async Task<long> DeleteByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<TptUnheldRow> rows,
        CancellationToken cancellationToken
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);

        var valueColAliases = new string[pkCount];
        var joinParts = new string[pkCount];
        for (var c = 0; c < pkCount; c++)
        {
            var alias = $"k{c.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases[c] = alias;
            joinParts[c] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = v.{alias}";
        }

        var valuesAliasList = string.Join(", ", valueColAliases);
        var whereClause = string.Join(" AND ", joinParts);
        var maxRowsPerChunk = Math.Max(1, MaxParametersPerDeleteStatement / pkCount);

        long deleted = 0;
        for (var offset = 0; offset < rows.Count; offset += maxRowsPerChunk)
        {
            var chunkSize = Math.Min(maxRowsPerChunk, rows.Count - offset);
            var rowTuples = new string[chunkSize];

            await using var cmd = new NpgsqlCommand
            {
                Connection = connection,
                Transaction = transaction,
            };

            for (var r = 0; r < chunkSize; r++)
            {
                var row = rows[offset + r];
                var paramNames = new string[pkCount];
                for (var c = 0; c < pkCount; c++)
                {
                    var paramName =
                        $"p{r.ToString(CultureInfo.InvariantCulture)}_{c.ToString(CultureInfo.InvariantCulture)}";
                    paramNames[c] = $"@{paramName}";
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateProviderParameter(
                            pkColumns[c],
                            paramName,
                            row.PkValues[c]
                        )
                    );
                }

                rowTuples[r] = $"({string.Join(", ", paramNames)})";
            }

            cmd.CommandText = $"""
                DELETE FROM {qualifiedTable} t
                USING (VALUES {string.Join(", ", rowTuples)}) AS v({valuesAliasList})
                WHERE {whereClause};
                """;

            deleted += await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return deleted;
    }

    private static TptSqlPlan BuildTptSqlPlan(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        bool isTenanted
    )
    {
        var qualifiedOwningTable = QualifyTable(entity.Schema!, entity.TableName!);
        var pkColumns = entity.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;

        var quotedPkCols = new string[pkCount];
        var quotedPkOnT = new string[pkCount];
        var pkJoinWithWinParts = new string[pkCount];
        var orderAscOnTParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            quotedPkCols[i] = q;
            quotedPkOnT[i] = $"t.{q}";
            pkJoinWithWinParts[i] = $"t.{q} = w.{q}";
            orderAscOnTParts[i] = $"t.{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
        }

        var ancestorJoins = new List<string>(hierarchy.AncestorTables.Count);
        var lockTargets = new List<string>(1 + hierarchy.AncestorTables.Count) { "t" };

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            var alias = $"a{i.ToString(CultureInfo.InvariantCulture)}";
            lockTargets.Add(alias);

            var joinConditions = new string[pkCount];
            for (var k = 0; k < pkCount; k++)
            {
                var ancestorPk = CohortHoldGuardSql.QuoteIdentifier(
                    ancestor.PrimaryKeyColumns[k].ColumnName
                );
                joinConditions[k] = $"{alias}.{ancestorPk} = {quotedPkOnT[k]}";
            }

            ancestorJoins.Add(
                $"JOIN {QualifyTable(ancestor.Schema, ancestor.TableName)} {alias} ON {string.Join(" AND ", joinConditions)}"
            );
        }

        string anchorAlias;
        ColumnMetadata anchorColumn;
        if (hierarchy.AnchorTableIndex >= 0)
        {
            anchorAlias = $"a{hierarchy.AnchorTableIndex.ToString(CultureInfo.InvariantCulture)}";
            anchorColumn = hierarchy.AncestorTables[hierarchy.AnchorTableIndex].AnchorColumn
                ?? entity.AnchorColumn;
        }
        else
        {
            anchorAlias = "t";
            anchorColumn = entity.AnchorColumn;
        }

        var anchorExpr =
            $"{anchorAlias}.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";

        string? tenantExpr = null;
        ColumnMetadata? tenantColumn = null;
        if (isTenanted)
        {
            string tenantAlias;
            if (hierarchy.TenantTableIndex is { } tenantIdx and >= 0)
            {
                tenantAlias = $"a{tenantIdx.ToString(CultureInfo.InvariantCulture)}";
                tenantColumn = hierarchy.AncestorTables[tenantIdx].TenantColumn
                    ?? entity.TenantColumn;
            }
            else
            {
                tenantAlias = "t";
                tenantColumn = entity.TenantColumn;
            }

            if (tenantColumn is not null)
            {
                tenantExpr =
                    $"{tenantAlias}.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}";
            }
        }

        var excludedPredicates = new List<string>(hierarchy.ExcludedSubtypeTables.Count);
        for (var j = 0; j < hierarchy.ExcludedSubtypeTables.Count; j++)
        {
            var excluded = hierarchy.ExcludedSubtypeTables[j];
            var exAlias = $"ex{j.ToString(CultureInfo.InvariantCulture)}";
            var exConditions = new string[pkCount];
            for (var k = 0; k < pkCount; k++)
            {
                var excludedPk = CohortHoldGuardSql.QuoteIdentifier(
                    excluded.PrimaryKeyColumns[k].ColumnName
                );
                exConditions[k] = $"{exAlias}.{excludedPk} = {quotedPkOnT[k]}";
            }

            excludedPredicates.Add(
                $"NOT EXISTS (SELECT 1 FROM {QualifyTable(excluded.Schema, excluded.TableName)} {exAlias} WHERE {string.Join(" AND ", exConditions)})"
            );
        }

        return new TptSqlPlan(
            QualifiedOwningTable: qualifiedOwningTable,
            QuotedPkOnT: quotedPkOnT,
            PkColsList: string.Join(", ", quotedPkCols),
            OwningPkOnTList: string.Join(", ", quotedPkOnT),
            PkJoinWithWin: string.Join(" AND ", pkJoinWithWinParts),
            OrderAscOnT: string.Join(", ", orderAscOnTParts),
            OrderDesc: string.Join(", ", orderDescParts),
            LastRowColsList: string.Join(", ", lastRowSelectCols),
            AncestorJoinClause: string.Join("\n", ancestorJoins),
            LockTargetsList: string.Join(", ", lockTargets),
            AnchorExpr: anchorExpr,
            AnchorColumn: anchorColumn,
            TenantExpr: tenantExpr,
            TenantColumn: tenantColumn,
            ExcludedPredicates: excludedPredicates
        );
    }

    private static string BuildTphDiscriminatorPredicate(
        TphFilterMetadata filter,
        string? aliasPrefix
    )
    {
        var quotedDisc = CohortHoldGuardSql.QuoteIdentifier(filter.DiscriminatorColumn.ColumnName);
        var qualifiedDisc = aliasPrefix is null ? quotedDisc : $"{aliasPrefix}.{quotedDisc}";
        var paramNames = new string[filter.IncludedDiscriminatorValues.Count];
        for (var i = 0; i < filter.IncludedDiscriminatorValues.Count; i++)
        {
            paramNames[i] = $"@disc{i.ToString(CultureInfo.InvariantCulture)}";
        }

        return $"{qualifiedDisc} IN ({string.Join(", ", paramNames)})";
    }

    private static void AddTphDiscriminatorParameters(
        NpgsqlCommand cmd,
        TphFilterMetadata? tphFilter
    )
    {
        if (tphFilter is not { MatchesAllRows: false } filter)
        {
            return;
        }

        for (var i = 0; i < filter.IncludedDiscriminatorValues.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    filter.DiscriminatorColumn,
                    $"disc{i.ToString(CultureInfo.InvariantCulture)}",
                    filter.IncludedDiscriminatorValues[i]
                )
            );
        }
    }

    private static string BuildKeysetPredicate(string[] pkExpressions, object[]? lastPkValues)
    {
        if (lastPkValues is null)
        {
            return string.Empty;
        }

        if (pkExpressions.Length == 1)
        {
            return $"AND {pkExpressions[0]} > @lastPk0";
        }

        var paramNames = new string[pkExpressions.Length];
        for (var i = 0; i < pkExpressions.Length; i++)
        {
            paramNames[i] = $"@lastPk{i.ToString(CultureInfo.InvariantCulture)}";
        }

        return $"AND ({string.Join(", ", pkExpressions)}) > ({string.Join(", ", paramNames)})";
    }

    private static void AddLastPkParameters(
        NpgsqlCommand cmd,
        IReadOnlyList<ColumnMetadata> pkColumns,
        object[]? lastPkValues
    )
    {
        if (lastPkValues is null)
        {
            return;
        }

        for (var i = 0; i < pkColumns.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateProviderParameter(
                    pkColumns[i],
                    $"lastPk{i.ToString(CultureInfo.InvariantCulture)}",
                    lastPkValues[i]
                )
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

    private static EntitySweepCount ZeroCount(
        RetainedEntityMetadata entity,
        Guid? scopedTenantId
    ) =>
        new(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: scopedTenantId,
            Strategy: RetentionStrategy.Purge,
            Affected: 0,
            HeldCount: 0,
            SkippedCount: 0,
            NullAnchorCount: 0,
            RetainedCount: 0,
            DeferredCount: 0,
            BlockedCount: 0
        );

    private static EntitySweepCount ToEntitySweepCount(
        RetainedEntityMetadata entity,
        Guid? scopedTenantId,
        TableSweepTotals totals
    ) =>
        new(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: scopedTenantId,
            Strategy: RetentionStrategy.Purge,
            Affected: totals.Affected,
            HeldCount: totals.Held,
            SkippedCount: totals.Skipped,
            NullAnchorCount: totals.NullAnchor,
            RetainedCount: totals.Retained,
            DeferredCount: totals.Deferred,
            BlockedCount: 0
        );

    private static string QualifyTable(string schema, string table) =>
        $"{CohortHoldGuardSql.QuoteIdentifier(schema)}.{CohortHoldGuardSql.QuoteIdentifier(table)}";

    private sealed record NonDueCountsOutcome(
        bool Deferred,
        long NullAnchorCount,
        long RetainedCount
    );

    private sealed record TableSweepTotals(
        long Affected,
        long Held,
        long Skipped,
        long NullAnchor,
        long Retained,
        long Deferred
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

    private sealed record TptUnheldRow(string RecordKey, object[] PkValues);

    private sealed record TptSqlPlan(
        string QualifiedOwningTable,
        string[] QuotedPkOnT,
        string PkColsList,
        string OwningPkOnTList,
        string PkJoinWithWin,
        string OrderAscOnT,
        string OrderDesc,
        string LastRowColsList,
        string AncestorJoinClause,
        string LockTargetsList,
        string AnchorExpr,
        ColumnMetadata AnchorColumn,
        string? TenantExpr,
        ColumnMetadata? TenantColumn,
        IReadOnlyList<string> ExcludedPredicates
    );
}
