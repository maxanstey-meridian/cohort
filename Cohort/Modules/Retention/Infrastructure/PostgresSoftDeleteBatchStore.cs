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
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresSoftDeleteBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    RetentionStepBatchExecutor stepExecutor
) : ISoftDeleteBatchStore
{
    private const int MaxParametersPerUpdateStatement = 30000;

    public async Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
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
                        asOf,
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
                        asOf,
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
                        asOf,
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

    private async Task<EntitySweepCount> ExecuteTpcEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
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
                    asOf,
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
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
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
        var markerColumn = ResolveTargetColumn(target, item.Entity, item.MarkerPropertyName);
        var resolvedAssignments = ResolveTargetAssignments(target, item.Entity, item.Assignments);

        var nonDue = await CountSingleTableNonDueRowsAsync(
                dbContext,
                lease,
                target,
                anchorColumn,
                tenantColumn,
                markerColumn,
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
                    asOf,
                    item,
                    target,
                    anchorColumn,
                    tenantColumn,
                    markerColumn,
                    resolvedAssignments,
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
        ColumnMetadata markerColumn,
        TphFilterMetadata? tphFilter,
        SoftDeleteEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName);
        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(markerColumn);

        var predicates = new List<string>(3) { notSoftDeleted.Sql };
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

        var whereClause = $"WHERE {string.Join(" AND ", predicates)}";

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
                if (notSoftDeleted.Parameter is not null)
                {
                    cmd.Parameters.Add(notSoftDeleted.Parameter);
                }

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
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
        PhysicalTableTarget target,
        ColumnMetadata anchorColumn,
        ColumnMetadata? tenantColumn,
        ColumnMetadata markerColumn,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> resolvedAssignments,
        TphFilterMetadata? tphFilter,
        Guid? tenantId,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);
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
        var returningPkCols = new string[pkCount];
        var outerPkCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            var pkAlias = $"__cohort_pk_{i.ToString(CultureInfo.InvariantCulture)}";
            quotedPkCols[i] = q;
            quotedPkOnT[i] = $"t.{q}";
            pkJoinParts[i] = $"t.{q} = w.{q}";
            orderAscParts[i] = $"{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
            returningPkCols[i] = $"t.{q} AS {pkAlias}";
            outerPkCols[i] = $"u.{pkAlias}";
        }

        var pkColsList = string.Join(", ", quotedPkCols);
        var pkJoinPredicate = string.Join(" AND ", pkJoinParts);
        var orderAsc = string.Join(", ", orderAscParts);
        var orderDesc = string.Join(", ", orderDescParts);
        var lastRowColsList = string.Join(", ", lastRowSelectCols);
        var keyTextExprOnT = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkOnT);

        var notSoftDeletedOnWin = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(markerColumn);
        var notSoftDeletedOnT = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            markerColumn,
            tableAlias: "t"
        );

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
                  AND {notSoftDeletedOnWin.Sql}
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
                  AND {notSoftDeletedOnT.Sql}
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

        var setClause = ColumnAssignmentSql.BuildSetClause(
            resolvedAssignments,
            parameterPrefix: "sd"
        );

        var statement2Sql = hasSteps
            ? $"""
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
                updated AS (
                    UPDATE {qualifiedTable} t
                    SET {setClause.SetSql}
                    FROM classified c
                    WHERE t.tableoid = c.row_tableoid
                      AND t.ctid = c.row_ctid
                      AND NOT c.__cohort_is_held
                    RETURNING c.__cohort_record_key, {string.Join(", ", returningPkCols)}
                ),
                logged AS (
                    INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                    SELECT @runId, @entityId, u.__cohort_record_key
                    FROM updated u
                    ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                    RETURNING 1
                )
                SELECT
                    (SELECT COUNT(*) FROM updated)::bigint,
                    (SELECT COUNT(*) FROM classified WHERE __cohort_is_held)::bigint,
                    (SELECT COUNT(*) FROM logged)::bigint,
                    {string.Join(", ", outerPkCols)}
                FROM (SELECT 1) AS __cohort_one
                LEFT JOIN updated u ON TRUE;
                """
            : $"""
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
                updated AS (
                    UPDATE {qualifiedTable} t
                    SET {setClause.SetSql}
                    FROM classified c
                    WHERE t.tableoid = c.row_tableoid
                      AND t.ctid = c.row_ctid
                      AND NOT c.__cohort_is_held
                    RETURNING c.__cohort_record_key
                ),
                logged AS (
                    INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                    SELECT @runId, @entityId, u.__cohort_record_key
                    FROM updated u
                    ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                    RETURNING 1
                )
                SELECT
                    (SELECT COUNT(*) FROM updated)::bigint,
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

                if (notSoftDeletedOnWin.Parameter is not null)
                {
                    lockCmd.Parameters.Add(notSoftDeletedOnWin.Parameter);
                }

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
            List<object[]>? retiringPkRows = hasSteps
                ? new List<object[]>(lockedCtids.Length)
                : null;

            if (lockedCtids.Length > 0)
            {
                // Statement 2 runs in its own statement after Statement 1's FOR UPDATE locks are
                // held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold committed
                // before locking.
                await using (
                    var updateCmd = new NpgsqlCommand(
                        statement2Sql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter(
                            "lockedTableOids",
                            NpgsqlDbType.Array | NpgsqlDbType.Text
                        )
                        {
                            Value = lockedTableOids,
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("lockedCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = lockedCtids,
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("lockedKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = lockedKeys,
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz)
                        {
                            Value = asOf.ToUniversalTime(),
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    for (var i = 0; i < setClause.Parameters.Count; i++)
                    {
                        updateCmd.Parameters.Add(setClause.Parameters[i]);
                    }

                    await using var reader = await updateCmd
                        .ExecuteReaderAsync(cancellationToken)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        affected = reader.GetInt64(0);
                        held = reader.GetInt64(1);
                        if (hasSteps && affected > 0)
                        {
                            var rowPk = new object[pkCount];
                            for (var i = 0; i < pkCount; i++)
                            {
                                rowPk[i] = reader.GetValue(3 + i);
                            }

                            retiringPkRows!.Add(rowPk);
                        }
                    }
                }

                if (hasSteps && retiringPkRows!.Count > 0)
                {
                    var loadedEntities = await stepExecutor
                        .LoadEntitiesAsync(
                            dbContext,
                            unitOfWork,
                            target.ConcreteClrType ?? entity.EntityType,
                            retiringPkRows,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    var stepContext = new RetirementStepContext(
                        runId,
                        entity.Category,
                        RetentionStrategy.SoftDelete,
                        tenantId,
                        asOf
                    );
                    await stepExecutor
                        .ExecuteStepsAsync(
                            dbContext,
                            unitOfWork,
                            entity.EntityType,
                            loadedEntities,
                            stepContext,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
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
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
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

        var tptPlan = BuildTptSqlPlan(entity, hierarchy, item, scopedTenantId is not null);
        var groupedUpdates = GroupTptAssignmentsByTable(entity, hierarchy, item.Assignments);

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
                    asOf,
                    item,
                    tptPlan,
                    groupedUpdates,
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
        SoftDeleteEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            plan.MarkerColumn,
            tableAlias: plan.MarkerAlias
        );

        var predicates = new List<string>(2 + plan.ExcludedPredicates.Count) { notSoftDeleted.Sql };
        if (tenantId is not null && plan.TenantExpr is not null)
        {
            predicates.Add($"{plan.TenantExpr} = @tenantId");
        }

        predicates.AddRange(plan.ExcludedPredicates);

        var whereClause = $"WHERE {string.Join(" AND ", predicates)}";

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
                if (notSoftDeleted.Parameter is not null)
                {
                    cmd.Parameters.Add(notSoftDeleted.Parameter);
                }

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
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
        TptSqlPlan plan,
        IReadOnlyList<TptTableUpdateGroup> groupedUpdates,
        Guid? tenantId,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);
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
        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            plan.MarkerColumn,
            tableAlias: plan.MarkerAlias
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
                  AND {notSoftDeleted.Sql}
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
                  AND {notSoftDeleted.Sql}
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

                if (notSoftDeleted.Parameter is not null)
                {
                    lockCmd.Parameters.Add(notSoftDeleted.Parameter);
                }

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
                // before locking.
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
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz)
                        {
                            Value = asOf.ToUniversalTime(),
                        }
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
                    for (var g = 0; g < groupedUpdates.Count; g++)
                    {
                        var group = groupedUpdates[g];
                        var updatedCount = await UpdateByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                group.Target,
                                group.Assignments,
                                unheldRows,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        if (g == 0)
                        {
                            affected = updatedCount;
                        }
                    }

                    var updatedKeys = new string[unheldRows.Count];
                    for (var i = 0; i < unheldRows.Count; i++)
                    {
                        updatedKeys[i] = unheldRows[i].RecordKey;
                    }

                    await using (
                        var logCmd = new NpgsqlCommand(
                            $"""
                            INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                            SELECT @runId, @entityId, k
                            FROM unnest(@updatedKeys) AS k
                            ON CONFLICT (run_id, entity_id, record_key) DO NOTHING;
                            """,
                            unitOfWork.Connection,
                            unitOfWork.Transaction
                        )
                    )
                    {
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
                            new NpgsqlParameter(
                                "updatedKeys",
                                NpgsqlDbType.Array | NpgsqlDbType.Text
                            )
                            {
                                Value = updatedKeys,
                            }
                        );
                        await logCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }

                    if (hasSteps)
                    {
                        var retiringPkRows = new object[unheldRows.Count][];
                        for (var i = 0; i < unheldRows.Count; i++)
                        {
                            retiringPkRows[i] = unheldRows[i].PkValues;
                        }

                        var loadedEntities = await stepExecutor
                            .LoadEntitiesAsync(
                                dbContext,
                                unitOfWork,
                                entity.EntityType,
                                retiringPkRows,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        var stepContext = new RetirementStepContext(
                            runId,
                            entity.Category,
                            RetentionStrategy.SoftDelete,
                            tenantId,
                            asOf
                        );
                        await stepExecutor
                            .ExecuteStepsAsync(
                                dbContext,
                                unitOfWork,
                                entity.EntityType,
                                loadedEntities,
                                stepContext,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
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

    private static async Task<long> UpdateByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> assignments,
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
        var maxRowsPerChunk = Math.Max(
            1,
            (MaxParametersPerUpdateStatement - assignments.Count) / pkCount
        );

        long updated = 0;
        for (var offset = 0; offset < rows.Count; offset += maxRowsPerChunk)
        {
            var chunkSize = Math.Min(maxRowsPerChunk, rows.Count - offset);
            var rowTuples = new string[chunkSize];
            var setClause = ColumnAssignmentSql.BuildSetClause(assignments, parameterPrefix: "sd");

            await using var cmd = new NpgsqlCommand
            {
                Connection = connection,
                Transaction = transaction,
            };

            for (var i = 0; i < setClause.Parameters.Count; i++)
            {
                cmd.Parameters.Add(setClause.Parameters[i]);
            }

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
                UPDATE {qualifiedTable} t
                SET {setClause.SetSql}
                FROM (VALUES {string.Join(", ", rowTuples)}) AS v({valuesAliasList})
                WHERE {whereClause};
                """;

            updated += await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return updated;
    }

    private static ColumnMetadata ResolveTargetColumn(
        PhysicalTableTarget target,
        RetainedEntityMetadata entity,
        string propertyName
    )
    {
        if (
            target.MappedProperties is not null
            && target.MappedProperties.TryGetValue(propertyName, out var targetCol)
        )
        {
            return targetCol;
        }

        if (entity.MappedProperties.TryGetValue(propertyName, out var mappedProp))
        {
            return mappedProp.Column;
        }

        throw new InvalidOperationException(
            $"Property '{propertyName}' is not mapped on entity '{entity.EntityType.Name}'."
        );
    }

    private static (ColumnMetadata Column, ColumnAssignment Assignment)[] ResolveTargetAssignments(
        PhysicalTableTarget target,
        RetainedEntityMetadata entity,
        IReadOnlyList<ColumnAssignment> assignments
    )
    {
        var resolved = new (ColumnMetadata Column, ColumnAssignment Assignment)[assignments.Count];
        for (var i = 0; i < assignments.Count; i++)
        {
            var assignment = assignments[i];
            var column = ResolveTargetColumn(target, entity, assignment.PropertyName);
            resolved[i] = (column, assignment);
        }

        return resolved;
    }

    private static TptTableUpdateGroup[] GroupTptAssignmentsByTable(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        IReadOnlyList<ColumnAssignment> assignments
    )
    {
        var owningTarget = new PhysicalTableTarget(
            entity.Schema!,
            entity.TableName!,
            entity.PrimaryKeyColumns,
            AnchorColumn: null,
            TenantColumn: null
        );

        var targetsByKey = new Dictionary<(string Schema, string Table), PhysicalTableTarget>(
            SchemaTableComparer.Instance
        )
        {
            [(owningTarget.Schema, owningTarget.TableName)] = owningTarget,
        };
        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            targetsByKey.TryAdd((ancestor.Schema, ancestor.TableName), ancestor);
        }

        var groupOrder = new List<(string Schema, string Table)>();
        var groupedAssignments = new Dictionary<
            (string Schema, string Table),
            List<(ColumnMetadata Column, ColumnAssignment Assignment)>
        >(SchemaTableComparer.Instance);

        for (var i = 0; i < assignments.Count; i++)
        {
            var assignment = assignments[i];
            if (!entity.MappedProperties.TryGetValue(assignment.PropertyName, out var mappedProp))
            {
                throw new InvalidOperationException(
                    $"Property '{assignment.PropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                );
            }

            var tableKey = (
                mappedProp.TableSchema ?? entity.Schema!,
                mappedProp.TableName ?? entity.TableName!
            );
            if (!targetsByKey.ContainsKey(tableKey))
            {
                throw new InvalidOperationException(
                    $"Property '{assignment.PropertyName}' maps to table '{tableKey.Item1}.{tableKey.Item2}', which is not part of the TPT owning or ancestor tables for '{entity.EntityType.Name}'."
                );
            }

            if (!groupedAssignments.TryGetValue(tableKey, out var list))
            {
                list = [];
                groupedAssignments[tableKey] = list;
                groupOrder.Add(tableKey);
            }

            list.Add((mappedProp.Column, assignment));
        }

        var result = new TptTableUpdateGroup[groupOrder.Count];
        for (var i = 0; i < groupOrder.Count; i++)
        {
            var key = groupOrder[i];
            result[i] = new TptTableUpdateGroup(targetsByKey[key], groupedAssignments[key]);
        }

        return result;
    }

    private static TptSqlPlan BuildTptSqlPlan(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        SoftDeleteEntityWorkItem item,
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

        if (!entity.MappedProperties.TryGetValue(item.MarkerPropertyName, out var markerProp))
        {
            throw new InvalidOperationException(
                $"Soft-delete marker property '{item.MarkerPropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
            );
        }

        var markerSchema = markerProp.TableSchema ?? entity.Schema!;
        var markerTable = markerProp.TableName ?? entity.TableName!;
        var markerAlias = ResolveTptTableAlias(entity, hierarchy, markerSchema, markerTable);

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
            MarkerAlias: markerAlias,
            MarkerColumn: markerProp.Column,
            ExcludedPredicates: excludedPredicates
        );
    }

    private static string ResolveTptTableAlias(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string schema,
        string tableName
    )
    {
        if (
            string.Equals(schema, entity.Schema, StringComparison.Ordinal)
            && string.Equals(tableName, entity.TableName, StringComparison.Ordinal)
        )
        {
            return "t";
        }

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            if (
                string.Equals(schema, ancestor.Schema, StringComparison.Ordinal)
                && string.Equals(tableName, ancestor.TableName, StringComparison.Ordinal)
            )
            {
                return $"a{i.ToString(CultureInfo.InvariantCulture)}";
            }
        }

        throw new InvalidOperationException(
            $"Table '{schema}.{tableName}' is not part of the TPT owning or ancestor tables for '{entity.EntityType.Name}'."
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
            Strategy: RetentionStrategy.SoftDelete,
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
            Strategy: RetentionStrategy.SoftDelete,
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

    private sealed class SchemaTableComparer : IEqualityComparer<(string Schema, string Table)>
    {
        public static readonly SchemaTableComparer Instance = new();

        public bool Equals((string Schema, string Table) x, (string Schema, string Table) y) =>
            string.Equals(x.Schema, y.Schema, StringComparison.Ordinal)
            && string.Equals(x.Table, y.Table, StringComparison.Ordinal);

        public int GetHashCode((string Schema, string Table) obj) =>
            HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(obj.Schema),
                StringComparer.Ordinal.GetHashCode(obj.Table)
            );
    }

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

    private sealed record TptTableUpdateGroup(
        PhysicalTableTarget Target,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> Assignments
    );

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
        string MarkerAlias,
        ColumnMetadata MarkerColumn,
        IReadOnlyList<string> ExcludedPredicates
    );
}
