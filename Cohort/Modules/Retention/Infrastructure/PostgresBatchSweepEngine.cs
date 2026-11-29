using System.Globalization;
using System.Runtime.ExceptionServices;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed record NonDueCountsOutcome(bool Deferred, long NullAnchorCount, long RetainedCount);

internal sealed record TableSweepTotals(
    long Affected,
    long Held,
    long Blocked,
    long Skipped,
    long NullAnchor,
    long Retained,
    long Deferred
);

internal sealed record BatchOutcome(
    long Affected,
    long Held,
    long Blocked,
    long Skipped,
    long Deferred,
    object[]? LastPkValues,
    bool BreakLoop
)
{
    public static readonly BatchOutcome Empty = new(0, 0, 0, 0, 0, null, BreakLoop: true);
}

internal sealed record Statement1Batch(
    long WindowCount,
    string[] LockedTableOids,
    string[] LockedCtids,
    string[] LockedKeys,
    object[] NextPk
);

internal sealed record ClassifiedLockedRow(
    string TableOid,
    string Ctid,
    string RecordKey,
    object[] PkValues,
    object?[] ExtraValues
);

internal sealed record LockedRowClassification(
    long HeldCount,
    long BlockedCount,
    IReadOnlyList<ClassifiedLockedRow> EligibleRows
);

internal sealed record EligibilityPredicate(
    string Sql,
    Func<NpgsqlParameter?>? CreateParameter = null
);

internal sealed record BatchMutationResult(long Affected, long Held, long Blocked = 0);

internal sealed record SweepRowSource(
    RetainedEntityMetadata Entity,
    string QualifiedOwningTable,
    IReadOnlyList<ColumnMetadata> PrimaryKeyColumns,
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
    TphFilterMetadata? TphFilter,
    IReadOnlyList<string> ExcludedPredicates,
    TptHierarchyMetadata? TptHierarchy
)
{
    internal static SweepRowSource ForSingleTable(
        RetainedEntityMetadata entity,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId
    )
    {
        var qualifiedTable = PostgresRowLocatorSql.QualifyTable(target.Schema, target.TableName);
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var quotedPkCols = new string[pkCount];
        var quotedPkOnT = new string[pkCount];
        var pkJoinParts = new string[pkCount];
        var orderAscOnTParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            quotedPkCols[i] = q;
            quotedPkOnT[i] = $"t.{q}";
            pkJoinParts[i] = $"t.{q} = w.{q}";
            orderAscOnTParts[i] = $"t.{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
        }

        var anchorColumn = target.AnchorColumn ?? entity.AnchorColumn;
        var anchorExpr = $"t.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";
        var tenantColumn = scopedTenantId is not null
            ? target.TenantColumn ?? entity.TenantColumn
            : null;
        var tenantExpr = tenantColumn is not null
            ? $"t.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}"
            : null;

        return new SweepRowSource(
            Entity: entity,
            QualifiedOwningTable: qualifiedTable,
            PrimaryKeyColumns: pkColumns,
            QuotedPkOnT: quotedPkOnT,
            PkColsList: string.Join(", ", quotedPkCols),
            OwningPkOnTList: string.Join(", ", quotedPkOnT),
            PkJoinWithWin: string.Join(" AND ", pkJoinParts),
            OrderAscOnT: string.Join(", ", orderAscOnTParts),
            OrderDesc: string.Join(", ", orderDescParts),
            LastRowColsList: string.Join(", ", lastRowSelectCols),
            AncestorJoinClause: string.Empty,
            LockTargetsList: "t",
            AnchorExpr: anchorExpr,
            AnchorColumn: anchorColumn,
            TenantExpr: tenantExpr,
            TenantColumn: tenantColumn,
            TphFilter: tphFilter,
            ExcludedPredicates: [],
            TptHierarchy: null
        );
    }

    internal static SweepRowSource ForTpt(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        TptSqlPlan plan
    ) =>
        new(
            Entity: entity,
            QualifiedOwningTable: plan.QualifiedOwningTable,
            PrimaryKeyColumns: entity.PrimaryKeyColumns,
            QuotedPkOnT: plan.QuotedPkOnT,
            PkColsList: plan.PkColsList,
            OwningPkOnTList: plan.OwningPkOnTList,
            PkJoinWithWin: plan.PkJoinWithWin,
            OrderAscOnT: plan.OrderAscOnT,
            OrderDesc: plan.OrderDesc,
            LastRowColsList: plan.LastRowColsList,
            AncestorJoinClause: plan.AncestorJoinClause,
            LockTargetsList: plan.LockTargetsList,
            AnchorExpr: plan.AnchorExpr,
            AnchorColumn: plan.AnchorColumn,
            TenantExpr: plan.TenantExpr,
            TenantColumn: plan.TenantColumn,
            TphFilter: null,
            ExcludedPredicates: plan.ExcludedPredicates,
            TptHierarchy: hierarchy
        );
}

/// <summary>
/// Shared keyset-paginated batch engine used by Purge, SoftDelete, Anonymise, and Erasure.
/// Deliberately splits locking (<c>FOR UPDATE SKIP LOCKED</c>) from classification/mutation into
/// separate statements so <c>READ COMMITTED</c> takes a fresh snapshot and sees concurrent holds
/// committed before locking; keeps <c>(tableoid, ctid)</c> row identity for plain and partitioned
/// tables (<c>RET-002</c>) separate from TPT primary-key <c>VALUES</c> updates, and retries TPT
/// batches via savepoint narrowing if a host <c>BEFORE</c> trigger vetoes a row mid-hierarchy.
/// </summary>
internal static class PostgresBatchSweepEngine
{
    internal const int MaxParametersPerValuesMutationStatement = 30000;

    internal static Task<EntitySweepCount> ExecuteEntityAsync(
        ICohortDbContextAccessor dbContextAccessor,
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid? tenantId,
        Func<
            DbContext,
            CohortConnectionLease,
            PhysicalTableTarget,
            TphFilterMetadata?,
            Guid?,
            CancellationToken,
            Task<TableSweepTotals>
        > executeSingleTableAsync,
        Func<
            DbContext,
            CohortConnectionLease,
            Guid?,
            CancellationToken,
            Task<EntitySweepCount>
        > executeTptAsync,
        CancellationToken cancellationToken
    ) =>
        ExecuteEntityAsync(
            dbContextAccessor,
            entity,
            tenantId,
            zeroTotals: new TableSweepTotals(0, 0, 0, 0, 0, 0, 0),
            addTotals: static (acc, next) =>
                new TableSweepTotals(
                    acc.Affected + next.Affected,
                    acc.Held + next.Held,
                    acc.Blocked + next.Blocked,
                    acc.Skipped + next.Skipped,
                    acc.NullAnchor + next.NullAnchor,
                    acc.Retained + next.Retained,
                    acc.Deferred + next.Deferred
                ),
            buildResult: (scopedTenantId, totals) =>
                ToEntitySweepCount(entity, strategy, scopedTenantId, totals),
            executeSingleTableAsync,
            executeTptAsync,
            cancellationToken
        );

    internal static async Task<TResult> ExecuteEntityAsync<TTableTotals, TResult>(
        ICohortDbContextAccessor dbContextAccessor,
        RetainedEntityMetadata entity,
        Guid? tenantId,
        TTableTotals zeroTotals,
        Func<TTableTotals, TTableTotals, TTableTotals> addTotals,
        Func<Guid?, TTableTotals, TResult> buildResult,
        Func<
            DbContext,
            CohortConnectionLease,
            PhysicalTableTarget,
            TphFilterMetadata?,
            Guid?,
            CancellationToken,
            Task<TTableTotals>
        > executeSingleTableAsync,
        Func<
            DbContext,
            CohortConnectionLease,
            Guid?,
            CancellationToken,
            Task<TResult>
        > executeTptAsync,
        CancellationToken cancellationToken
    )
    {
        var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(entity, tenantId);

        if (entity.PhysicalTables.Count == 0)
        {
            return buildResult(scopedTenantId, zeroTotals);
        }

        if (
            entity.MappingKind == EntityMappingKind.Tph
            && entity.TphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return buildResult(scopedTenantId, zeroTotals);
        }

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        switch (entity.MappingKind)
        {
            case EntityMappingKind.Tpt:
                return await executeTptAsync(dbContext, lease, scopedTenantId, cancellationToken)
                    .ConfigureAwait(false);

            case EntityMappingKind.Tpc:
                return await ExecuteTpcEntityAsync(
                        dbContext,
                        lease,
                        entity,
                        scopedTenantId,
                        zeroTotals,
                        addTotals,
                        buildResult,
                        executeSingleTableAsync,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            default:
                var target = entity.PhysicalTables[0];
                var tphFilter =
                    entity.MappingKind == EntityMappingKind.Tph ? entity.TphFilter : null;
                var totals = await executeSingleTableAsync(
                        dbContext,
                        lease,
                        target,
                        tphFilter,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return buildResult(scopedTenantId, totals);
        }
    }

    internal static bool TryFilterErasureFilterForTarget(
        RetainedEntityMetadata entity,
        PhysicalTableTarget target,
        ErasureFilter? erasureFilter,
        string paramName,
        out ErasureFilter? effectiveErasureFilter
    )
    {
        effectiveErasureFilter = erasureFilter;
        if (effectiveErasureFilter is null)
        {
            return true;
        }

        if (effectiveErasureFilter.SubjectColumns.Count == 0)
        {
            throw new ArgumentException("ErasureFilter.SubjectColumns cannot be empty.", paramName);
        }

        if (entity.MappingKind != EntityMappingKind.Tpc)
        {
            return true;
        }

        var matchingColumns = new List<ErasureSubjectColumnMetadata>(
            effectiveErasureFilter.SubjectColumns.Count
        );
        for (var i = 0; i < effectiveErasureFilter.SubjectColumns.Count; i++)
        {
            var col = effectiveErasureFilter.SubjectColumns[i];
            if (
                (
                    col.TableSchema ?? entity.Schema ?? string.Empty,
                    col.TableName ?? entity.TableName ?? string.Empty
                ) == (target.Schema, target.TableName)
            )
            {
                matchingColumns.Add(col);
            }
        }

        if (matchingColumns.Count == 0)
        {
            effectiveErasureFilter = null;
            return false;
        }

        effectiveErasureFilter = effectiveErasureFilter with { SubjectColumns = matchingColumns };
        return true;
    }

    internal static Task<TableSweepTotals> ExecuteSingleTableAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        CohortOptions options,
        string cohortSchema,
        RetainedEntityMetadata entity,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        EligibilityPredicate? eligibility,
        Func<
            PostgresUnitOfWork,
            Statement1Batch,
            CancellationToken,
            Task<BatchMutationResult>
        > executeStatement2Async,
        CancellationToken cancellationToken,
        int? batchSizeOverride = null,
        ErasureFilter? erasureFilter = null,
        TimeZoneInfo? timeZone = null
    )
    {
        if (
            !TryFilterErasureFilterForTarget(
                entity,
                target,
                erasureFilter,
                nameof(erasureFilter),
                out var effectiveErasureFilter
            )
        )
        {
            return Task.FromResult(new TableSweepTotals(0, 0, 0, 0, 0, 0, 0));
        }

        var rowSource = SweepRowSource.ForSingleTable(entity, target, tphFilter, scopedTenantId);
        var batchSize = batchSizeOverride ?? options.BatchSize;

        return ExecuteTableSweepLoopAsync(
            dbContext,
            lease,
            options,
            batchSize,
            createNonDueCommand: unitOfWork =>
                CreateNonDueCommand(
                    unitOfWork,
                    rowSource,
                    effectiveCutoffUtc,
                    effectiveCutoffDate,
                    scopedTenantId,
                    eligibility,
                    effectiveErasureFilter,
                    timeZone
                ),
            executeStatement1Async: (unitOfWork, lastPkValues, ct) =>
                ExecuteStatement1Async(
                    unitOfWork,
                    cohortSchema,
                    rowSource,
                    scopedTenantId,
                    effectiveCutoffUtc,
                    effectiveCutoffDate,
                    batchSize,
                    eligibility,
                    lastPkValues,
                    ct,
                    effectiveErasureFilter,
                    timeZone
                ),
            executeStatement2Async,
            cancellationToken,
            skipNonDue: effectiveErasureFilter is { HasLegalMinCutoff: false }
        );
    }

    internal static async Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        CohortOptions options,
        string cohortSchema,
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        RetentionStrategy strategy,
        TptSqlPlan plan,
        Guid? scopedTenantId,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        EligibilityPredicate? eligibility,
        Func<
            PostgresUnitOfWork,
            Statement1Batch,
            CancellationToken,
            Task<BatchMutationResult>
        > executeStatement2Async,
        CancellationToken cancellationToken,
        int? batchSizeOverride = null,
        ErasureFilter? erasureFilter = null,
        TimeZoneInfo? timeZone = null
    )
    {
        if (erasureFilter is { SubjectColumns.Count: 0 })
        {
            throw new ArgumentException(
                "ErasureFilter.SubjectColumns cannot be empty.",
                nameof(erasureFilter)
            );
        }

        var rowSource = SweepRowSource.ForTpt(entity, hierarchy, plan);
        var batchSize = batchSizeOverride ?? options.BatchSize;

        var totals = await ExecuteTableSweepLoopAsync(
                dbContext,
                lease,
                options,
                batchSize,
                createNonDueCommand: unitOfWork =>
                    CreateNonDueCommand(
                        unitOfWork,
                        rowSource,
                        effectiveCutoffUtc,
                        effectiveCutoffDate,
                        scopedTenantId,
                        eligibility,
                        erasureFilter,
                        timeZone
                    ),
                executeStatement1Async: (unitOfWork, lastPkValues, ct) =>
                    ExecuteStatement1Async(
                        unitOfWork,
                        cohortSchema,
                        rowSource,
                        scopedTenantId,
                        effectiveCutoffUtc,
                        effectiveCutoffDate,
                        batchSize,
                        eligibility,
                        lastPkValues,
                        ct,
                        erasureFilter,
                        timeZone
                    ),
                executeStatement2Async,
                cancellationToken,
                skipNonDue: erasureFilter is { HasLegalMinCutoff: false }
            )
            .ConfigureAwait(false);

        return ToEntitySweepCount(entity, strategy, scopedTenantId, totals);
    }

    internal static async Task<LockedRowClassification> ClassifyLockedRowsAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        Guid entityId,
        DateTimeOffset asOfUtc,
        Statement1Batch batch,
        IHoldSqlContract holdSqlContract,
        string qualifiedTable,
        IReadOnlyList<ColumnMetadata>? pkColumns,
        string? blockingPredicateSql = null,
        IReadOnlyList<NpgsqlParameter>? blockingParameters = null,
        string? extraLeftJoinsClause = null,
        IReadOnlyList<string>? extraSelectExpressions = null,
        CancellationToken cancellationToken = default
    )
    {
        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var hasBlockingCheck =
            !string.IsNullOrEmpty(blockingPredicateSql)
            && !string.Equals(blockingPredicateSql, "FALSE", StringComparison.Ordinal);
        var blockedExpr = hasBlockingCheck
            ? $"CASE WHEN c.__cohort_is_held THEN FALSE ELSE ({blockingPredicateSql}) END"
            : "FALSE";

        var pkCount = pkColumns?.Count ?? 0;
        var pkSelectSql = string.Empty;
        if (pkCount > 0)
        {
            var pkColsOnT = new string[pkCount];
            for (var i = 0; i < pkCount; i++)
            {
                pkColsOnT[i] = $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns![i].ColumnName)}";
            }

            pkSelectSql = ", " + string.Join(", ", pkColsOnT);
        }

        var extraCount = extraSelectExpressions?.Count ?? 0;
        var extraSelectSql =
            extraCount > 0 ? ", " + string.Join(", ", extraSelectExpressions!) : string.Empty;

        var needsTableJoin =
            hasBlockingCheck
            || pkCount > 0
            || extraCount > 0
            || !string.IsNullOrEmpty(extraLeftJoinsClause);
        var targetJoinClause = needsTableJoin
            ? $"""
                LEFT JOIN {qualifiedTable} t
                  ON NOT c.__cohort_is_held
                 AND t.tableoid = c.row_tableoid
                 AND t.ctid = c.row_ctid
                """
            : string.Empty;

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
                {blockedExpr} AS __cohort_is_blocked,
                c.row_tableoid::text,
                c.row_ctid::text,
                c.__cohort_record_key{pkSelectSql}{extraSelectSql}
            FROM classified c
            {targetJoinClause}
            {extraLeftJoinsClause ?? string.Empty};
            """;

        long held = 0;
        long blocked = 0;
        var eligibleRows = new List<ClassifiedLockedRow>(batch.LockedCtids.Length);

        await using var classifyCmd = new NpgsqlCommand(
            classifySql,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        AddLockedRowArrayParameters(
            classifyCmd,
            batch.LockedTableOids,
            batch.LockedCtids,
            batch.LockedKeys
        );
        classifyCmd.Parameters.Add(
            new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entityId }
        );
        classifyCmd.Parameters.Add(
            new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
        );
        if (hasBlockingCheck && blockingParameters is { Count: > 0 })
        {
            AddClonedParameters(classifyCmd, blockingParameters);
        }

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

            if (reader.GetBoolean(1))
            {
                blocked++;
                continue;
            }

            if (pkCount > 0 && reader.IsDBNull(5))
            {
                continue;
            }

            var tableOid = reader.GetString(2);
            var ctid = reader.GetString(3);
            var recordKey = reader.GetString(4);

            var pkValues = pkCount > 0 ? new object[pkCount] : Array.Empty<object>();
            for (var i = 0; i < pkCount; i++)
            {
                pkValues[i] = reader.GetValue(5 + i);
            }

            var extraValues = extraCount > 0 ? new object?[extraCount] : Array.Empty<object?>();
            for (var i = 0; i < extraCount; i++)
            {
                var ordinal = 5 + pkCount + i;
                extraValues[i] = reader.IsDBNull(ordinal) ? null : reader.GetValue(ordinal);
            }

            eligibleRows.Add(
                new ClassifiedLockedRow(tableOid, ctid, recordKey, pkValues, extraValues)
            );
        }

        return new LockedRowClassification(held, blocked, eligibleRows);
    }

    internal static async Task<IReadOnlyList<TRow>> ExecuteMultiTableTptWithSavepointAsync<TRow>(
        PostgresUnitOfWork unitOfWork,
        int tableCount,
        IReadOnlyList<TRow> initialRows,
        Func<TRow, string> getRecordKey,
        Func<int, IReadOnlyList<TRow>, CancellationToken, Task<HashSet<string>>> executeTableAsync,
        CancellationToken cancellationToken
    )
    {
        if (initialRows.Count == 0 || tableCount == 0)
        {
            return [];
        }

        if (tableCount == 1)
        {
            var singleConfirmed = await executeTableAsync(0, initialRows, cancellationToken)
                .ConfigureAwait(false);
            return FilterRowsByKeys(initialRows, getRecordKey, singleConfirmed);
        }

        var savepointName =
            $"cohort_tpt_{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)}";

        await PostgresUnitOfWork
            .ExecuteNonQueryAsync(
                unitOfWork.Connection,
                unitOfWork.Transaction,
                $"SAVEPOINT {savepointName};",
                cancellationToken
            )
            .ConfigureAwait(false);

        var currentRows = initialRows;
        while (currentRows.Count > 0)
        {
            var needsRollbackAndRetry = false;

            for (var tableIndex = 0; tableIndex < tableCount; tableIndex++)
            {
                var confirmedKeys = await executeTableAsync(
                        tableIndex,
                        currentRows,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

                if (confirmedKeys.Count >= currentRows.Count)
                {
                    continue;
                }

                var narrowed = FilterRowsByKeys(currentRows, getRecordKey, confirmedKeys);
                if (tableIndex == 0)
                {
                    // No prior TPT table has mutated yet; narrow directly without rolling back.
                    currentRows = narrowed;
                    if (currentRows.Count == 0)
                    {
                        break;
                    }

                    continue;
                }

                // A subsequent TPT table suppressed a subset of rows (e.g. BEFORE UPDATE /
                // BEFORE DELETE trigger returned NULL). Roll back earlier tables to the savepoint
                // and re-run only for the surviving intersection so no partial-table mutation
                // commits.
                await PostgresUnitOfWork
                    .ExecuteNonQueryAsync(
                        unitOfWork.Connection,
                        unitOfWork.Transaction,
                        $"ROLLBACK TO SAVEPOINT {savepointName};",
                        cancellationToken
                    )
                    .ConfigureAwait(false);

                currentRows = narrowed;
                needsRollbackAndRetry = currentRows.Count > 0;
                break;
            }

            if (!needsRollbackAndRetry)
            {
                break;
            }
        }

        await PostgresUnitOfWork
            .ExecuteNonQueryAsync(
                unitOfWork.Connection,
                unitOfWork.Transaction,
                $"RELEASE SAVEPOINT {savepointName};",
                cancellationToken
            )
            .ConfigureAwait(false);

        return currentRows;
    }

    internal static async Task InsertRetentionRunRowsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        Guid runId,
        Guid entityId,
        string[] recordKeys,
        CancellationToken cancellationToken
    )
    {
        if (recordKeys.Length == 0)
        {
            return;
        }

        var qualifiedRunRowsTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );

        await using var logCmd = new NpgsqlCommand(
            $"""
            INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
            SELECT @runId, @entityId, k
            FROM unnest(@recordKeys) AS k
            ON CONFLICT (run_id, entity_id, record_key) DO NOTHING;
            """,
            connection,
            transaction
        );
        logCmd.Parameters.Add(new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId });
        logCmd.Parameters.Add(
            new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entityId }
        );
        logCmd.Parameters.Add(
            new NpgsqlParameter("recordKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = recordKeys,
            }
        );
        await logCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static Task<
        IReadOnlyList<LoadedRetentionEntity>
    > LoadPreMutationStepEntitiesAsync<TRow>(
        RetentionStepBatchExecutor stepExecutor,
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        Type entityClrType,
        bool hasSteps,
        IReadOnlyList<TRow> rows,
        Func<TRow, (string RecordKey, object[] PkValues)> keySelector,
        CancellationToken cancellationToken
    )
    {
        if (!hasSteps || rows.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<LoadedRetentionEntity>>([]);
        }

        var keyedPkRows = new (string RecordKey, object[] PkValues)[rows.Count];
        for (var i = 0; i < rows.Count; i++)
        {
            keyedPkRows[i] = keySelector(rows[i]);
        }

        return stepExecutor.LoadEntitiesKeyedAsync(
            dbContext,
            unitOfWork,
            entityClrType,
            keyedPkRows,
            cancellationToken
        );
    }

    internal static async Task ExecuteConfirmedStepsAsync(
        RetentionStepBatchExecutor stepExecutor,
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid runId,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        IReadOnlyList<LoadedRetentionEntity> loadedEntities,
        string[] confirmedKeys,
        CancellationToken cancellationToken
    )
    {
        if (confirmedKeys.Length == 0 || loadedEntities.Count == 0)
        {
            return;
        }

        var confirmedKeySet = new HashSet<string>(confirmedKeys, StringComparer.Ordinal);
        var confirmedEntities = FilterConfirmedEntities(loadedEntities, confirmedKeySet);
        if (confirmedEntities.Count == 0)
        {
            return;
        }

        await stepExecutor
            .ExecuteStepsAsync(
                dbContext,
                unitOfWork,
                entity.EntityType,
                confirmedEntities,
                new RetirementStepContext(runId, entity.Category, strategy, scopedTenantId, asOf),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal static async Task LogConfirmedRowsAndExecuteStepsAsync<TRow>(
        RetentionStepBatchExecutor stepExecutor,
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid runId,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        IReadOnlyList<TRow> confirmedRows,
        Func<TRow, string> getRecordKey,
        IReadOnlyList<LoadedRetentionEntity> loadedEntities,
        CancellationToken cancellationToken,
        bool recordRowKeys = true
    )
    {
        if (confirmedRows.Count == 0)
        {
            return;
        }

        var confirmedKeys = new string[confirmedRows.Count];
        for (var i = 0; i < confirmedRows.Count; i++)
        {
            confirmedKeys[i] = getRecordKey(confirmedRows[i]);
        }

        if (recordRowKeys)
        {
            await InsertRetentionRunRowsAsync(
                    unitOfWork.Connection,
                    unitOfWork.Transaction,
                    cohortSchema,
                    runId,
                    entity.EntityId,
                    confirmedKeys,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        await ExecuteConfirmedStepsAsync(
                stepExecutor,
                dbContext,
                unitOfWork,
                entity,
                strategy,
                runId,
                scopedTenantId,
                asOf,
                loadedEntities,
                confirmedKeys,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal static async Task<string[]> ExecuteSingleTableUnnestMutationAsync<TRow>(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<TRow> rows,
        Func<TRow, ClassifiedLockedRow> selectCoreRow,
        string mutationDmlClause,
        IReadOnlyList<NpgsqlParameter>? extraParameters,
        CancellationToken cancellationToken
    )
    {
        if (rows.Count == 0)
        {
            return [];
        }

        var count = rows.Count;
        var retiringTableOids = new string[count];
        var retiringCtids = new string[count];
        var retiringKeys = new string[count];
        for (var i = 0; i < count; i++)
        {
            var row = selectCoreRow(rows[i]);
            retiringTableOids[i] = row.TableOid;
            retiringCtids[i] = row.Ctid;
            retiringKeys[i] = row.RecordKey;
        }

        var sql = $"""
            WITH targets AS (
                SELECT u.row_tableoid::oid AS row_tableoid,
                       u.row_ctid::tid AS row_ctid,
                       u.__cohort_record_key
                FROM unnest(@retiringTableOids, @retiringCtids, @retiringKeys)
                    AS u(row_tableoid, row_ctid, __cohort_record_key)
            ),
            mutated AS (
                {mutationDmlClause}
                WHERE t.tableoid = tg.row_tableoid
                  AND t.ctid = tg.row_ctid
                RETURNING tg.__cohort_record_key
            )
            SELECT COALESCE((SELECT array_agg(m.__cohort_record_key) FROM mutated m), ARRAY[]::text[]);
            """;

        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.Add(
            new NpgsqlParameter("retiringTableOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = retiringTableOids,
            }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("retiringCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = retiringCtids,
            }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("retiringKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = retiringKeys,
            }
        );
        if (extraParameters is { Count: > 0 })
        {
            AddClonedParameters(cmd, extraParameters);
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            ? reader.GetFieldValue<string[]>(0)
            : [];
    }

    internal static async Task<HashSet<string>> ExecuteChunkedPrimaryKeyValuesMutationAsync<TRow>(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<TRow> rows,
        Func<TRow, ClassifiedLockedRow> selectCoreRow,
        string valuesTableAlias,
        Func<string, string, string, string, string> buildChunkSql,
        IReadOnlyList<NpgsqlParameter>? extraParameters,
        Func<NpgsqlDataReader, string?>? readConfirmedKey,
        CancellationToken cancellationToken,
        IReadOnlyList<string>? extraValueColumnAliases = null,
        Action<NpgsqlCommand, TRow, int, string[], int>? bindExtraRowValues = null
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var extraValueCount = extraValueColumnAliases?.Count ?? 0;
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);

        var valueColAliases = new List<string>(pkCount + 1 + extraValueCount);
        var joinParts = new string[pkCount];
        for (var c = 0; c < pkCount; c++)
        {
            var alias = $"k{c.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases.Add(alias);
            joinParts[c] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = {valuesTableAlias}.{alias}";
        }

        valueColAliases.Add("__cohort_record_key");
        if (extraValueColumnAliases is { Count: > 0 })
        {
            for (var e = 0; e < extraValueColumnAliases.Count; e++)
            {
                valueColAliases.Add(extraValueColumnAliases[e]);
            }
        }

        var valuesAliasList = string.Join(", ", valueColAliases);
        var whereClause = string.Join(" AND ", joinParts);
        var extraParamCount = extraParameters?.Count ?? 0;
        var paramsPerRow = pkCount + 1 + extraValueCount;
        var maxRowsPerChunk = Math.Max(
            1,
            (MaxParametersPerValuesMutationStatement - extraParamCount) / paramsPerRow
        );

        var confirmedKeys = new HashSet<string>(rows.Count, StringComparer.Ordinal);
        for (var offset = 0; offset < rows.Count; offset += maxRowsPerChunk)
        {
            var chunkSize = Math.Min(maxRowsPerChunk, rows.Count - offset);
            var rowTuples = new string[chunkSize];

            await using var cmd = new NpgsqlCommand
            {
                Connection = connection,
                Transaction = transaction,
            };

            if (extraParameters is { Count: > 0 })
            {
                AddClonedParameters(cmd, extraParameters);
            }

            for (var r = 0; r < chunkSize; r++)
            {
                var row = rows[offset + r];
                var coreRow = selectCoreRow(row);
                var rStr = r.ToString(CultureInfo.InvariantCulture);
                var tupleParts = new string[paramsPerRow];
                for (var c = 0; c < pkCount; c++)
                {
                    var paramName = $"p{rStr}_{c.ToString(CultureInfo.InvariantCulture)}";
                    tupleParts[c] = $"@{paramName}";
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateProviderParameter(
                            pkColumns[c],
                            paramName,
                            coreRow.PkValues[c]
                        )
                    );
                }

                var keyParamName = $"p{rStr}_k";
                tupleParts[pkCount] = $"@{keyParamName}";
                cmd.Parameters.Add(
                    new NpgsqlParameter(keyParamName, NpgsqlDbType.Text)
                    {
                        Value = coreRow.RecordKey,
                    }
                );

                if (extraValueCount > 0 && bindExtraRowValues is not null)
                {
                    bindExtraRowValues(cmd, row, r, tupleParts, pkCount + 1);
                }

                rowTuples[r] = $"({string.Join(", ", tupleParts)})";
            }

            cmd.CommandText = buildChunkSql(
                qualifiedTable,
                string.Join(", ", rowTuples),
                valuesAliasList,
                whereClause
            );

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var confirmedKey = readConfirmedKey is not null
                    ? readConfirmedKey(reader)
                    : reader.GetString(0);
                if (confirmedKey is not null)
                {
                    confirmedKeys.Add(confirmedKey);
                }
            }
        }

        return confirmedKeys;
    }

    internal static (
        string Predicate,
        string DescendantLeftJoinClause,
        IReadOnlyList<NpgsqlParameter> Parameters
    ) BuildSubjectPredicate(
        SweepRowSource rowSource,
        ErasureFilter erasureFilter,
        TimeZoneInfo? timeZone = null
    )
    {
        var count = erasureFilter.SubjectColumns.Count;
        if (count == 0)
        {
            throw new ArgumentException(
                "ErasureFilter.SubjectColumns cannot be empty.",
                nameof(erasureFilter)
            );
        }

        var parts = new string[count];
        var parameters = new List<NpgsqlParameter>(count);
        var referencedDescendants = rowSource.TptHierarchy is not null
            ? new SortedSet<int>()
            : null;

        for (var i = 0; i < count; i++)
        {
            var col = erasureFilter.SubjectColumns[i];
            int? ownedDescendantIndex = null;
            var alias = rowSource.TptHierarchy is { } hierarchy
                ? TptSqlPlanBuilder.ResolveTptSubjectTableAlias(
                    rowSource.Entity,
                    hierarchy,
                    col.TableSchema ?? rowSource.Entity.Schema,
                    col.TableName ?? rowSource.Entity.TableName,
                    out ownedDescendantIndex
                )
                : "t";

            var paramName = $"erasureSubject{i.ToString(CultureInfo.InvariantCulture)}";
            if (
                PostgresParameterBinder.TryCreateErasureSubjectParameter(
                    col.Column,
                    paramName,
                    erasureFilter.SubjectValue,
                    timeZone,
                    out var param
                )
            )
            {
                parameters.Add(param);
                if (ownedDescendantIndex is { } descIdx)
                {
                    referencedDescendants!.Add(descIdx);
                }

                var quoted = CohortHoldGuardSql.QuoteIdentifier(col.Column.ColumnName);
                parts[i] = $"{alias}.{quoted} = @{paramName}";
            }
            else
            {
                parts[i] = "FALSE";
            }
        }

        var descendantLeftJoinClause = BuildTptDescendantLeftJoinClause(
            rowSource,
            referencedDescendants
        );

        return ($"({string.Join(" OR ", parts)})", descendantLeftJoinClause, parameters);
    }

    internal static string BuildTptDescendantLeftJoinClause(
        SweepRowSource rowSource,
        IReadOnlyCollection<int>? descendantIndices
    )
    {
        if (descendantIndices is not { Count: > 0 } || rowSource.TptHierarchy is not { } hierarchy)
        {
            return string.Empty;
        }

        var joins = new List<string>(descendantIndices.Count);
        foreach (var descIdx in descendantIndices)
        {
            var desc = hierarchy.OwnedDescendantTables[descIdx];
            var descAlias = $"d{descIdx.ToString(CultureInfo.InvariantCulture)}";
            var joinCond = PostgresRowLocatorSql.BuildTptPkJoin(
                descAlias,
                desc.PrimaryKeyColumns,
                rowSource.QuotedPkOnT
            );
            joins.Add(
                $"LEFT JOIN {PostgresRowLocatorSql.QualifyTable(desc.Schema, desc.TableName)} {descAlias} ON {joinCond}"
            );
        }

        return string.Join("\n", joins);
    }

    internal static void AddClonedParameters(
        NpgsqlCommand cmd,
        IReadOnlyList<NpgsqlParameter> parameters
    )
    {
        for (var i = 0; i < parameters.Count; i++)
        {
            cmd.Parameters.Add(parameters[i].Clone());
        }
    }

    internal static IReadOnlyList<object> FilterConfirmedEntities(
        IReadOnlyList<LoadedRetentionEntity> loadedEntities,
        IReadOnlySet<string> confirmedKeys
    )
    {
        if (loadedEntities.Count == 0 || confirmedKeys.Count == 0)
        {
            return [];
        }

        var filtered = new List<object>(Math.Min(loadedEntities.Count, confirmedKeys.Count));
        for (var i = 0; i < loadedEntities.Count; i++)
        {
            var entry = loadedEntities[i];
            if (confirmedKeys.Contains(entry.RecordKey))
            {
                filtered.Add(entry.Entity);
            }
        }

        return filtered;
    }

    internal static void AddLockedRowArrayParameters(
        NpgsqlCommand cmd,
        string[] lockedTableOids,
        string[] lockedCtids,
        string[] lockedKeys
    )
    {
        cmd.Parameters.Add(
            new NpgsqlParameter("lockedTableOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = lockedTableOids,
            }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("lockedCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = lockedCtids,
            }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("lockedKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = lockedKeys,
            }
        );
    }

    internal static string BuildTphDiscriminatorPredicate(
        TphFilterMetadata filter,
        string? aliasPrefix
    ) => PostgresRowLocatorSql.BuildTphDiscriminatorPredicate(filter, aliasPrefix);

    internal static void AddTphDiscriminatorParameters(
        NpgsqlCommand cmd,
        TphFilterMetadata? tphFilter
    ) => PostgresRowLocatorSql.AddTphDiscriminatorParameters(cmd, tphFilter);

    internal static string BuildKeysetPredicate(string[] pkExpressions, object[]? lastPkValues)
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

    internal static void AddLastPkParameters(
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

    internal static async Task RollbackAndVerifyCallerTransactionAsync(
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

    internal static bool IsDeferrableLockOrSerializationError(PostgresException ex) =>
        string.Equals(ex.SqlState, PostgresErrorCodes.LockNotAvailable, StringComparison.Ordinal)
        || string.Equals(ex.SqlState, PostgresErrorCodes.DeadlockDetected, StringComparison.Ordinal)
        || string.Equals(
            ex.SqlState,
            PostgresErrorCodes.SerializationFailure,
            StringComparison.Ordinal
        );

    internal static EntitySweepCount ZeroCount(
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid? scopedTenantId
    ) =>
        new(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: scopedTenantId,
            Strategy: strategy,
            Affected: 0,
            HeldCount: 0,
            SkippedCount: 0,
            NullAnchorCount: 0,
            RetainedCount: 0,
            DeferredCount: 0,
            BlockedCount: 0
        );

    internal static EntitySweepCount ToEntitySweepCount(
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid? scopedTenantId,
        TableSweepTotals totals
    ) =>
        new(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: scopedTenantId,
            Strategy: strategy,
            Affected: totals.Affected,
            HeldCount: totals.Held,
            SkippedCount: totals.Skipped,
            NullAnchorCount: totals.NullAnchor,
            RetainedCount: totals.Retained,
            DeferredCount: totals.Deferred,
            BlockedCount: totals.Blocked
        );

    internal static string QualifyTable(string schema, string table) =>
        PostgresRowLocatorSql.QualifyTable(schema, table);

    private static async Task<Statement1Batch?> ExecuteStatement1Async(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        SweepRowSource rowSource,
        Guid? tenantId,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        int batchSize,
        EligibilityPredicate? eligibility,
        object[]? lastPkValues,
        CancellationToken cancellationToken,
        ErasureFilter? erasureFilter = null,
        TimeZoneInfo? timeZone = null
    )
    {
        var pkColumns = rowSource.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var keyTextExprOnT = CohortHoldGuardSql.BuildKeyTextExpression(
            cohortSchema,
            rowSource.QuotedPkOnT
        );

        string primaryPredicate;
        var descendantLeftJoinClause = string.Empty;
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        var includeCutoffParameter = true;

        if (erasureFilter is null)
        {
            primaryPredicate =
                $"{rowSource.AnchorExpr} IS NOT NULL\n  AND {rowSource.AnchorExpr} <= @cutoff";
        }
        else
        {
            var (subjectPredicate, descJoinClause, resolvedParams) = BuildSubjectPredicate(
                rowSource,
                erasureFilter,
                timeZone
            );
            descendantLeftJoinClause = descJoinClause;
            subjectParameters = resolvedParams;
            if (erasureFilter.HasLegalMinCutoff)
            {
                primaryPredicate =
                    $"({rowSource.AnchorExpr} IS NULL OR {rowSource.AnchorExpr} <= @cutoff)\n  AND {subjectPredicate}";
            }
            else
            {
                primaryPredicate = subjectPredicate;
                includeCutoffParameter = false;
            }
        }

        var eligibilityClause = eligibility is not null ? $"AND {eligibility.Sql}" : string.Empty;
        var tenantPredicate =
            tenantId is not null && rowSource.TenantExpr is not null
                ? $"AND {rowSource.TenantExpr} = @tenantId"
                : string.Empty;
        var tphPredicate = rowSource.TphFilter is { MatchesAllRows: false } filter
            ? $"AND {BuildTphDiscriminatorPredicate(filter, aliasPrefix: "t")}"
            : string.Empty;
        var excludedPredicateClause =
            rowSource.ExcludedPredicates.Count > 0
                ? string.Join(
                    "\n",
                    rowSource.ExcludedPredicates.Select(predicate => $"AND {predicate}")
                )
                : string.Empty;
        var keysetPredicate = BuildKeysetPredicate(rowSource.QuotedPkOnT, lastPkValues);

        var statement1Sql = $"""
            WITH win AS (
                SELECT {rowSource.OwningPkOnTList}
                FROM {rowSource.QualifiedOwningTable} t
                {rowSource.AncestorJoinClause}
                {descendantLeftJoinClause}
                WHERE {primaryPredicate}
                  {eligibilityClause}
                  {tenantPredicate}
                  {tphPredicate}
                  {excludedPredicateClause}
                  {keysetPredicate}
                ORDER BY {rowSource.OrderAscOnT}
                LIMIT @batchSize
            ),
            locked AS (
                SELECT t.tableoid::text AS row_tableoid,
                       t.ctid::text AS row_ctid,
                       {keyTextExprOnT} AS __cohort_record_key
                FROM win w
                JOIN {rowSource.QualifiedOwningTable} t ON {rowSource.PkJoinWithWin}
                {rowSource.AncestorJoinClause}
                {descendantLeftJoinClause}
                WHERE {primaryPredicate}
                  {eligibilityClause}
                  {tenantPredicate}
                  {tphPredicate}
                  {excludedPredicateClause}
                FOR UPDATE OF {rowSource.LockTargetsList} SKIP LOCKED
            ),
            locked_agg AS (
                SELECT
                    COALESCE(array_agg(row_tableoid), ARRAY[]::text[]) AS locked_tableoids,
                    COALESCE(array_agg(row_ctid), ARRAY[]::text[]) AS locked_ctids,
                    COALESCE(array_agg(__cohort_record_key), ARRAY[]::text[]) AS locked_keys
                FROM locked
            ),
            last_row AS (
                SELECT {rowSource.PkColsList}
                FROM win
                ORDER BY {rowSource.OrderDesc}
                LIMIT 1
            )
            SELECT
                (SELECT COUNT(*) FROM win)::bigint,
                la.locked_tableoids,
                la.locked_ctids,
                la.locked_keys,
                {rowSource.LastRowColsList}
            FROM last_row lr
            CROSS JOIN locked_agg la;
            """;

        await using var lockCmd = new NpgsqlCommand(
            statement1Sql,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        if (includeCutoffParameter)
        {
            lockCmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    rowSource.AnchorColumn,
                    effectiveCutoffUtc,
                    effectiveCutoffDate
                )
            );
        }

        if (subjectParameters is not null)
        {
            for (var i = 0; i < subjectParameters.Count; i++)
            {
                lockCmd.Parameters.Add(subjectParameters[i]);
            }
        }

        lockCmd.Parameters.Add(
            new NpgsqlParameter("batchSize", NpgsqlDbType.Integer) { Value = batchSize }
        );
        if (eligibility?.CreateParameter?.Invoke() is { } eligibilityParam)
        {
            lockCmd.Parameters.Add(eligibilityParam);
        }

        if (tenantId is { } tid && rowSource.TenantColumn is not null)
        {
            lockCmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(rowSource.TenantColumn, tid)
            );
        }

        AddTphDiscriminatorParameters(lockCmd, rowSource.TphFilter);
        AddLastPkParameters(lockCmd, pkColumns, lastPkValues);

        await using var reader = await lockCmd
            .ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var windowCount = reader.GetInt64(0);
        var lockedTableOids = reader.GetFieldValue<string[]>(1);
        var lockedCtids = reader.GetFieldValue<string[]>(2);
        var lockedKeys = reader.GetFieldValue<string[]>(3);
        var nextPk = new object[pkCount];
        for (var i = 0; i < pkCount; i++)
        {
            nextPk[i] = reader.GetValue(4 + i);
        }

        return new Statement1Batch(windowCount, lockedTableOids, lockedCtids, lockedKeys, nextPk);
    }

    private static NpgsqlCommand CreateNonDueCommand(
        PostgresUnitOfWork unitOfWork,
        SweepRowSource rowSource,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? tenantId,
        EligibilityPredicate? eligibility,
        ErasureFilter? erasureFilter = null,
        TimeZoneInfo? timeZone = null
    )
    {
        var predicates = new List<string>(4 + rowSource.ExcludedPredicates.Count);
        var descendantLeftJoinClause = string.Empty;
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        if (erasureFilter is not null)
        {
            var (subjectPredicate, descJoinClause, resolvedParams) = BuildSubjectPredicate(
                rowSource,
                erasureFilter,
                timeZone
            );
            descendantLeftJoinClause = descJoinClause;
            subjectParameters = resolvedParams;
            predicates.Add(subjectPredicate);
        }

        if (eligibility is not null)
        {
            predicates.Add(eligibility.Sql);
        }

        if (tenantId is not null && rowSource.TenantExpr is not null)
        {
            predicates.Add($"{rowSource.TenantExpr} = @tenantId");
        }

        if (rowSource.TphFilter is { MatchesAllRows: false } filter)
        {
            predicates.Add(BuildTphDiscriminatorPredicate(filter, aliasPrefix: "t"));
        }

        predicates.AddRange(rowSource.ExcludedPredicates);

        var whereClause =
            predicates.Count > 0 ? $"WHERE {string.Join(" AND ", predicates)}" : string.Empty;

        var nullAnchorSelect = erasureFilter is not null
            ? "0::bigint"
            : $"COUNT(*) FILTER (WHERE {rowSource.AnchorExpr} IS NULL)";

        var cmd = new NpgsqlCommand(
            $"""
            SELECT
                {nullAnchorSelect},
                COUNT(*) FILTER (WHERE {rowSource.AnchorExpr} IS NOT NULL AND {rowSource.AnchorExpr} > @cutoff)
            FROM {rowSource.QualifiedOwningTable} t
            {rowSource.AncestorJoinClause}
            {descendantLeftJoinClause}
            {whereClause};
            """,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        cmd.Parameters.Add(
            PostgresParameterBinder.CreateCutoffParameter(
                rowSource.AnchorColumn,
                effectiveCutoffUtc,
                effectiveCutoffDate
            )
        );
        if (subjectParameters is not null)
        {
            for (var i = 0; i < subjectParameters.Count; i++)
            {
                cmd.Parameters.Add(subjectParameters[i]);
            }
        }

        if (eligibility?.CreateParameter?.Invoke() is { } eligibilityParam)
        {
            cmd.Parameters.Add(eligibilityParam);
        }

        if (tenantId is { } tid && rowSource.TenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(rowSource.TenantColumn, tid)
            );
        }

        AddTphDiscriminatorParameters(cmd, rowSource.TphFilter);
        return cmd;
    }

    private static async Task<TResult> ExecuteTpcEntityAsync<TTableTotals, TResult>(
        DbContext dbContext,
        CohortConnectionLease lease,
        RetainedEntityMetadata entity,
        Guid? scopedTenantId,
        TTableTotals zeroTotals,
        Func<TTableTotals, TTableTotals, TTableTotals> addTotals,
        Func<Guid?, TTableTotals, TResult> buildResult,
        Func<
            DbContext,
            CohortConnectionLease,
            PhysicalTableTarget,
            TphFilterMetadata?,
            Guid?,
            CancellationToken,
            Task<TTableTotals>
        > executeSingleTableAsync,
        CancellationToken cancellationToken
    )
    {
        var totals = zeroTotals;

        foreach (var target in entity.PhysicalTables)
        {
            var tableTotals = await executeSingleTableAsync(
                    dbContext,
                    lease,
                    target,
                    null,
                    scopedTenantId,
                    cancellationToken
                )
                .ConfigureAwait(false);

            totals = addTotals(totals, tableTotals);
        }

        return buildResult(scopedTenantId, totals);
    }

    private static async Task<TableSweepTotals> ExecuteTableSweepLoopAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        CohortOptions options,
        int batchSize,
        Func<PostgresUnitOfWork, NpgsqlCommand> createNonDueCommand,
        Func<
            PostgresUnitOfWork,
            object[]?,
            CancellationToken,
            Task<Statement1Batch?>
        > executeStatement1Async,
        Func<
            PostgresUnitOfWork,
            Statement1Batch,
            CancellationToken,
            Task<BatchMutationResult>
        > executeStatement2Async,
        CancellationToken cancellationToken,
        bool skipNonDue = false
    )
    {
        var nonDue = skipNonDue
            ? new NonDueCountsOutcome(Deferred: false, NullAnchorCount: 0, RetainedCount: 0)
            : await CountNonDueRowsAsync(
                    dbContext,
                    lease,
                    options,
                    createNonDueCommand,
                    cancellationToken
                )
                .ConfigureAwait(false);

        if (nonDue.Deferred)
        {
            return new TableSweepTotals(0, 0, 0, 0, 0, 0, Deferred: 1);
        }

        long totalAffected = 0;
        long totalHeld = 0;
        long totalBlocked = 0;
        long totalSkipped = 0;
        long totalDeferred = 0;
        object[]? lastPkValues = null;

        while (true)
        {
            var batch = await ExecuteBatchAsync(
                    dbContext,
                    lease,
                    options,
                    batchSize,
                    lastPkValues,
                    executeStatement1Async,
                    executeStatement2Async,
                    cancellationToken
                )
                .ConfigureAwait(false);

            totalAffected += batch.Affected;
            totalHeld += batch.Held;
            totalBlocked += batch.Blocked;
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
            totalBlocked,
            totalSkipped,
            nonDue.NullAnchorCount,
            nonDue.RetainedCount,
            totalDeferred
        );
    }

    private static async Task<NonDueCountsOutcome> CountNonDueRowsAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        CohortOptions options,
        Func<PostgresUnitOfWork, NpgsqlCommand> createCommand,
        CancellationToken cancellationToken
    )
    {
        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            long nullAnchorCount = 0;
            long retainedCount = 0;

            await using (var cmd = createCommand(unitOfWork))
            {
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

    private static async Task<BatchOutcome> ExecuteBatchAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        CohortOptions options,
        int batchSize,
        object[]? lastPkValues,
        Func<
            PostgresUnitOfWork,
            object[]?,
            CancellationToken,
            Task<Statement1Batch?>
        > executeStatement1Async,
        Func<
            PostgresUnitOfWork,
            Statement1Batch,
            CancellationToken,
            Task<BatchMutationResult>
        > executeStatement2Async,
        CancellationToken cancellationToken
    )
    {
        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        Statement1Batch? s1 = null;
        try
        {
            s1 = await executeStatement1Async(unitOfWork, lastPkValues, cancellationToken)
                .ConfigureAwait(false);

            if (s1 is null)
            {
                await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
                return BatchOutcome.Empty;
            }

            var skipped = s1.WindowCount - s1.LockedCtids.Length;
            var mutation =
                s1.LockedCtids.Length > 0
                    ? await executeStatement2Async(unitOfWork, s1, cancellationToken)
                        .ConfigureAwait(false)
                    : new BatchMutationResult(0, 0, 0);

            await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);

            return new BatchOutcome(
                Affected: mutation.Affected,
                Held: mutation.Held,
                Blocked: mutation.Blocked,
                Skipped: skipped,
                Deferred: 0,
                LastPkValues: s1.NextPk,
                BreakLoop: s1.WindowCount < batchSize
            );
        }
        catch (PostgresException ex) when (IsDeferrableLockOrSerializationError(ex))
        {
            await RollbackAndVerifyCallerTransactionAsync(unitOfWork, ex).ConfigureAwait(false);

            if (s1 is null)
            {
                return new BatchOutcome(
                    Affected: 0,
                    Held: 0,
                    Blocked: 0,
                    Skipped: 0,
                    Deferred: 1,
                    LastPkValues: null,
                    BreakLoop: true
                );
            }

            return new BatchOutcome(
                Affected: 0,
                Held: 0,
                Blocked: 0,
                Skipped: s1.WindowCount - s1.LockedCtids.Length,
                Deferred: 1,
                LastPkValues: s1.NextPk,
                BreakLoop: s1.WindowCount < batchSize
            );
        }
    }

    private static List<TRow> FilterRowsByKeys<TRow>(
        IReadOnlyList<TRow> rows,
        Func<TRow, string> getRecordKey,
        HashSet<string> confirmedKeys
    )
    {
        if (rows.Count == 0 || confirmedKeys.Count == 0)
        {
            return [];
        }

        var filtered = new List<TRow>(Math.Min(rows.Count, confirmedKeys.Count));
        for (var i = 0; i < rows.Count; i++)
        {
            var row = rows[i];
            if (confirmedKeys.Contains(getRecordKey(row)))
            {
                filtered.Add(row);
            }
        }

        return filtered;
    }
}
