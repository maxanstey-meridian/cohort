using System.Globalization;
using System.Runtime.ExceptionServices;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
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

internal sealed record TptUnheldRow(string RecordKey, object[] PkValues);

internal sealed record EligibilityPredicate(
    string WinSql,
    string LockedSql,
    Func<NpgsqlParameter?>? CreateParameter = null
);

internal sealed record BatchMutationResult(long Affected, long Held, long Blocked = 0);

internal static class PostgresBatchSweepEngine
{
    private const int MaxParametersPerValuesMutationStatement = 30000;

    internal static async Task<EntitySweepCount> ExecuteEntityAsync(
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
    )
    {
        ArgumentNullException.ThrowIfNull(dbContextAccessor);
        ArgumentNullException.ThrowIfNull(entity);
        ArgumentNullException.ThrowIfNull(executeSingleTableAsync);
        ArgumentNullException.ThrowIfNull(executeTptAsync);

        var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(entity, tenantId);

        if (entity.PhysicalTables.Count == 0)
        {
            return ZeroCount(entity, strategy, scopedTenantId);
        }

        if (
            entity.MappingKind == EntityMappingKind.Tph
            && entity.TphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return ZeroCount(entity, strategy, scopedTenantId);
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
                        strategy,
                        scopedTenantId,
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
                return ToEntitySweepCount(entity, strategy, scopedTenantId, totals);
        }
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
        var effectiveErasureFilter = erasureFilter;
        if (effectiveErasureFilter is not null)
        {
            if (effectiveErasureFilter.SubjectColumns.Count == 0)
            {
                throw new ArgumentException(
                    "ErasureFilter.SubjectColumns cannot be empty.",
                    nameof(erasureFilter)
                );
            }

            if (entity.MappingKind == EntityMappingKind.Tpc)
            {
                var matchingColumns = new List<ErasureSubjectColumnMetadata>(
                    effectiveErasureFilter.SubjectColumns.Count
                );
                for (var i = 0; i < effectiveErasureFilter.SubjectColumns.Count; i++)
                {
                    var col = effectiveErasureFilter.SubjectColumns[i];
                    if (
                        SchemaTableComparer.Equals(
                            col.TableSchema ?? entity.Schema ?? string.Empty,
                            col.TableName ?? entity.TableName ?? string.Empty,
                            target.Schema,
                            target.TableName
                        )
                    )
                    {
                        matchingColumns.Add(col);
                    }
                }

                if (matchingColumns.Count == 0)
                {
                    return Task.FromResult(new TableSweepTotals(0, 0, 0, 0, 0, 0, 0));
                }

                effectiveErasureFilter = effectiveErasureFilter with
                {
                    SubjectColumns = matchingColumns,
                };
            }
        }

        var anchorColumn = target.AnchorColumn ?? entity.AnchorColumn;
        var tenantColumn = scopedTenantId is not null
            ? target.TenantColumn ?? entity.TenantColumn
            : null;
        var batchSize = batchSizeOverride ?? options.BatchSize;

        return ExecuteTableSweepLoopAsync(
            dbContext,
            lease,
            options,
            batchSize,
            createNonDueCommand: unitOfWork =>
                CreateSingleTableNonDueCommand(
                    unitOfWork,
                    target,
                    anchorColumn,
                    tenantColumn,
                    tphFilter,
                    effectiveCutoffUtc,
                    effectiveCutoffDate,
                    scopedTenantId,
                    eligibility,
                    effectiveErasureFilter,
                    timeZone
                ),
            executeStatement1Async: (unitOfWork, lastPkValues, ct) =>
                ExecuteSingleTableStatement1Async(
                    unitOfWork,
                    cohortSchema,
                    target,
                    anchorColumn,
                    tenantColumn,
                    tphFilter,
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

        var batchSize = batchSizeOverride ?? options.BatchSize;

        var totals = await ExecuteTableSweepLoopAsync(
                dbContext,
                lease,
                options,
                batchSize,
                createNonDueCommand: unitOfWork =>
                    CreateTptNonDueCommand(
                        unitOfWork,
                        plan,
                        effectiveCutoffUtc,
                        effectiveCutoffDate,
                        scopedTenantId,
                        eligibility,
                        erasureFilter,
                        entity,
                        timeZone
                    ),
                executeStatement1Async: (unitOfWork, lastPkValues, ct) =>
                    ExecuteTptStatement1Async(
                        unitOfWork,
                        cohortSchema,
                        entity.PrimaryKeyColumns,
                        plan,
                        scopedTenantId,
                        effectiveCutoffUtc,
                        effectiveCutoffDate,
                        batchSize,
                        eligibility,
                        lastPkValues,
                        ct,
                        erasureFilter,
                        entity,
                        timeZone
                    ),
                executeStatement2Async,
                cancellationToken,
                skipNonDue: erasureFilter is { HasLegalMinCutoff: false }
            )
            .ConfigureAwait(false);

        return ToEntitySweepCount(entity, strategy, scopedTenantId, totals);
    }

    internal static async Task<Statement1Batch?> ExecuteSingleTableStatement1Async(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        PhysicalTableTarget target,
        ColumnMetadata anchorColumn,
        ColumnMetadata? tenantColumn,
        TphFilterMetadata? tphFilter,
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
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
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

        string winPrimaryPredicate;
        string lockedPrimaryPredicate;
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        var includeCutoffParameter = true;

        if (erasureFilter is null)
        {
            winPrimaryPredicate = $"{quotedAnchor} IS NOT NULL\n  AND {quotedAnchor} <= @cutoff";
            lockedPrimaryPredicate =
                $"t.{quotedAnchor} IS NOT NULL\n  AND t.{quotedAnchor} <= @cutoff";
        }
        else
        {
            var (winSubject, lockedSubject, resolvedParams) = BuildSingleTableSubjectPredicate(
                erasureFilter,
                timeZone
            );
            subjectParameters = resolvedParams;
            if (erasureFilter.HasLegalMinCutoff)
            {
                winPrimaryPredicate =
                    $"({quotedAnchor} IS NULL OR {quotedAnchor} <= @cutoff)\n  AND {winSubject}";
                lockedPrimaryPredicate =
                    $"(t.{quotedAnchor} IS NULL OR t.{quotedAnchor} <= @cutoff)\n  AND {lockedSubject}";
            }
            else
            {
                winPrimaryPredicate = winSubject;
                lockedPrimaryPredicate = lockedSubject;
                includeCutoffParameter = false;
            }
        }

        var eligibilityOnWin = eligibility is not null ? $"AND {eligibility.WinSql}" : string.Empty;
        var eligibilityOnT = eligibility is not null
            ? $"AND {eligibility.LockedSql}"
            : string.Empty;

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
                WHERE {winPrimaryPredicate}
                  {eligibilityOnWin}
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
                WHERE {lockedPrimaryPredicate}
                  {eligibilityOnT}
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

        await using var lockCmd = new NpgsqlCommand(
            statement1Sql,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        if (includeCutoffParameter)
        {
            lockCmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    anchorColumn,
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

    internal static async Task<Statement1Batch?> ExecuteTptStatement1Async(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        IReadOnlyList<ColumnMetadata> pkColumns,
        TptSqlPlan plan,
        Guid? tenantId,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        int batchSize,
        EligibilityPredicate? eligibility,
        object[]? lastPkValues,
        CancellationToken cancellationToken,
        ErasureFilter? erasureFilter = null,
        RetainedEntityMetadata? entity = null,
        TimeZoneInfo? timeZone = null
    )
    {
        var pkCount = pkColumns.Count;
        var keyTextExprOnT = CohortHoldGuardSql.BuildKeyTextExpression(
            cohortSchema,
            plan.QuotedPkOnT
        );

        string primaryPredicate;
        var descendantLeftJoinClause = string.Empty;
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        var includeCutoffParameter = true;

        if (erasureFilter is null)
        {
            primaryPredicate = $"{plan.AnchorExpr} IS NOT NULL\n  AND {plan.AnchorExpr} <= @cutoff";
        }
        else
        {
            ArgumentNullException.ThrowIfNull(entity);
            var hierarchy = entity.TptHierarchy
                ?? throw new InvalidOperationException(
                    $"Entity '{entity.EntityType.Name}' is missing TPT hierarchy metadata."
                );
            var (subjectPredicate, descJoinClause, resolvedParams) = BuildTptSubjectPredicate(
                entity,
                hierarchy,
                plan,
                erasureFilter,
                timeZone
            );
            descendantLeftJoinClause = descJoinClause;
            subjectParameters = resolvedParams;
            if (erasureFilter.HasLegalMinCutoff)
            {
                primaryPredicate =
                    $"({plan.AnchorExpr} IS NULL OR {plan.AnchorExpr} <= @cutoff)\n  AND {subjectPredicate}";
            }
            else
            {
                primaryPredicate = subjectPredicate;
                includeCutoffParameter = false;
            }
        }

        var eligibilityOnWin = eligibility is not null ? $"AND {eligibility.WinSql}" : string.Empty;
        var eligibilityOnLocked = eligibility is not null
            ? $"AND {eligibility.LockedSql}"
            : string.Empty;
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
                {descendantLeftJoinClause}
                WHERE {primaryPredicate}
                  {eligibilityOnWin}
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
                {descendantLeftJoinClause}
                WHERE {primaryPredicate}
                  {eligibilityOnLocked}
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

        await using var lockCmd = new NpgsqlCommand(
            statement1Sql,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        if (includeCutoffParameter)
        {
            lockCmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    plan.AnchorColumn,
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

    internal static async Task<IReadOnlyList<TRow>> ExecuteMultiTableTptWithSavepointAsync<TRow>(
        PostgresUnitOfWork unitOfWork,
        int tableCount,
        IReadOnlyList<TRow> initialRows,
        Func<TRow, string> getRecordKey,
        Func<int, IReadOnlyList<TRow>, CancellationToken, Task<HashSet<string>>> executeTableAsync,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(unitOfWork);
        ArgumentNullException.ThrowIfNull(initialRows);
        ArgumentNullException.ThrowIfNull(getRecordKey);
        ArgumentNullException.ThrowIfNull(executeTableAsync);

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

        await ExecuteNonQueryAsync(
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
                await ExecuteNonQueryAsync(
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

        await ExecuteNonQueryAsync(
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

    internal static Task<IReadOnlyList<LoadedRetentionEntity>> LoadPreMutationStepEntitiesAsync(
        RetentionStepBatchExecutor stepExecutor,
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        Type entityClrType,
        bool hasSteps,
        IReadOnlyList<(string RecordKey, object[] PkValues)> keyedPkRows,
        CancellationToken cancellationToken
    )
    {
        if (!hasSteps || keyedPkRows.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<LoadedRetentionEntity>>([]);
        }

        return stepExecutor.LoadEntitiesKeyedAsync(
            dbContext,
            unitOfWork,
            entityClrType,
            keyedPkRows,
            cancellationToken
        );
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

    internal static async Task<HashSet<string>> ExecuteChunkedPrimaryKeyValuesMutationAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<TptUnheldRow> rows,
        string valuesTableAlias,
        Func<string, string, string, string, string> buildChunkSql,
        IReadOnlyList<NpgsqlParameter>? extraParameters,
        Func<NpgsqlDataReader, string?>? readConfirmedKey,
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
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = {valuesTableAlias}.{alias}";
        }

        var valuesAliasList = string.Join(", ", valueColAliases);
        var whereClause = string.Join(" AND ", joinParts);
        var extraParamCount = extraParameters?.Count ?? 0;
        var maxRowsPerChunk = Math.Max(
            1,
            (MaxParametersPerValuesMutationStatement - extraParamCount) / (pkCount + 1)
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
                var paramNames = new string[pkCount + 1];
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

                var keyParamName = $"p{r.ToString(CultureInfo.InvariantCulture)}_k";
                paramNames[pkCount] = $"@{keyParamName}";
                cmd.Parameters.Add(
                    new NpgsqlParameter(keyParamName, NpgsqlDbType.Text) { Value = row.RecordKey }
                );

                rowTuples[r] = $"({string.Join(", ", paramNames)})";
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

    internal static void AddTphDiscriminatorParameters(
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
        $"{CohortHoldGuardSql.QuoteIdentifier(schema)}.{CohortHoldGuardSql.QuoteIdentifier(table)}";

    internal static (string LoggedCteSql, string LoggedCountSelectSql) BuildLoggedRunRowsCte(
        string qualifiedRunRowsTable,
        string sourceCteName,
        string sourceAlias,
        bool recordRowKeys
    )
    {
        if (!recordRowKeys)
        {
            return (string.Empty, string.Empty);
        }

        var loggedCteSql = $"""
            ,
            logged AS (
                INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                SELECT @runId, @entityId, {sourceAlias}.__cohort_record_key
                FROM {sourceCteName} {sourceAlias}
                ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                RETURNING 1
            )
            """;
        const string loggedCountSelectSql = ",\n    (SELECT COUNT(*) FROM logged)::bigint";
        return (loggedCteSql, loggedCountSelectSql);
    }

    private static async Task<EntitySweepCount> ExecuteTpcEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid? scopedTenantId,
        Func<
            DbContext,
            CohortConnectionLease,
            PhysicalTableTarget,
            TphFilterMetadata?,
            Guid?,
            CancellationToken,
            Task<TableSweepTotals>
        > executeSingleTableAsync,
        CancellationToken cancellationToken
    )
    {
        long totalAffected = 0;
        long totalHeld = 0;
        long totalBlocked = 0;
        long totalSkipped = 0;
        long totalNullAnchor = 0;
        long totalRetained = 0;
        long totalDeferred = 0;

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

            totalAffected += tableTotals.Affected;
            totalHeld += tableTotals.Held;
            totalBlocked += tableTotals.Blocked;
            totalSkipped += tableTotals.Skipped;
            totalNullAnchor += tableTotals.NullAnchor;
            totalRetained += tableTotals.Retained;
            totalDeferred += tableTotals.Deferred;
        }

        return ToEntitySweepCount(
            entity,
            strategy,
            scopedTenantId,
            new TableSweepTotals(
                totalAffected,
                totalHeld,
                totalBlocked,
                totalSkipped,
                totalNullAnchor,
                totalRetained,
                totalDeferred
            )
        );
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

    private static NpgsqlCommand CreateSingleTableNonDueCommand(
        PostgresUnitOfWork unitOfWork,
        PhysicalTableTarget target,
        ColumnMetadata anchorColumn,
        ColumnMetadata? tenantColumn,
        TphFilterMetadata? tphFilter,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? tenantId,
        EligibilityPredicate? eligibility,
        ErasureFilter? erasureFilter = null,
        TimeZoneInfo? timeZone = null
    )
    {
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName);

        var predicates = new List<string>(4);
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        if (erasureFilter is not null)
        {
            var (winSubject, _, resolvedParams) = BuildSingleTableSubjectPredicate(
                erasureFilter,
                timeZone
            );
            subjectParameters = resolvedParams;
            predicates.Add(winSubject);
        }

        if (eligibility is not null)
        {
            predicates.Add(eligibility.WinSql);
        }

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

        var nullAnchorSelect = erasureFilter is not null
            ? "0::bigint"
            : $"COUNT(*) FILTER (WHERE {quotedAnchor} IS NULL)";

        var cmd = new NpgsqlCommand(
            $"""
            SELECT
                {nullAnchorSelect},
                COUNT(*) FILTER (WHERE {quotedAnchor} IS NOT NULL AND {quotedAnchor} > @cutoff)
            FROM {qualifiedTable}
            {whereClause};
            """,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        cmd.Parameters.Add(
            PostgresParameterBinder.CreateCutoffParameter(
                anchorColumn,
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

        if (tenantId is { } tid && tenantColumn is not null)
        {
            cmd.Parameters.Add(PostgresParameterBinder.CreateTenantParameter(tenantColumn, tid));
        }

        AddTphDiscriminatorParameters(cmd, tphFilter);
        return cmd;
    }

    private static NpgsqlCommand CreateTptNonDueCommand(
        PostgresUnitOfWork unitOfWork,
        TptSqlPlan plan,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? tenantId,
        EligibilityPredicate? eligibility,
        ErasureFilter? erasureFilter = null,
        RetainedEntityMetadata? entity = null,
        TimeZoneInfo? timeZone = null
    )
    {
        var predicates = new List<string>(3 + plan.ExcludedPredicates.Count);
        var descendantLeftJoinClause = string.Empty;
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        if (erasureFilter is not null)
        {
            ArgumentNullException.ThrowIfNull(entity);
            var hierarchy = entity.TptHierarchy
                ?? throw new InvalidOperationException(
                    $"Entity '{entity.EntityType.Name}' is missing TPT hierarchy metadata."
                );
            var (subjectPredicate, descJoinClause, resolvedParams) = BuildTptSubjectPredicate(
                entity,
                hierarchy,
                plan,
                erasureFilter,
                timeZone
            );
            descendantLeftJoinClause = descJoinClause;
            subjectParameters = resolvedParams;
            predicates.Add(subjectPredicate);
        }

        if (eligibility is not null)
        {
            predicates.Add(eligibility.WinSql);
        }

        if (tenantId is not null && plan.TenantExpr is not null)
        {
            predicates.Add($"{plan.TenantExpr} = @tenantId");
        }

        predicates.AddRange(plan.ExcludedPredicates);

        var whereClause =
            predicates.Count > 0 ? $"WHERE {string.Join(" AND ", predicates)}" : string.Empty;

        var nullAnchorSelect = erasureFilter is not null
            ? "0::bigint"
            : $"COUNT(*) FILTER (WHERE {plan.AnchorExpr} IS NULL)";

        var cmd = new NpgsqlCommand(
            $"""
            SELECT
                {nullAnchorSelect},
                COUNT(*) FILTER (WHERE {plan.AnchorExpr} IS NOT NULL AND {plan.AnchorExpr} > @cutoff)
            FROM {plan.QualifiedOwningTable} t
            {plan.AncestorJoinClause}
            {descendantLeftJoinClause}
            {whereClause};
            """,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        cmd.Parameters.Add(
            PostgresParameterBinder.CreateCutoffParameter(
                plan.AnchorColumn,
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

        if (tenantId is { } tid && plan.TenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(plan.TenantColumn, tid)
            );
        }

        return cmd;
    }

    internal static (
        string WinPredicate,
        string LockedPredicate,
        IReadOnlyList<NpgsqlParameter> Parameters
    ) BuildSingleTableSubjectPredicate(ErasureFilter erasureFilter, TimeZoneInfo? timeZone = null)
    {
        ArgumentNullException.ThrowIfNull(erasureFilter);
        var count = erasureFilter.SubjectColumns.Count;
        if (count == 0)
        {
            throw new ArgumentException(
                "ErasureFilter.SubjectColumns cannot be empty.",
                nameof(erasureFilter)
            );
        }

        var winParts = new string[count];
        var lockedParts = new string[count];
        var parameters = new List<NpgsqlParameter>(count);

        for (var i = 0; i < count; i++)
        {
            var col = erasureFilter.SubjectColumns[i];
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
                var quoted = CohortHoldGuardSql.QuoteIdentifier(col.Column.ColumnName);
                winParts[i] = $"{quoted} = @{paramName}";
                lockedParts[i] = $"t.{quoted} = @{paramName}";
            }
            else
            {
                winParts[i] = "FALSE";
                lockedParts[i] = "FALSE";
            }
        }

        return (
            $"({string.Join(" OR ", winParts)})",
            $"({string.Join(" OR ", lockedParts)})",
            parameters
        );
    }

    internal static (
        string Predicate,
        string DescendantLeftJoinClause,
        IReadOnlyList<NpgsqlParameter> Parameters
    ) BuildTptSubjectPredicate(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        TptSqlPlan plan,
        ErasureFilter erasureFilter,
        TimeZoneInfo? timeZone = null
    )
    {
        ArgumentNullException.ThrowIfNull(entity);
        ArgumentNullException.ThrowIfNull(hierarchy);
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(erasureFilter);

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
        var referencedDescendants = new SortedSet<int>();

        for (var i = 0; i < count; i++)
        {
            var col = erasureFilter.SubjectColumns[i];
            var alias = TptSqlPlanBuilder.ResolveTptSubjectTableAlias(
                entity,
                hierarchy,
                col.TableSchema ?? entity.Schema,
                col.TableName ?? entity.TableName,
                out var ownedDescendantIndex
            );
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
                    referencedDescendants.Add(descIdx);
                }

                var quoted = CohortHoldGuardSql.QuoteIdentifier(col.Column.ColumnName);
                parts[i] = $"{alias}.{quoted} = @{paramName}";
            }
            else
            {
                parts[i] = "FALSE";
            }
        }

        var descendantLeftJoinClause = string.Empty;
        if (referencedDescendants.Count > 0)
        {
            var joins = new List<string>(referencedDescendants.Count);
            foreach (var descIdx in referencedDescendants)
            {
                var desc = hierarchy.OwnedDescendantTables[descIdx];
                var descAlias = $"d{descIdx.ToString(CultureInfo.InvariantCulture)}";
                var joinCond = TptSqlPlanBuilder.BuildTptPkJoin(
                    descAlias,
                    desc.PrimaryKeyColumns,
                    plan.QuotedPkOnT
                );
                joins.Add(
                    $"LEFT JOIN {QualifyTable(desc.Schema, desc.TableName)} {descAlias} ON {joinCond}"
                );
            }

            descendantLeftJoinClause = string.Join("\n", joins);
        }

        return ($"({string.Join(" OR ", parts)})", descendantLeftJoinClause, parameters);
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
                Deferred: s1.LockedCtids.Length,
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

    private static async Task ExecuteNonQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
