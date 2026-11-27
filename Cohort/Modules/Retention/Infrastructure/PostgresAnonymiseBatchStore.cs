using System.Globalization;
using System.Runtime.ExceptionServices;
using Cohort.Application;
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

internal sealed class PostgresAnonymiseBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    IAnonymiseValueFactoryResolver factoryResolver,
    RetentionStepBatchExecutor stepExecutor
) : IAnonymiseBatchStore
{
    private const int MaxParametersPerValuesStatement = 30000;

    public async Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        AnonymiseEntityWorkItem item,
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

        var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);
        var factoryPlan = ResolveFactories(entity);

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
                        timeZone,
                        item,
                        factoryPlan,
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
                        timeZone,
                        item,
                        factoryPlan,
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
                        timeZone,
                        item,
                        factoryPlan,
                        target,
                        tphFilter,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return ToEntitySweepCount(entity, scopedTenantId, totals);
        }
    }

    private EntityFactoryPlan ResolveFactories(RetainedEntityMetadata entity)
    {
        var resolved = new List<ResolvedFactoryMember>();
        var perRowFactoryCount = 0;

        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            if (member.Kind != AnonymiseMemberKind.Factory)
            {
                continue;
            }

            var factoryType = member.FactoryType
                ?? throw new InvalidOperationException(
                    $"Anonymise member '{member.PropertyName}' on '{entity.EntityType.FullName}' is missing a factory type."
                );
            var factory = factoryResolver.Resolve(factoryType);
            var mode = factory.ExecutionMode;
            var perRowSlot = mode
                is AnonymiseFactoryExecutionMode.PerRow
                    or AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                ? perRowFactoryCount++
                : -1;

            resolved.Add(new ResolvedFactoryMember(member, factory, mode, perRowSlot));
        }

        var singleTableBatchSize =
            perRowFactoryCount > 0
                ? Math.Min(
                    options.BatchSize,
                    Math.Max(1, MaxParametersPerValuesStatement / (3 + perRowFactoryCount))
                )
                : options.BatchSize;

        return new EntityFactoryPlan(resolved, perRowFactoryCount, singleTableBatchSize);
    }

    private async Task<EntitySweepCount> ExecuteTpcEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        AnonymiseEntityWorkItem item,
        EntityFactoryPlan factoryPlan,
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
                    timeZone,
                    item,
                    factoryPlan,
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
        TimeZoneInfo timeZone,
        AnonymiseEntityWorkItem item,
        EntityFactoryPlan factoryPlan,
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
        var anonymisedAtColumn = ResolveColumnForTarget(
            item.Entity,
            target,
            item.AnonymisedAtPropertyName
        );

        var nonDue = await CountSingleTableNonDueRowsAsync(
                dbContext,
                lease,
                target,
                anchorColumn,
                tenantColumn,
                anonymisedAtColumn,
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
                    timeZone,
                    item,
                    factoryPlan,
                    target,
                    anchorColumn,
                    tenantColumn,
                    anonymisedAtColumn,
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
        ColumnMetadata anonymisedAtColumn,
        TphFilterMetadata? tphFilter,
        AnonymiseEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName);
        var quotedAnonymisedAt = CohortHoldGuardSql.QuoteIdentifier(anonymisedAtColumn.ColumnName);

        var predicates = new List<string>(3) { $"{quotedAnonymisedAt} IS NULL" };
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
        TimeZoneInfo timeZone,
        AnonymiseEntityWorkItem item,
        EntityFactoryPlan factoryPlan,
        PhysicalTableTarget target,
        ColumnMetadata anchorColumn,
        ColumnMetadata? tenantColumn,
        ColumnMetadata anonymisedAtColumn,
        TphFilterMetadata? tphFilter,
        Guid? tenantId,
        object[]? lastPkValues,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);
        var effectiveBatchSize = factoryPlan.SingleTableBatchSize;
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);
        var qualifiedRunRowsTable = QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var quotedAnchor = CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName);
        var quotedAnonymisedAt = CohortHoldGuardSql.QuoteIdentifier(anonymisedAtColumn.ColumnName);

        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var quotedPkCols = new string[pkCount];
        var quotedPkOnT = new string[pkCount];
        var pkJoinParts = new string[pkCount];
        var orderAscParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];
        var updatedPkSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            quotedPkCols[i] = q;
            quotedPkOnT[i] = $"t.{q}";
            pkJoinParts[i] = $"t.{q} = w.{q}";
            orderAscParts[i] = $"{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
            updatedPkSelectCols[i] = $"u.{q}";
        }

        var pkColsList = string.Join(", ", quotedPkCols);
        var pkOnTList = string.Join(", ", quotedPkOnT);
        var pkJoinPredicate = string.Join(" AND ", pkJoinParts);
        var orderAsc = string.Join(", ", orderAscParts);
        var orderDesc = string.Join(", ", orderDescParts);
        var lastRowColsList = string.Join(", ", lastRowSelectCols);
        var updatedPkList = string.Join(", ", updatedPkSelectCols);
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
                  AND {quotedAnonymisedAt} IS NULL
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
                  AND t.{quotedAnonymisedAt} IS NULL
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
                        Value = effectiveBatchSize,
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
            List<object[]>? retiringPkRows = hasSteps ? [] : null;

            if (lockedCtids.Length > 0)
            {
                if (!factoryPlan.HasAnyFactories)
                {
                    var staticAssignments = BuildSingleTableStaticAssignments(
                        item,
                        target,
                        anonymisedAtColumn,
                        asOf,
                        timeZone
                    );
                    var builtSet = ColumnAssignmentSql.BuildSetClause(staticAssignments, "ca");

                    // Statement 2 runs in its own statement after Statement 1's FOR UPDATE locks
                    // are held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold
                    // committed before locking.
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
                                SET {builtSet.SetSql}
                                FROM classified c
                                WHERE t.tableoid = c.row_tableoid
                                  AND t.ctid = c.row_ctid
                                  AND NOT c.__cohort_is_held
                                RETURNING TRUE AS __has_row, c.__cohort_record_key, {pkOnTList}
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
                                u.__has_row,
                                {updatedPkList}
                            FROM (SELECT 1) AS __summary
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
                                SET {builtSet.SetSql}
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

                    await using var updateCmd = new NpgsqlCommand(
                        statement2Sql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    );
                    AddLockedRowArrayParameters(
                        updateCmd,
                        lockedTableOids,
                        lockedCtids,
                        lockedKeys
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
                    for (var i = 0; i < builtSet.Parameters.Count; i++)
                    {
                        updateCmd.Parameters.Add(builtSet.Parameters[i]);
                    }

                    await using var reader = await updateCmd
                        .ExecuteReaderAsync(cancellationToken)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        affected = reader.GetInt64(0);
                        held = reader.GetInt64(1);
                        if (hasSteps && !reader.IsDBNull(3))
                        {
                            var pkRow = new object[pkCount];
                            for (var i = 0; i < pkCount; i++)
                            {
                                pkRow[i] = reader.GetValue(4 + i);
                            }

                            retiringPkRows!.Add(pkRow);
                        }
                    }
                }
                else
                {
                    var originalValueFactories =
                        new List<(ResolvedFactoryMember Factory, ColumnMetadata Column)>();
                    for (var i = 0; i < factoryPlan.Factories.Count; i++)
                    {
                        var f = factoryPlan.Factories[i];
                        if (
                            f.ExecutionMode == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                        )
                        {
                            var col = ResolveColumnForTarget(entity, target, f.Member.PropertyName);
                            originalValueFactories.Add((f, col));
                        }
                    }

                    var extraOriginalCols =
                        originalValueFactories.Count > 0
                            ? ", "
                                + string.Join(
                                    ", ",
                                    originalValueFactories.Select(o =>
                                        $"t.{CohortHoldGuardSql.QuoteIdentifier(o.Column.ColumnName)}"
                                    )
                                )
                            : string.Empty;

                    // Statement 2a: fresh READ COMMITTED snapshot over locked rows excluding held
                    // rows and reading original column values for PerRowWithOriginalValue.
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
                            c.row_tableoid::text,
                            c.row_ctid::text,
                            c.__cohort_record_key,
                            {pkOnTList}{extraOriginalCols}
                        FROM classified c
                        LEFT JOIN {qualifiedTable} t
                          ON NOT c.__cohort_is_held
                         AND t.tableoid = c.row_tableoid
                         AND t.ctid = c.row_ctid;
                        """;

                    var unheldRows = new List<SingleTableUnheldRow>(lockedCtids.Length);

                    await using (
                        var classifyCmd = new NpgsqlCommand(
                            classifySql,
                            unitOfWork.Connection,
                            unitOfWork.Transaction
                        )
                    )
                    {
                        AddLockedRowArrayParameters(
                            classifyCmd,
                            lockedTableOids,
                            lockedCtids,
                            lockedKeys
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

                            if (reader.IsDBNull(4))
                            {
                                continue;
                            }

                            var rowTableOid = reader.GetString(1);
                            var rowCtid = reader.GetString(2);
                            var recordKey = reader.GetString(3);
                            var pkRow = new object[pkCount];
                            for (var i = 0; i < pkCount; i++)
                            {
                                pkRow[i] = reader.GetValue(4 + i);
                            }

                            var originalValues = new object?[originalValueFactories.Count];
                            for (var i = 0; i < originalValueFactories.Count; i++)
                            {
                                var ordinal = 4 + pkCount + i;
                                originalValues[i] = reader.IsDBNull(ordinal)
                                    ? null
                                    : ConvertOriginalValueFromProvider(
                                        originalValueFactories[i].Column,
                                        reader.GetValue(ordinal)
                                    );
                            }

                            unheldRows.Add(
                                new SingleTableUnheldRow(
                                    rowTableOid,
                                    rowCtid,
                                    recordKey,
                                    pkRow,
                                    originalValues
                                )
                            );
                        }
                    }

                    if (unheldRows.Count > 0)
                    {
                        var staticFactoryValues = InvokeStaticFactories(
                            entity.EntityType,
                            factoryPlan,
                            asOf,
                            tenantId
                        );

                        var orderedUpdates = BuildSingleTableOrderedUpdates(
                            item,
                            factoryPlan,
                            target,
                            anonymisedAtColumn,
                            asOf,
                            timeZone,
                            staticFactoryValues
                        );
                        var deduplicated = DeduplicateUpdates(orderedUpdates);

                        if (deduplicated.PerRowUpdates.Count == 0)
                        {
                            // Static-only factories (or all per-row factories overridden by hook):
                            // one single atomic UPDATE using unnest arrays.
                            var builtSet = ColumnAssignmentSql.BuildSetClause(
                                deduplicated.StaticAssignments,
                                "ca"
                            );
                            var unheldOids = new string[unheldRows.Count];
                            var unheldCtids = new string[unheldRows.Count];
                            var unheldKeys = new string[unheldRows.Count];
                            for (var i = 0; i < unheldRows.Count; i++)
                            {
                                unheldOids[i] = unheldRows[i].TableOid;
                                unheldCtids[i] = unheldRows[i].Ctid;
                                unheldKeys[i] = unheldRows[i].RecordKey;
                            }

                            var statement2bSql = $"""
                                WITH rows_to_update AS (
                                    SELECT u.row_tableoid::oid AS row_tableoid,
                                           u.row_ctid::tid AS row_ctid,
                                           u.__cohort_record_key
                                    FROM unnest(@unheldTableOids, @unheldCtids, @unheldKeys)
                                        AS u(row_tableoid, row_ctid, __cohort_record_key)
                                ),
                                updated AS (
                                    UPDATE {qualifiedTable} t
                                    SET {builtSet.SetSql}
                                    FROM rows_to_update v
                                    WHERE t.tableoid = v.row_tableoid
                                      AND t.ctid = v.row_ctid
                                    RETURNING v.__cohort_record_key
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
                                    (SELECT COUNT(*) FROM logged)::bigint;
                                """;

                            await using var updateCmd = new NpgsqlCommand(
                                statement2bSql,
                                unitOfWork.Connection,
                                unitOfWork.Transaction
                            );
                            updateCmd.Parameters.Add(
                                new NpgsqlParameter(
                                    "unheldTableOids",
                                    NpgsqlDbType.Array | NpgsqlDbType.Text
                                )
                                {
                                    Value = unheldOids,
                                }
                            );
                            updateCmd.Parameters.Add(
                                new NpgsqlParameter(
                                    "unheldCtids",
                                    NpgsqlDbType.Array | NpgsqlDbType.Text
                                )
                                {
                                    Value = unheldCtids,
                                }
                            );
                            updateCmd.Parameters.Add(
                                new NpgsqlParameter(
                                    "unheldKeys",
                                    NpgsqlDbType.Array | NpgsqlDbType.Text
                                )
                                {
                                    Value = unheldKeys,
                                }
                            );
                            updateCmd.Parameters.Add(
                                new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                            );
                            updateCmd.Parameters.Add(
                                new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                                {
                                    Value = entity.EntityId,
                                }
                            );
                            for (var i = 0; i < builtSet.Parameters.Count; i++)
                            {
                                updateCmd.Parameters.Add(builtSet.Parameters[i]);
                            }

                            await using var reader = await updateCmd
                                .ExecuteReaderAsync(cancellationToken)
                                .ConfigureAwait(false);
                            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                            {
                                affected = reader.GetInt64(0);
                            }
                        }
                        else
                        {
                            // Statement 2b: ONE single atomic SQL UPDATE ... FROM (VALUES ...)
                            // combining per-row factory values, built-in redactions, static
                            // factory values, anonymised-at stamp, and hook assignments.
                            var originalSlotByFactoryIndex = new Dictionary<int, int>();
                            for (var i = 0; i < originalValueFactories.Count; i++)
                            {
                                originalSlotByFactoryIndex[
                                    originalValueFactories[i].Factory.PerRowSlot
                                ] = i;
                            }

                            var perRowCount = deduplicated.PerRowUpdates.Count;
                            var valueAliases = new List<string>(3 + perRowCount)
                            {
                                "row_tableoid",
                                "row_ctid",
                                "__cohort_record_key",
                            };
                            var setClauses = new List<string>(
                                deduplicated.StaticAssignments.Count + perRowCount
                            );
                            var builtStaticSet =
                                deduplicated.StaticAssignments.Count > 0
                                    ? ColumnAssignmentSql.BuildSetClause(
                                        deduplicated.StaticAssignments,
                                        "ca"
                                    )
                                    : null;
                            if (builtStaticSet is not null)
                            {
                                setClauses.Add(builtStaticSet.SetSql);
                            }

                            for (var p = 0; p < perRowCount; p++)
                            {
                                var perRow = deduplicated.PerRowUpdates[p];
                                var alias = $"f{p.ToString(CultureInfo.InvariantCulture)}";
                                valueAliases.Add(alias);
                                var quotedCol = CohortHoldGuardSql.QuoteIdentifier(
                                    perRow.Column.ColumnName
                                );
                                setClauses.Add($"{quotedCol} = v.{alias}");
                            }

                            var rowTuples = new string[unheldRows.Count];
                            await using var updateCmd = new NpgsqlCommand
                            {
                                Connection = unitOfWork.Connection,
                                Transaction = unitOfWork.Transaction,
                            };

                            for (var r = 0; r < unheldRows.Count; r++)
                            {
                                var row = unheldRows[r];
                                var rStr = r.ToString(CultureInfo.InvariantCulture);
                                var oidParam = $"r{rStr}_oid";
                                var ctidParam = $"r{rStr}_ctid";
                                var keyParam = $"r{rStr}_key";

                                updateCmd.Parameters.Add(
                                    new NpgsqlParameter(oidParam, NpgsqlDbType.Text)
                                    {
                                        Value = row.TableOid,
                                    }
                                );
                                updateCmd.Parameters.Add(
                                    new NpgsqlParameter(ctidParam, NpgsqlDbType.Text)
                                    {
                                        Value = row.Ctid,
                                    }
                                );
                                updateCmd.Parameters.Add(
                                    new NpgsqlParameter(keyParam, NpgsqlDbType.Text)
                                    {
                                        Value = row.RecordKey,
                                    }
                                );

                                var tupleParts = new string[3 + perRowCount];
                                tupleParts[0] = $"@{oidParam}::oid";
                                tupleParts[1] = $"@{ctidParam}::tid";
                                tupleParts[2] = $"@{keyParam}";

                                for (var p = 0; p < perRowCount; p++)
                                {
                                    var perRow = deduplicated.PerRowUpdates[p];
                                    var factoryMember = perRow.FactoryMember;
                                    var originalValue =
                                        factoryMember.ExecutionMode
                                        == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                                            ? row.OriginalValues[
                                                originalSlotByFactoryIndex[factoryMember.PerRowSlot]
                                            ]
                                            : null;

                                    var generatedValue = factoryMember.Factory.Create(
                                        new AnonymiseValueContext(
                                            entity.EntityType,
                                            factoryMember.Member.PropertyName,
                                            originalValue,
                                            asOf,
                                            tenantId
                                        )
                                    );

                                    var valParam =
                                        $"r{rStr}_f{p.ToString(CultureInfo.InvariantCulture)}";
                                    updateCmd.Parameters.Add(
                                        ColumnAssignmentSql.CreateNullableTypedParameter(
                                            perRow.Column,
                                            valParam,
                                            generatedValue
                                        )
                                    );
                                    tupleParts[3 + p] = FormatValuesParameterExpression(
                                        valParam,
                                        perRow.Column,
                                        generatedValue
                                    );
                                }

                                rowTuples[r] = $"({string.Join(", ", tupleParts)})";
                            }

                            updateCmd.Parameters.Add(
                                new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                            );
                            updateCmd.Parameters.Add(
                                new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                                {
                                    Value = entity.EntityId,
                                }
                            );
                            if (builtStaticSet is not null)
                            {
                                for (var i = 0; i < builtStaticSet.Parameters.Count; i++)
                                {
                                    updateCmd.Parameters.Add(builtStaticSet.Parameters[i]);
                                }
                            }

                            updateCmd.CommandText = $"""
                                WITH rows_to_update({string.Join(", ", valueAliases)}) AS (
                                    VALUES
                                        {string.Join(",\n", rowTuples)}
                                ),
                                updated AS (
                                    UPDATE {qualifiedTable} t
                                    SET {string.Join(", ", setClauses)}
                                    FROM rows_to_update v
                                    WHERE t.tableoid = v.row_tableoid
                                      AND t.ctid = v.row_ctid
                                    RETURNING v.__cohort_record_key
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
                                    (SELECT COUNT(*) FROM logged)::bigint;
                                """;

                            await using var reader = await updateCmd
                                .ExecuteReaderAsync(cancellationToken)
                                .ConfigureAwait(false);
                            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                            {
                                affected = reader.GetInt64(0);
                            }
                        }

                        if (hasSteps && affected > 0)
                        {
                            for (var i = 0; i < unheldRows.Count; i++)
                            {
                                retiringPkRows!.Add(unheldRows[i].PkValues);
                            }
                        }
                    }
                }
            }

            if (hasSteps && retiringPkRows is { Count: > 0 })
            {
                var queryEntityType = target.ConcreteClrType ?? entity.EntityType;
                var loadedEntities = await stepExecutor
                    .LoadEntitiesAsync(
                        dbContext,
                        unitOfWork,
                        queryEntityType,
                        retiringPkRows,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

                await stepExecutor
                    .ExecuteStepsAsync(
                        dbContext,
                        unitOfWork,
                        entity.EntityType,
                        loadedEntities,
                        new RetirementStepContext(
                            runId,
                            entity.Category,
                            RetentionStrategy.Anonymise,
                            tenantId,
                            asOf
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);

            return new BatchOutcome(
                Affected: affected,
                Held: held,
                Skipped: skipped,
                Deferred: 0,
                LastPkValues: nextPk,
                BreakLoop: windowCount < effectiveBatchSize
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
                BreakLoop: windowCount < effectiveBatchSize
            );
        }
    }

    private async Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        AnonymiseEntityWorkItem item,
        EntityFactoryPlan factoryPlan,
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

        var tptPlan = BuildTptSqlPlan(
            entity,
            hierarchy,
            item.AnonymisedAtPropertyName,
            scopedTenantId is not null
        );
        var effectiveBatchSize = Math.Min(
            options.BatchSize,
            Math.Max(
                1,
                MaxParametersPerValuesStatement
                    / Math.Max(3, entity.PrimaryKeyColumns.Count + factoryPlan.PerRowFactoryCount)
            )
        );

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
                    timeZone,
                    item,
                    factoryPlan,
                    hierarchy,
                    tptPlan,
                    effectiveBatchSize,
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
        AnonymiseEntityWorkItem item,
        Guid? tenantId,
        CancellationToken cancellationToken
    )
    {
        var predicates = new List<string>(2 + plan.ExcludedPredicates.Count)
        {
            $"{plan.AnonymisedAtExpr} IS NULL",
        };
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
        TimeZoneInfo timeZone,
        AnonymiseEntityWorkItem item,
        EntityFactoryPlan factoryPlan,
        TptHierarchyMetadata hierarchy,
        TptSqlPlan plan,
        int effectiveBatchSize,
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
                  AND {plan.AnonymisedAtExpr} IS NULL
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
                  AND {plan.AnonymisedAtExpr} IS NULL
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

        var originalValueFactories =
            new List<(ResolvedFactoryMember Factory, ColumnMetadata Column, string SelectExpr)>();
        for (var i = 0; i < factoryPlan.Factories.Count; i++)
        {
            var f = factoryPlan.Factories[i];
            if (f.ExecutionMode == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue)
            {
                var prop = entity.MappedProperties[f.Member.PropertyName];
                var alias = ResolveTptTableAlias(
                    entity,
                    hierarchy,
                    prop.TableSchema,
                    prop.TableName
                );
                originalValueFactories.Add(
                    (
                        f,
                        prop.Column,
                        $"{alias}.{CohortHoldGuardSql.QuoteIdentifier(prop.Column.ColumnName)}"
                    )
                );
            }
        }

        var extraOriginalCols =
            originalValueFactories.Count > 0
                ? ", " + string.Join(", ", originalValueFactories.Select(o => o.SelectExpr))
                : string.Empty;
        var classifyAncestorJoins =
            originalValueFactories.Count > 0 ? plan.ClassifyLeftJoinClause : string.Empty;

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
                {plan.OwningPkOnTList}{extraOriginalCols}
            FROM classified c
            LEFT JOIN {plan.QualifiedOwningTable} t
              ON NOT c.__cohort_is_held
             AND t.tableoid = c.row_tableoid
             AND t.ctid = c.row_ctid
            {classifyAncestorJoins};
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
                        Value = effectiveBatchSize,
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

                // Statement 2a: fresh READ COMMITTED snapshot over locked TPT rows.
                await using (
                    var classifyCmd = new NpgsqlCommand(
                        classifySql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    AddLockedRowArrayParameters(
                        classifyCmd,
                        lockedTableOids,
                        lockedCtids,
                        lockedKeys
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

                        var originalValues = new object?[originalValueFactories.Count];
                        for (var i = 0; i < originalValueFactories.Count; i++)
                        {
                            var ordinal = 2 + pkCount + i;
                            originalValues[i] = reader.IsDBNull(ordinal)
                                ? null
                                : ConvertOriginalValueFromProvider(
                                    originalValueFactories[i].Column,
                                    reader.GetValue(ordinal)
                                );
                        }

                        unheldRows.Add(new TptUnheldRow(recordKey, rowPkValues, originalValues));
                    }
                }

                if (unheldRows.Count > 0)
                {
                    var staticFactoryValues = InvokeStaticFactories(
                        entity.EntityType,
                        factoryPlan,
                        asOf,
                        tenantId
                    );

                    var originalSlotByFactoryIndex = new Dictionary<int, int>();
                    for (var i = 0; i < originalValueFactories.Count; i++)
                    {
                        originalSlotByFactoryIndex[originalValueFactories[i].Factory.PerRowSlot] =
                            i;
                    }

                    // Pre-evaluate per-row factories once per unheld row so each factory runs
                    // exactly once per row even if assignments span multiple TPT tables.
                    var perRowValuesByRow = new object?[unheldRows.Count][];
                    if (factoryPlan.PerRowFactoryCount > 0)
                    {
                        for (var r = 0; r < unheldRows.Count; r++)
                        {
                            var row = unheldRows[r];
                            var values = new object?[factoryPlan.PerRowFactoryCount];
                            for (var f = 0; f < factoryPlan.Factories.Count; f++)
                            {
                                var factoryMember = factoryPlan.Factories[f];
                                if (factoryMember.PerRowSlot < 0)
                                {
                                    continue;
                                }

                                var originalValue =
                                    factoryMember.ExecutionMode
                                    == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                                        ? row.OriginalValues[
                                            originalSlotByFactoryIndex[factoryMember.PerRowSlot]
                                        ]
                                        : null;

                                values[factoryMember.PerRowSlot] = factoryMember.Factory.Create(
                                    new AnonymiseValueContext(
                                        entity.EntityType,
                                        factoryMember.Member.PropertyName,
                                        originalValue,
                                        asOf,
                                        tenantId
                                    )
                                );
                            }

                            perRowValuesByRow[r] = values;
                        }
                    }

                    var updatesByTable = GroupTptUpdatesByTable(
                        item,
                        hierarchy,
                        factoryPlan,
                        asOf,
                        timeZone,
                        staticFactoryValues
                    );

                    foreach (var tableGroup in updatesByTable)
                    {
                        var deduplicated = DeduplicateUpdates(tableGroup.Updates);
                        if (
                            deduplicated.StaticAssignments.Count == 0
                            && deduplicated.PerRowUpdates.Count == 0
                        )
                        {
                            continue;
                        }

                        var updatedCount = await UpdateTptTableByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                tableGroup.Target,
                                unheldRows,
                                deduplicated,
                                perRowValuesByRow,
                                cancellationToken
                            )
                            .ConfigureAwait(false);

                        if (affected == 0)
                        {
                            affected = updatedCount;
                        }
                    }

                    var retiredKeys = new string[unheldRows.Count];
                    for (var i = 0; i < unheldRows.Count; i++)
                    {
                        retiredKeys[i] = unheldRows[i].RecordKey;
                    }

                    await using var logCmd = new NpgsqlCommand(
                        $"""
                        INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                        SELECT @runId, @entityId, k
                        FROM unnest(@retiredKeys) AS k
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
                        new NpgsqlParameter("retiredKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiredKeys,
                        }
                    );
                    await logCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

                    if (hasSteps && affected > 0)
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

                        await stepExecutor
                            .ExecuteStepsAsync(
                                dbContext,
                                unitOfWork,
                                entity.EntityType,
                                loadedEntities,
                                new RetirementStepContext(
                                    runId,
                                    entity.Category,
                                    RetentionStrategy.Anonymise,
                                    tenantId,
                                    asOf
                                ),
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
                BreakLoop: windowCount < effectiveBatchSize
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
                BreakLoop: windowCount < effectiveBatchSize
            );
        }
    }

    private static async Task<long> UpdateTptTableByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<TptUnheldRow> rows,
        DeduplicatedTableUpdates updates,
        object?[][] perRowValuesByRow,
        CancellationToken cancellationToken
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var perRowCount = updates.PerRowUpdates.Count;
        var qualifiedTable = QualifyTable(target.Schema, target.TableName);

        var valueColAliases = new List<string>(pkCount + perRowCount);
        var joinParts = new string[pkCount];
        for (var c = 0; c < pkCount; c++)
        {
            var alias = $"k{c.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases.Add(alias);
            joinParts[c] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = v.{alias}";
        }

        var setClauses = new List<string>(updates.StaticAssignments.Count + perRowCount);
        var builtStaticSet =
            updates.StaticAssignments.Count > 0
                ? ColumnAssignmentSql.BuildSetClause(updates.StaticAssignments, "ca")
                : null;
        if (builtStaticSet is not null)
        {
            setClauses.Add(builtStaticSet.SetSql);
        }

        for (var p = 0; p < perRowCount; p++)
        {
            var perRow = updates.PerRowUpdates[p];
            var alias = $"f{p.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases.Add(alias);
            setClauses.Add(
                $"{CohortHoldGuardSql.QuoteIdentifier(perRow.Column.ColumnName)} = v.{alias}"
            );
        }

        await using var cmd = new NpgsqlCommand
        {
            Connection = connection,
            Transaction = transaction,
        };

        var rowTuples = new string[rows.Count];
        for (var r = 0; r < rows.Count; r++)
        {
            var row = rows[r];
            var rStr = r.ToString(CultureInfo.InvariantCulture);
            var tupleParts = new string[pkCount + perRowCount];

            for (var c = 0; c < pkCount; c++)
            {
                var paramName = $"p{rStr}_{c.ToString(CultureInfo.InvariantCulture)}";
                tupleParts[c] = $"@{paramName}";
                cmd.Parameters.Add(
                    PostgresParameterBinder.CreateProviderParameter(
                        pkColumns[c],
                        paramName,
                        row.PkValues[c]
                    )
                );
            }

            for (var p = 0; p < perRowCount; p++)
            {
                var perRow = updates.PerRowUpdates[p];
                var generatedValue = perRowValuesByRow[r][perRow.FactoryMember.PerRowSlot];
                var valParam = $"f{rStr}_{p.ToString(CultureInfo.InvariantCulture)}";
                cmd.Parameters.Add(
                    ColumnAssignmentSql.CreateNullableTypedParameter(
                        perRow.Column,
                        valParam,
                        generatedValue
                    )
                );
                tupleParts[pkCount + p] = FormatValuesParameterExpression(
                    valParam,
                    perRow.Column,
                    generatedValue
                );
            }

            rowTuples[r] = $"({string.Join(", ", tupleParts)})";
        }

        if (builtStaticSet is not null)
        {
            for (var i = 0; i < builtStaticSet.Parameters.Count; i++)
            {
                cmd.Parameters.Add(builtStaticSet.Parameters[i]);
            }
        }

        cmd.CommandText = $"""
            UPDATE {qualifiedTable} t
            SET {string.Join(", ", setClauses)}
            FROM (VALUES {string.Join(", ", rowTuples)}) AS v({string.Join(", ", valueColAliases)})
            WHERE {string.Join(" AND ", joinParts)};
            """;

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static Dictionary<string, object?> InvokeStaticFactories(
        Type entityType,
        EntityFactoryPlan factoryPlan,
        DateTimeOffset asOf,
        Guid? scopedTenantId
    )
    {
        var results = new Dictionary<string, object?>(StringComparer.Ordinal);
        for (var i = 0; i < factoryPlan.Factories.Count; i++)
        {
            var factoryMember = factoryPlan.Factories[i];
            if (factoryMember.ExecutionMode != AnonymiseFactoryExecutionMode.Static)
            {
                continue;
            }

            results[factoryMember.Member.PropertyName] = factoryMember.Factory.Create(
                new AnonymiseValueContext(
                    entityType,
                    factoryMember.Member.PropertyName,
                    OriginalValue: null,
                    asOf,
                    scopedTenantId
                )
            );
        }

        return results;
    }

    private static List<(
        ColumnMetadata Column,
        ColumnAssignment Assignment
    )> BuildSingleTableStaticAssignments(
        AnonymiseEntityWorkItem item,
        PhysicalTableTarget target,
        ColumnMetadata anonymisedAtColumn,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone
    )
    {
        var entity = item.Entity;
        var result = new List<(ColumnMetadata, ColumnAssignment)>(
            entity.AnonymiseMembers.Count + 1 + item.HookAssignments.Count
        );

        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            var col = ResolveColumnForTarget(entity, target, member.PropertyName);
            if (member.Kind == AnonymiseMemberKind.BuiltIn)
            {
                result.Add((col, BuildBuiltInAssignment(member)));
            }
        }

        result.Add(
            (
                anonymisedAtColumn,
                new ColumnAssignment.Set(
                    item.AnonymisedAtPropertyName,
                    ConvertAsOfForColumn(anonymisedAtColumn, asOf, timeZone)
                )
            )
        );

        for (var i = 0; i < item.HookAssignments.Count; i++)
        {
            var hook = item.HookAssignments[i];
            var col = ResolveColumnForTarget(entity, target, hook.PropertyName);
            result.Add((col, hook));
        }

        return result;
    }

    private static List<OrderedColumnUpdate> BuildSingleTableOrderedUpdates(
        AnonymiseEntityWorkItem item,
        EntityFactoryPlan factoryPlan,
        PhysicalTableTarget target,
        ColumnMetadata anonymisedAtColumn,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        Dictionary<string, object?> staticFactoryValues
    )
    {
        var entity = item.Entity;
        var factoryByProperty = new Dictionary<string, ResolvedFactoryMember>(
            StringComparer.Ordinal
        );
        for (var i = 0; i < factoryPlan.Factories.Count; i++)
        {
            factoryByProperty[factoryPlan.Factories[i].Member.PropertyName] = factoryPlan.Factories[
                i
            ];
        }

        var updates = new List<OrderedColumnUpdate>(
            entity.AnonymiseMembers.Count + 1 + item.HookAssignments.Count
        );

        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            var col = ResolveColumnForTarget(entity, target, member.PropertyName);
            if (member.Kind == AnonymiseMemberKind.BuiltIn)
            {
                updates.Add(
                    new OrderedColumnUpdate(
                        col,
                        BuildBuiltInAssignment(member),
                        PerRowFactory: null
                    )
                );
            }
            else if (factoryByProperty.TryGetValue(member.PropertyName, out var resolved))
            {
                if (resolved.ExecutionMode == AnonymiseFactoryExecutionMode.Static)
                {
                    updates.Add(
                        new OrderedColumnUpdate(
                            col,
                            new ColumnAssignment.Set(
                                member.PropertyName,
                                staticFactoryValues[member.PropertyName]
                            ),
                            PerRowFactory: null
                        )
                    );
                }
                else
                {
                    updates.Add(new OrderedColumnUpdate(col, StaticAssignment: null, resolved));
                }
            }
        }

        updates.Add(
            new OrderedColumnUpdate(
                anonymisedAtColumn,
                new ColumnAssignment.Set(
                    item.AnonymisedAtPropertyName,
                    ConvertAsOfForColumn(anonymisedAtColumn, asOf, timeZone)
                ),
                PerRowFactory: null
            )
        );

        for (var i = 0; i < item.HookAssignments.Count; i++)
        {
            var hook = item.HookAssignments[i];
            var col = ResolveColumnForTarget(entity, target, hook.PropertyName);
            updates.Add(new OrderedColumnUpdate(col, hook, PerRowFactory: null));
        }

        return updates;
    }

    private static List<TptTableUpdateGroup> GroupTptUpdatesByTable(
        AnonymiseEntityWorkItem item,
        TptHierarchyMetadata hierarchy,
        EntityFactoryPlan factoryPlan,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        Dictionary<string, object?> staticFactoryValues
    )
    {
        var entity = item.Entity;
        var owningTarget = new PhysicalTableTarget(
            entity.Schema!,
            entity.TableName!,
            entity.PrimaryKeyColumns,
            AnchorColumn: null,
            TenantColumn: null
        );

        var groups = new List<TptTableUpdateGroup>(1 + hierarchy.AncestorTables.Count)
        {
            new(owningTarget, []),
        };
        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            groups.Add(new TptTableUpdateGroup(hierarchy.AncestorTables[i], []));
        }

        var factoryByProperty = new Dictionary<string, ResolvedFactoryMember>(
            StringComparer.Ordinal
        );
        for (var i = 0; i < factoryPlan.Factories.Count; i++)
        {
            factoryByProperty[factoryPlan.Factories[i].Member.PropertyName] = factoryPlan.Factories[
                i
            ];
        }

        void AddToGroup(MappedPropertyMetadata prop, OrderedColumnUpdate update)
        {
            for (var g = 0; g < groups.Count; g++)
            {
                var t = groups[g].Target;
                if (
                    string.Equals(t.Schema, prop.TableSchema, StringComparison.Ordinal)
                    && string.Equals(t.TableName, prop.TableName, StringComparison.Ordinal)
                )
                {
                    groups[g].Updates.Add(update);
                    return;
                }
            }

            groups[0].Updates.Add(update);
        }

        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            var prop = entity.MappedProperties[member.PropertyName];
            if (member.Kind == AnonymiseMemberKind.BuiltIn)
            {
                AddToGroup(
                    prop,
                    new OrderedColumnUpdate(
                        prop.Column,
                        BuildBuiltInAssignment(member),
                        PerRowFactory: null
                    )
                );
            }
            else if (factoryByProperty.TryGetValue(member.PropertyName, out var resolved))
            {
                if (resolved.ExecutionMode == AnonymiseFactoryExecutionMode.Static)
                {
                    AddToGroup(
                        prop,
                        new OrderedColumnUpdate(
                            prop.Column,
                            new ColumnAssignment.Set(
                                member.PropertyName,
                                staticFactoryValues[member.PropertyName]
                            ),
                            PerRowFactory: null
                        )
                    );
                }
                else
                {
                    AddToGroup(
                        prop,
                        new OrderedColumnUpdate(prop.Column, StaticAssignment: null, resolved)
                    );
                }
            }
        }

        var anonymisedAtProp = entity.MappedProperties[item.AnonymisedAtPropertyName];
        AddToGroup(
            anonymisedAtProp,
            new OrderedColumnUpdate(
                anonymisedAtProp.Column,
                new ColumnAssignment.Set(
                    item.AnonymisedAtPropertyName,
                    ConvertAsOfForColumn(anonymisedAtProp.Column, asOf, timeZone)
                ),
                PerRowFactory: null
            )
        );

        for (var i = 0; i < item.HookAssignments.Count; i++)
        {
            var hook = item.HookAssignments[i];
            var prop = entity.MappedProperties[hook.PropertyName];
            AddToGroup(prop, new OrderedColumnUpdate(prop.Column, hook, PerRowFactory: null));
        }

        return groups;
    }

    private static DeduplicatedTableUpdates DeduplicateUpdates(
        IReadOnlyList<OrderedColumnUpdate> orderedUpdates
    )
    {
        var lastIndexByColumn = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < orderedUpdates.Count; i++)
        {
            lastIndexByColumn[orderedUpdates[i].Column.ColumnName] = i;
        }

        var staticAssignments = new List<(ColumnMetadata Column, ColumnAssignment Assignment)>();
        var perRowUpdates = new List<PerRowColumnUpdate>();

        for (var i = 0; i < orderedUpdates.Count; i++)
        {
            var item = orderedUpdates[i];
            if (lastIndexByColumn[item.Column.ColumnName] != i)
            {
                continue;
            }

            if (item.PerRowFactory is not null)
            {
                perRowUpdates.Add(new PerRowColumnUpdate(item.Column, item.PerRowFactory));
            }
            else if (item.StaticAssignment is not null)
            {
                staticAssignments.Add((item.Column, item.StaticAssignment));
            }
        }

        return new DeduplicatedTableUpdates(staticAssignments, perRowUpdates);
    }

    private static ColumnAssignment.Set BuildBuiltInAssignment(AnonymiseMemberMetadata member) =>
        member.Method switch
        {
            AnonymiseMethod.Null => new ColumnAssignment.Set(member.PropertyName, null),
            AnonymiseMethod.EmptyString => new ColumnAssignment.Set(
                member.PropertyName,
                string.Empty
            ),
            AnonymiseMethod.FixedLiteral => new ColumnAssignment.Set(
                member.PropertyName,
                member.Literal
            ),
            _ => throw new NotSupportedException(
                $"Unsupported anonymise method '{member.Method}' on property '{member.PropertyName}'."
            ),
        };

    private static ColumnMetadata ResolveColumnForTarget(
        RetainedEntityMetadata entity,
        PhysicalTableTarget target,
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

        if (entity.MappedProperties.TryGetValue(propertyName, out var entityProp))
        {
            return entityProp.Column;
        }

        throw new InvalidOperationException(
            $"Property '{propertyName}' is not mapped on entity '{entity.EntityType.FullName}' (table '{target.Schema}.{target.TableName}')."
        );
    }

    private static object ConvertAsOfForColumn(
        ColumnMetadata column,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone
    )
    {
        var underlyingClrType = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
        if (underlyingClrType == typeof(DateTime))
        {
            return PostgresParameterBinder.IsTimestampWithoutTimeZone(column.StoreType)
                ? DateTime.SpecifyKind(asOf.UtcDateTime, DateTimeKind.Unspecified)
                : asOf.UtcDateTime;
        }

        if (underlyingClrType == typeof(DateOnly))
        {
            return DateOnly.FromDateTime(TimeZoneInfo.ConvertTime(asOf, timeZone).DateTime);
        }

        return asOf.ToUniversalTime();
    }

    private static object? ConvertOriginalValueFromProvider(ColumnMetadata column, object rawValue)
    {
        if (column.ValueConverter is { } converter)
        {
            if (converter.ProviderClrType.IsInstanceOfType(rawValue))
            {
                return converter.ConvertFromProvider(rawValue);
            }

            if (converter.ModelClrType.IsInstanceOfType(rawValue))
            {
                return rawValue;
            }

            var targetProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
                ?? converter.ProviderClrType;
            if (TryCoerceTemporalValue(rawValue, targetProviderType, out var coercedTemporal))
            {
                return converter.ConvertFromProvider(coercedTemporal);
            }

            var coercedProviderValue = Convert.ChangeType(
                rawValue,
                targetProviderType,
                CultureInfo.InvariantCulture
            );
            return converter.ConvertFromProvider(coercedProviderValue);
        }

        if (column.ClrType.IsInstanceOfType(rawValue))
        {
            return rawValue;
        }

        var underlyingType = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
        if (TryCoerceTemporalValue(rawValue, underlyingType, out var coercedValue))
        {
            return coercedValue;
        }

        if (underlyingType.IsEnum)
        {
            return Enum.ToObject(underlyingType, rawValue);
        }

        return rawValue;
    }

    private static bool TryCoerceTemporalValue(
        object rawValue,
        Type targetType,
        out object coercedValue
    )
    {
        switch (rawValue)
        {
            case DateTime dt when targetType == typeof(DateTimeOffset):
                coercedValue =
                    dt.Kind == DateTimeKind.Local
                        ? new DateTimeOffset(dt).ToUniversalTime()
                        : new DateTimeOffset(
                            DateTime.SpecifyKind(dt, DateTimeKind.Utc),
                            TimeSpan.Zero
                        );
                return true;

            case DateTimeOffset dto when targetType == typeof(DateTime):
                coercedValue = dto.UtcDateTime;
                return true;

            case DateOnly dateOnly when targetType == typeof(DateTime):
                coercedValue = dateOnly.ToDateTime(TimeOnly.MinValue, DateTimeKind.Unspecified);
                return true;

            case DateTime dt when targetType == typeof(DateOnly):
                coercedValue = DateOnly.FromDateTime(dt);
                return true;

            case TimeOnly timeOnly when targetType == typeof(TimeSpan):
                coercedValue = timeOnly.ToTimeSpan();
                return true;

            case TimeSpan timeSpan when targetType == typeof(TimeOnly):
                coercedValue = TimeOnly.FromTimeSpan(timeSpan);
                return true;

            default:
                coercedValue = rawValue;
                return false;
        }
    }

    private static string FormatValuesParameterExpression(
        string paramName,
        ColumnMetadata column,
        object? value
    )
    {
        if (value is null && !string.IsNullOrWhiteSpace(column.StoreType))
        {
            return $"@{paramName}::{column.StoreType}";
        }

        return $"@{paramName}";
    }

    private static TptSqlPlan BuildTptSqlPlan(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string anonymisedAtPropertyName,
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
        var classifyLeftJoins = new List<string>(hierarchy.AncestorTables.Count);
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

            var joinClause =
                $"{QualifyTable(ancestor.Schema, ancestor.TableName)} {alias} ON {string.Join(" AND ", joinConditions)}";
            ancestorJoins.Add($"JOIN {joinClause}");
            classifyLeftJoins.Add($"LEFT JOIN {joinClause}");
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

        var anonymisedAtProp = entity.MappedProperties[anonymisedAtPropertyName];
        var anonymisedAtAlias = ResolveTptTableAlias(
            entity,
            hierarchy,
            anonymisedAtProp.TableSchema,
            anonymisedAtProp.TableName
        );
        var anonymisedAtExpr =
            $"{anonymisedAtAlias}.{CohortHoldGuardSql.QuoteIdentifier(anonymisedAtProp.Column.ColumnName)}";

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
            ClassifyLeftJoinClause: string.Join("\n", classifyLeftJoins),
            LockTargetsList: string.Join(", ", lockTargets),
            AnchorExpr: anchorExpr,
            AnchorColumn: anchorColumn,
            AnonymisedAtExpr: anonymisedAtExpr,
            TenantExpr: tenantExpr,
            TenantColumn: tenantColumn,
            ExcludedPredicates: excludedPredicates
        );
    }

    private static string ResolveTptTableAlias(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string? tableSchema,
        string? tableName
    )
    {
        if (
            string.Equals(entity.Schema, tableSchema, StringComparison.Ordinal)
            && string.Equals(entity.TableName, tableName, StringComparison.Ordinal)
        )
        {
            return "t";
        }

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            if (
                string.Equals(ancestor.Schema, tableSchema, StringComparison.Ordinal)
                && string.Equals(ancestor.TableName, tableName, StringComparison.Ordinal)
            )
            {
                return $"a{i.ToString(CultureInfo.InvariantCulture)}";
            }
        }

        return "t";
    }

    private static void AddLockedRowArrayParameters(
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
            ExceptionDispatchInfo.Capture(originalException).Throw();
        }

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
            Strategy: RetentionStrategy.Anonymise,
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
            Strategy: RetentionStrategy.Anonymise,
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

    private sealed record ResolvedFactoryMember(
        AnonymiseMemberMetadata Member,
        IAnonymiseValueFactory Factory,
        AnonymiseFactoryExecutionMode ExecutionMode,
        int PerRowSlot
    );

    private sealed record EntityFactoryPlan(
        IReadOnlyList<ResolvedFactoryMember> Factories,
        int PerRowFactoryCount,
        int SingleTableBatchSize
    )
    {
        public bool HasAnyFactories => Factories.Count > 0;
    }

    private sealed record OrderedColumnUpdate(
        ColumnMetadata Column,
        ColumnAssignment? StaticAssignment,
        ResolvedFactoryMember? PerRowFactory
    );

    private sealed record PerRowColumnUpdate(
        ColumnMetadata Column,
        ResolvedFactoryMember FactoryMember
    );

    private sealed record DeduplicatedTableUpdates(
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> StaticAssignments,
        IReadOnlyList<PerRowColumnUpdate> PerRowUpdates
    );

    private sealed record TptTableUpdateGroup(
        PhysicalTableTarget Target,
        List<OrderedColumnUpdate> Updates
    );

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

    private sealed record SingleTableUnheldRow(
        string TableOid,
        string Ctid,
        string RecordKey,
        object[] PkValues,
        object?[] OriginalValues
    );

    private sealed record TptUnheldRow(
        string RecordKey,
        object[] PkValues,
        object?[] OriginalValues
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
        string ClassifyLeftJoinClause,
        string LockTargetsList,
        string AnchorExpr,
        ColumnMetadata AnchorColumn,
        string AnonymisedAtExpr,
        string? TenantExpr,
        ColumnMetadata? TenantColumn,
        IReadOnlyList<string> ExcludedPredicates
    );
}
