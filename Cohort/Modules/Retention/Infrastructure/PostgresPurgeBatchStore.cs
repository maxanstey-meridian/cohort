using System.Globalization;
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

internal sealed class PostgresPurgeBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    RetentionStepBatchExecutor stepExecutor
) : IPurgeBatchStore
{
    private const int MaxParametersPerDeleteStatement = 30000;

    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        PurgeEntityWorkItem item,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(item);

        var entity = item.Entity;
        return PostgresBatchSweepEngine.ExecuteEntityAsync(
            dbContextAccessor,
            entity,
            RetentionStrategy.Purge,
            tenantId,
            executeSingleTableAsync: (dbContext, lease, target, tphFilter, scopedTenantId, ct) =>
                ExecuteSingleTableAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOf,
                    item,
                    target,
                    tphFilter,
                    scopedTenantId,
                    ct
                ),
            executeTptAsync: (dbContext, lease, scopedTenantId, ct) =>
                ExecuteTptEntityAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOf,
                    item,
                    scopedTenantId,
                    ct
                ),
            cancellationToken
        );
    }

    private Task<TableSweepTotals> ExecuteSingleTableAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        PurgeEntityWorkItem item,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var asOfUtc = asOf.ToUniversalTime();
        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);
        var qualifiedRunRowsTable = PostgresBatchSweepEngine.QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var pkColsOnP = new string[pkCount];
        for (var i = 0; i < pkCount; i++)
        {
            pkColsOnP[i] = $"p.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName)}";
        }

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var targetBlockingPaths = FilterBlockingPathsForTarget(item.BlockingPaths, target);
        var blockingClause = ForeignKeyBlockingSql.BuildPredicate(
            targetBlockingPaths,
            (schema, table) =>
                string.Equals(schema, target.Schema, StringComparison.Ordinal)
                && string.Equals(table, target.TableName, StringComparison.Ordinal)
                    ? "p"
                    : null
        );
        var hasBlockingCheck = !string.Equals(
            blockingClause.PredicateSql,
            "FALSE",
            StringComparison.Ordinal
        );
        var intermediateLockSqls = hasBlockingCheck
            ? ForeignKeyBlockingSql.BuildIntermediateLockStatements(
                targetBlockingPaths,
                qualifiedTable,
                "lockedTableOids",
                "lockedCtids"
            )
            : [];

        var hasSteps = stepExecutor.HasSteps(entity.EntityType);

        var statement2Sql = hasBlockingCheck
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
                           {activeHoldExists} AS __cohort_is_held,
                           ({blockingClause.PredicateSql}) AS __cohort_is_blocked
                    FROM locked
                    JOIN {qualifiedTable} p
                      ON p.tableoid = locked.row_tableoid
                     AND p.ctid = locked.row_ctid
                ),
                deleted AS (
                    DELETE FROM {qualifiedTable} t
                    USING classified c
                    WHERE t.tableoid = c.row_tableoid
                      AND t.ctid = c.row_ctid
                      AND NOT c.__cohort_is_held
                      AND NOT c.__cohort_is_blocked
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
                    (SELECT COUNT(*) FROM classified WHERE NOT __cohort_is_held AND __cohort_is_blocked)::bigint,
                    (SELECT COUNT(*) FROM logged)::bigint;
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
                    0::bigint,
                    (SELECT COUNT(*) FROM logged)::bigint;
                """;

        var blockedExpr = hasBlockingCheck
            ? $"CASE WHEN c.__cohort_is_held THEN FALSE ELSE ({blockingClause.PredicateSql}) END"
            : "FALSE";

        var classifySql = hasSteps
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
                )
                SELECT
                    c.__cohort_is_held,
                    {blockedExpr} AS __cohort_is_blocked,
                    c.row_tableoid::text,
                    c.row_ctid::text,
                    c.__cohort_record_key,
                    {string.Join(", ", pkColsOnP)}
                FROM classified c
                JOIN {qualifiedTable} p
                  ON p.tableoid = c.row_tableoid
                 AND p.ctid = c.row_ctid;
                """
            : string.Empty;

        var stepDeleteSql = hasSteps
            ? $"""
                WITH targets AS (
                    SELECT u.row_tableoid::oid AS row_tableoid,
                           u.row_ctid::tid AS row_ctid,
                           u.__cohort_record_key
                    FROM unnest(@retiringTableOids, @retiringCtids, @retiringKeys)
                        AS u(row_tableoid, row_ctid, __cohort_record_key)
                ),
                deleted AS (
                    DELETE FROM {qualifiedTable} t
                    USING targets tg
                    WHERE t.tableoid = tg.row_tableoid
                      AND t.ctid = tg.row_ctid
                    RETURNING tg.__cohort_record_key
                ),
                logged AS (
                    INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                    SELECT @runId, @entityId, d.__cohort_record_key
                    FROM deleted d
                    ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                    RETURNING 1
                )
                SELECT
                    COALESCE((SELECT array_agg(d.__cohort_record_key) FROM deleted d), ARRAY[]::text[]),
                    (SELECT COUNT(*) FROM logged)::bigint;
                """
            : string.Empty;

        return PostgresBatchSweepEngine.ExecuteSingleTableAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            target,
            tphFilter,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility: null,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                if (intermediateLockSqls.Count > 0)
                {
                    await ExecuteLockStatementsAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            intermediateLockSqls,
                            s1.LockedTableOids,
                            s1.LockedCtids,
                            ct
                        )
                        .ConfigureAwait(false);
                }

                // Statement 2 runs in its own statement after Statement 1's FOR UPDATE locks (and
                // any multi-hop intermediate locks) are held so READ COMMITTED takes a fresh
                // snapshot and sees any PlaceHold or child write committed before locking.
                if (!hasSteps)
                {
                    await using var deleteCmd = new NpgsqlCommand(
                        statement2Sql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    );
                    PostgresBatchSweepEngine.AddLockedRowArrayParameters(
                        deleteCmd,
                        s1.LockedTableOids,
                        s1.LockedCtids,
                        s1.LockedKeys
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    AddBlockingParameters(deleteCmd, blockingClause.Parameters);

                    await using var reader = await deleteCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        return new BatchMutationResult(
                            Affected: reader.GetInt64(0),
                            Held: reader.GetInt64(1),
                            Blocked: reader.GetInt64(2)
                        );
                    }

                    return new BatchMutationResult(0, 0, 0);
                }

                long held = 0;
                long blocked = 0;
                var retiringTableOids = new List<string>(s1.LockedCtids.Length);
                var retiringCtids = new List<string>(s1.LockedCtids.Length);
                var retiringKeys = new List<string>(s1.LockedCtids.Length);
                var retiringKeyedPkRows = new List<(string RecordKey, object[] PkValues)>(
                    s1.LockedCtids.Length
                );

                await using (
                    var classifyCmd = new NpgsqlCommand(
                        classifySql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    PostgresBatchSweepEngine.AddLockedRowArrayParameters(
                        classifyCmd,
                        s1.LockedTableOids,
                        s1.LockedCtids,
                        s1.LockedKeys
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
                    AddBlockingParameters(classifyCmd, blockingClause.Parameters);

                    await using var reader = await classifyCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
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

                        var recordKey = reader.GetString(4);
                        retiringTableOids.Add(reader.GetString(2));
                        retiringCtids.Add(reader.GetString(3));
                        retiringKeys.Add(recordKey);
                        var rowPkValues = new object[pkCount];
                        for (var i = 0; i < pkCount; i++)
                        {
                            rowPkValues[i] = reader.GetValue(5 + i);
                        }

                        retiringKeyedPkRows.Add((recordKey, rowPkValues));
                    }
                }

                if (retiringTableOids.Count == 0)
                {
                    return new BatchMutationResult(0, held, blocked);
                }

                var loadedEntities = await stepExecutor
                    .LoadEntitiesKeyedAsync(
                        dbContext,
                        unitOfWork,
                        target.ConcreteClrType ?? entity.EntityType,
                        retiringKeyedPkRows,
                        ct
                    )
                    .ConfigureAwait(false);

                string[] confirmedKeys = [];
                await using (
                    var deleteCmd = new NpgsqlCommand(
                        stepDeleteSql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter(
                            "retiringTableOids",
                            NpgsqlDbType.Array | NpgsqlDbType.Text
                        )
                        {
                            Value = retiringTableOids.ToArray(),
                        }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("retiringCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiringCtids.ToArray(),
                        }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("retiringKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiringKeys.ToArray(),
                        }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );

                    await using var reader = await deleteCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        confirmedKeys = reader.GetFieldValue<string[]>(0);
                    }
                }

                if (confirmedKeys.Length > 0 && loadedEntities.Count > 0)
                {
                    var confirmedKeySet = new HashSet<string>(
                        confirmedKeys,
                        StringComparer.Ordinal
                    );
                    var confirmedEntities = PostgresBatchSweepEngine.FilterConfirmedEntities(
                        loadedEntities,
                        confirmedKeySet
                    );
                    if (confirmedEntities.Count > 0)
                    {
                        await stepExecutor
                            .ExecuteStepsAsync(
                                dbContext,
                                unitOfWork,
                                entity.EntityType,
                                confirmedEntities,
                                new RetirementStepContext(
                                    runId,
                                    entity.Category,
                                    RetentionStrategy.Purge,
                                    scopedTenantId,
                                    asOf
                                ),
                                ct
                            )
                            .ConfigureAwait(false);
                    }
                }

                return new BatchMutationResult(confirmedKeys.Length, held, blocked);
            },
            cancellationToken
        );
    }

    private Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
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
            return Task.FromResult(
                PostgresBatchSweepEngine.ZeroCount(entity, RetentionStrategy.Purge, scopedTenantId)
            );
        }

        var asOfUtc = asOf.ToUniversalTime();
        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(entity, hierarchy, scopedTenantId is not null);
        var pkColumns = entity.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var referencedAncestors = new SortedSet<int>();
        var referencedDescendants = new SortedSet<int>();
        var blockingClause = ForeignKeyBlockingSql.BuildPredicate(
            item.BlockingPaths,
            (schema, table) =>
            {
                if (
                    string.Equals(schema, entity.Schema, StringComparison.Ordinal)
                    && string.Equals(table, entity.TableName, StringComparison.Ordinal)
                )
                {
                    return "t";
                }

                for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
                {
                    var anc = hierarchy.AncestorTables[i];
                    if (
                        string.Equals(schema, anc.Schema, StringComparison.Ordinal)
                        && string.Equals(table, anc.TableName, StringComparison.Ordinal)
                    )
                    {
                        referencedAncestors.Add(i);
                        return $"a{i.ToString(CultureInfo.InvariantCulture)}";
                    }
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var desc = hierarchy.OwnedDescendantTables[j];
                    if (
                        string.Equals(schema, desc.Schema, StringComparison.Ordinal)
                        && string.Equals(table, desc.TableName, StringComparison.Ordinal)
                    )
                    {
                        referencedDescendants.Add(j);
                        return $"d{j.ToString(CultureInfo.InvariantCulture)}";
                    }
                }

                return null;
            },
            (schema, table) =>
            {
                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var desc = hierarchy.OwnedDescendantTables[j];
                    if (
                        string.Equals(schema, desc.Schema, StringComparison.Ordinal)
                        && string.Equals(table, desc.TableName, StringComparison.Ordinal)
                    )
                    {
                        var firstPk = CohortHoldGuardSql.QuoteIdentifier(
                            desc.PrimaryKeyColumns[0].ColumnName
                        );
                        return $"d{j.ToString(CultureInfo.InvariantCulture)}.{firstPk}";
                    }
                }

                return null;
            }
        );

        var hasBlockingCheck = !string.Equals(
            blockingClause.PredicateSql,
            "FALSE",
            StringComparison.Ordinal
        );

        var preClassifyLockSqls = new List<string>();
        if (hasBlockingCheck)
        {
            if (referencedDescendants.Count > 0)
            {
                // OwnedDescendantTables is ordered deepest-first for leaf-to-root deletion;
                // pre-classify FOR UPDATE locking must include every intermediate unmarked
                // owned descendant between the owning table and any targeted descendant, and
                // acquire locks root-to-leaf (ascending inheritance depth).
                var descendantsToLock = ExpandOwnedDescendantsToLock(
                    hierarchy,
                    referencedDescendants
                );
                foreach (var descIdx in descendantsToLock.Reverse())
                {
                    var desc = hierarchy.OwnedDescendantTables[descIdx];
                    var descJoin = TptSqlPlanBuilder.BuildTptPkJoin(
                        "d",
                        desc.PrimaryKeyColumns,
                        plan.QuotedPkOnT
                    );
                    preClassifyLockSqls.Add(
                        $"""
                        SELECT 1
                        FROM unnest(@lockedTableOids, @lockedCtids) AS u(row_tableoid, row_ctid)
                        JOIN {plan.QualifiedOwningTable} t
                          ON t.tableoid = u.row_tableoid::oid
                         AND t.ctid = u.row_ctid::tid
                        JOIN {PostgresBatchSweepEngine.QualifyTable(desc.Schema, desc.TableName)} d
                          ON {descJoin}
                        FOR UPDATE OF d;
                        """
                    );
                }
            }

            var quotedPkOnP = new string[pkCount];
            for (var k = 0; k < pkCount; k++)
            {
                quotedPkOnP[k] = $"p.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[k].ColumnName)}";
            }

            var intermediateLockSqls = ForeignKeyBlockingSql.BuildIntermediateLockStatements(
                item.BlockingPaths,
                plan.QualifiedOwningTable,
                "lockedTableOids",
                "lockedCtids",
                (schema, table) =>
                {
                    if (
                        string.Equals(schema, entity.Schema, StringComparison.Ordinal)
                        && string.Equals(table, entity.TableName, StringComparison.Ordinal)
                    )
                    {
                        return ("p", string.Empty);
                    }

                    for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
                    {
                        var anc = hierarchy.AncestorTables[i];
                        if (
                            string.Equals(schema, anc.Schema, StringComparison.Ordinal)
                            && string.Equals(table, anc.TableName, StringComparison.Ordinal)
                        )
                        {
                            var ancJoin = TptSqlPlanBuilder.BuildTptPkJoin(
                                "tgt",
                                anc.PrimaryKeyColumns,
                                quotedPkOnP
                            );
                            return (
                                "tgt",
                                $"JOIN {PostgresBatchSweepEngine.QualifyTable(anc.Schema, anc.TableName)} tgt ON {ancJoin}"
                            );
                        }
                    }

                    for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                    {
                        var desc = hierarchy.OwnedDescendantTables[j];
                        if (
                            string.Equals(schema, desc.Schema, StringComparison.Ordinal)
                            && string.Equals(table, desc.TableName, StringComparison.Ordinal)
                        )
                        {
                            var descJoin = TptSqlPlanBuilder.BuildTptPkJoin(
                                "tgt",
                                desc.PrimaryKeyColumns,
                                quotedPkOnP
                            );
                            return (
                                "tgt",
                                $"JOIN {PostgresBatchSweepEngine.QualifyTable(desc.Schema, desc.TableName)} tgt ON {descJoin}"
                            );
                        }
                    }

                    return null;
                }
            );
            preClassifyLockSqls.AddRange(intermediateLockSqls);
        }

        var extraLeftJoins = new List<string>(
            referencedAncestors.Count + referencedDescendants.Count
        );
        foreach (var ancIdx in referencedAncestors)
        {
            var anc = hierarchy.AncestorTables[ancIdx];
            var alias = $"a{ancIdx.ToString(CultureInfo.InvariantCulture)}";
            var joinCond = TptSqlPlanBuilder.BuildTptPkJoin(
                alias,
                anc.PrimaryKeyColumns,
                plan.QuotedPkOnT
            );
            extraLeftJoins.Add(
                $"LEFT JOIN {PostgresBatchSweepEngine.QualifyTable(anc.Schema, anc.TableName)} {alias} ON {joinCond}"
            );
        }

        foreach (var descIdx in referencedDescendants)
        {
            var desc = hierarchy.OwnedDescendantTables[descIdx];
            var alias = $"d{descIdx.ToString(CultureInfo.InvariantCulture)}";
            var joinCond = TptSqlPlanBuilder.BuildTptPkJoin(
                alias,
                desc.PrimaryKeyColumns,
                plan.QuotedPkOnT
            );
            extraLeftJoins.Add(
                $"LEFT JOIN {PostgresBatchSweepEngine.QualifyTable(desc.Schema, desc.TableName)} {alias} ON {joinCond}"
            );
        }

        var extraLeftJoinsClause =
            extraLeftJoins.Count > 0 ? string.Join("\n", extraLeftJoins) : string.Empty;
        var blockedExpr = hasBlockingCheck
            ? $"CASE WHEN c.__cohort_is_held THEN FALSE ELSE ({blockingClause.PredicateSql}) END"
            : "FALSE";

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
                c.__cohort_record_key,
                {plan.OwningPkOnTList}
            FROM classified c
            LEFT JOIN {plan.QualifiedOwningTable} t
              ON NOT c.__cohort_is_held
             AND t.tableoid = c.row_tableoid
             AND t.ctid = c.row_ctid
            {extraLeftJoinsClause};
            """;

        var owningTarget = new PhysicalTableTarget(
            entity.Schema,
            entity.TableName,
            entity.PrimaryKeyColumns,
            AnchorColumn: null,
            TenantColumn: null
        );
        var descCount = hierarchy.OwnedDescendantTables.Count;
        var totalTables = descCount + 1 + hierarchy.AncestorTables.Count;
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);

        return PostgresBatchSweepEngine.ExecuteTptEntityAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            RetentionStrategy.Purge,
            plan,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility: null,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                if (preClassifyLockSqls.Count > 0)
                {
                    await ExecuteLockStatementsAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            preClassifyLockSqls,
                            s1.LockedTableOids,
                            s1.LockedCtids,
                            ct
                        )
                        .ConfigureAwait(false);
                }

                long held = 0;
                long blocked = 0;
                var unheldRows = new List<TptUnheldRow>(s1.LockedCtids.Length);

                // Statement 2a runs in its own statement after Statement 1's FOR UPDATE locks (and
                // any owned-descendant / intermediate locks) are held so READ COMMITTED takes a
                // fresh snapshot and sees any PlaceHold or child write committed before locking.
                await using (
                    var classifyCmd = new NpgsqlCommand(
                        classifySql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    PostgresBatchSweepEngine.AddLockedRowArrayParameters(
                        classifyCmd,
                        s1.LockedTableOids,
                        s1.LockedCtids,
                        s1.LockedKeys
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
                    AddBlockingParameters(classifyCmd, blockingClause.Parameters);

                    await using var reader = await classifyCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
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

                        if (reader.IsDBNull(3))
                        {
                            continue;
                        }

                        var recordKey = reader.GetString(2);
                        var rowPkValues = new object[pkCount];
                        for (var i = 0; i < pkCount; i++)
                        {
                            rowPkValues[i] = reader.GetValue(3 + i);
                        }

                        unheldRows.Add(new TptUnheldRow(recordKey, rowPkValues));
                    }
                }

                if (unheldRows.Count == 0)
                {
                    return new BatchMutationResult(0, held, blocked);
                }

                IReadOnlyList<LoadedRetentionEntity> loadedEntities = [];
                if (hasSteps)
                {
                    var keyedPkRows = new (string RecordKey, object[] PkValues)[unheldRows.Count];
                    for (var i = 0; i < unheldRows.Count; i++)
                    {
                        keyedPkRows[i] = (unheldRows[i].RecordKey, unheldRows[i].PkValues);
                    }

                    loadedEntities = await stepExecutor
                        .LoadEntitiesKeyedAsync(
                            dbContext,
                            unitOfWork,
                            entity.EntityType,
                            keyedPkRows,
                            ct
                        )
                        .ConfigureAwait(false);
                }

                // Delete sequentially in strict leaf-to-root order inside a savepoint so CASCADE,
                // NO ACTION, RESTRICT TPT foreign keys, and BEFORE DELETE triggers returning NULL
                // all resolve atomically with zero partial-table deletes.
                var confirmedRows = await PostgresBatchSweepEngine
                    .ExecuteMultiTableTptWithSavepointAsync(
                        unitOfWork,
                        totalTables,
                        unheldRows,
                        static row => row.RecordKey,
                        (tableIndex, rows, token) =>
                        {
                            if (tableIndex < descCount)
                            {
                                return DeleteDescendantByPrimaryKeyValuesAsync(
                                    unitOfWork.Connection,
                                    unitOfWork.Transaction,
                                    hierarchy.OwnedDescendantTables[tableIndex],
                                    rows,
                                    token
                                );
                            }

                            var targetTable =
                                tableIndex == descCount
                                    ? owningTarget
                                    : hierarchy.AncestorTables[tableIndex - descCount - 1];

                            return DeleteRequiredByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                targetTable,
                                rows,
                                token
                            );
                        },
                        ct
                    )
                    .ConfigureAwait(false);

                if (confirmedRows.Count > 0)
                {
                    var confirmedKeys = new string[confirmedRows.Count];
                    for (var i = 0; i < confirmedRows.Count; i++)
                    {
                        confirmedKeys[i] = confirmedRows[i].RecordKey;
                    }

                    await PostgresBatchSweepEngine
                        .InsertRetentionRunRowsAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            cohortSchema,
                            runId,
                            entity.EntityId,
                            confirmedKeys,
                            ct
                        )
                        .ConfigureAwait(false);

                    if (hasSteps && loadedEntities.Count > 0)
                    {
                        var confirmedKeySet = new HashSet<string>(
                            confirmedKeys,
                            StringComparer.Ordinal
                        );
                        var confirmedEntities = PostgresBatchSweepEngine.FilterConfirmedEntities(
                            loadedEntities,
                            confirmedKeySet
                        );
                        if (confirmedEntities.Count > 0)
                        {
                            await stepExecutor
                                .ExecuteStepsAsync(
                                    dbContext,
                                    unitOfWork,
                                    entity.EntityType,
                                    confirmedEntities,
                                    new RetirementStepContext(
                                        runId,
                                        entity.Category,
                                        RetentionStrategy.Purge,
                                        scopedTenantId,
                                        asOf
                                    ),
                                    ct
                                )
                                .ConfigureAwait(false);
                        }
                    }
                }

                return new BatchMutationResult(confirmedRows.Count, held, blocked);
            },
            cancellationToken
        );
    }

    private static async Task<HashSet<string>> DeleteDescendantByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<TptUnheldRow> rows,
        CancellationToken cancellationToken
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);

        var valueColAliases = new string[pkCount];
        var joinParts = new string[pkCount];
        for (var c = 0; c < pkCount; c++)
        {
            var alias = $"k{c.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases[c] = alias;
            joinParts[c] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = tg.{alias}";
        }

        var valuesAliasList = string.Join(", ", valueColAliases);
        var whereClause = string.Join(" AND ", joinParts);
        var maxRowsPerChunk = Math.Max(1, MaxParametersPerDeleteStatement / (pkCount + 1));

        var survivingKeys = new HashSet<string>(rows.Count, StringComparer.Ordinal);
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

            // A base-class row may have no row in an owned descendant table; only rows that
            // existed in this descendant table and were suppressed by a BEFORE DELETE trigger
            // returning NULL are excluded from the surviving set.
            cmd.CommandText = $"""
                WITH targets({valuesAliasList}, __cohort_record_key) AS (
                    VALUES {string.Join(", ", rowTuples)}
                ),
                matched AS (
                    SELECT tg.__cohort_record_key
                    FROM targets tg
                    JOIN {qualifiedTable} t ON {whereClause}
                ),
                deleted AS (
                    DELETE FROM {qualifiedTable} t
                    USING targets tg
                    WHERE {whereClause}
                    RETURNING tg.__cohort_record_key
                )
                SELECT
                    tg.__cohort_record_key,
                    EXISTS (SELECT 1 FROM matched m WHERE m.__cohort_record_key = tg.__cohort_record_key),
                    EXISTS (SELECT 1 FROM deleted d WHERE d.__cohort_record_key = tg.__cohort_record_key)
                FROM targets tg;
                """;

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var existed = reader.GetBoolean(1);
                var deleted = reader.GetBoolean(2);
                if (!existed || deleted)
                {
                    survivingKeys.Add(reader.GetString(0));
                }
            }
        }

        return survivingKeys;
    }

    private static async Task<HashSet<string>> DeleteRequiredByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<TptUnheldRow> rows,
        CancellationToken cancellationToken
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);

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
        var maxRowsPerChunk = Math.Max(1, MaxParametersPerDeleteStatement / (pkCount + 1));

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

            cmd.CommandText = $"""
                DELETE FROM {qualifiedTable} t
                USING (VALUES {string.Join(
                    ", ",
                    rowTuples
                )}) AS v({valuesAliasList}, __cohort_record_key)
                WHERE {whereClause}
                RETURNING v.__cohort_record_key;
                """;

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                confirmedKeys.Add(reader.GetString(0));
            }
        }

        return confirmedKeys;
    }

    private static void AddBlockingParameters(
        NpgsqlCommand cmd,
        IReadOnlyList<NpgsqlParameter> parameters
    )
    {
        for (var i = 0; i < parameters.Count; i++)
        {
            cmd.Parameters.Add(parameters[i].Clone());
        }
    }

    private static List<BlockingForeignKeyPath> FilterBlockingPathsForTarget(
        IReadOnlyList<BlockingForeignKeyPath> paths,
        PhysicalTableTarget target
    )
    {
        var filtered = new List<BlockingForeignKeyPath>(paths.Count);
        for (var i = 0; i < paths.Count; i++)
        {
            var path = paths[i];
            if (
                string.Equals(path.TargetSchema, target.Schema, StringComparison.Ordinal)
                && string.Equals(path.TargetTable, target.TableName, StringComparison.Ordinal)
            )
            {
                filtered.Add(path);
            }
        }

        return filtered;
    }

    private static async Task ExecuteLockStatementsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<string> lockSqls,
        string[] lockedTableOids,
        string[] lockedCtids,
        CancellationToken cancellationToken
    )
    {
        for (var i = 0; i < lockSqls.Count; i++)
        {
            await using var cmd = new NpgsqlCommand(lockSqls[i], connection, transaction);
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
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private static SortedSet<int> ExpandOwnedDescendantsToLock(
        TptHierarchyMetadata hierarchy,
        SortedSet<int> referencedDescendants
    )
    {
        var result = new SortedSet<int>(referencedDescendants);
        var queue = new Queue<(string Schema, string Table)>();
        foreach (var idx in referencedDescendants)
        {
            var desc = hierarchy.OwnedDescendantTables[idx];
            queue.Enqueue((desc.Schema, desc.TableName));
        }

        while (queue.Count > 0)
        {
            var (childSchema, childTable) = queue.Dequeue();
            for (var i = 0; i < hierarchy.InheritanceLinks.Count; i++)
            {
                var link = hierarchy.InheritanceLinks[i];
                if (
                    !string.Equals(link.ChildSchema, childSchema, StringComparison.Ordinal)
                    || !string.Equals(link.ChildTable, childTable, StringComparison.Ordinal)
                )
                {
                    continue;
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var candidate = hierarchy.OwnedDescendantTables[j];
                    if (
                        string.Equals(candidate.Schema, link.ParentSchema, StringComparison.Ordinal)
                        && string.Equals(
                            candidate.TableName,
                            link.ParentTable,
                            StringComparison.Ordinal
                        )
                    )
                    {
                        if (result.Add(j))
                        {
                            queue.Enqueue((candidate.Schema, candidate.TableName));
                        }

                        break;
                    }
                }
            }
        }

        return result;
    }
}
