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

        var targetBlockingPaths = FilterBlockingPathsForTarget(item.BlockingPaths, target);
        var blockingClause = ForeignKeyBlockingSql.BuildPredicate(
            targetBlockingPaths,
            (schema, table) =>
                string.Equals(schema, target.Schema, StringComparison.Ordinal)
                && string.Equals(table, target.TableName, StringComparison.Ordinal)
                    ? "t"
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

        var deleteSql = $"""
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
            )
            SELECT COALESCE((SELECT array_agg(d.__cohort_record_key) FROM deleted d), ARRAY[]::text[]);
            """;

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
                var classification = await PostgresBatchSweepEngine
                    .ClassifyLockedRowsAsync(
                        unitOfWork,
                        cohortSchema,
                        entity.EntityId,
                        asOfUtc,
                        s1,
                        holdSqlContract,
                        qualifiedTable,
                        pkColumns: hasSteps ? target.PrimaryKeyColumns : null,
                        blockingPredicateSql: hasBlockingCheck ? blockingClause.PredicateSql : null,
                        blockingParameters: hasBlockingCheck ? blockingClause.Parameters : null,
                        cancellationToken: ct
                    )
                    .ConfigureAwait(false);

                if (classification.EligibleRows.Count == 0)
                {
                    return new BatchMutationResult(
                        0,
                        classification.HeldCount,
                        classification.BlockedCount
                    );
                }

                var loadedEntities = await PostgresBatchSweepEngine
                    .LoadPreMutationStepEntitiesAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        target.ConcreteClrType ?? entity.EntityType,
                        hasSteps,
                        classification.EligibleRows,
                        static row => (row.RecordKey, row.PkValues),
                        ct
                    )
                    .ConfigureAwait(false);

                var count = classification.EligibleRows.Count;
                var retiringTableOids = new string[count];
                var retiringCtids = new string[count];
                var retiringKeys = new string[count];
                for (var i = 0; i < count; i++)
                {
                    var row = classification.EligibleRows[i];
                    retiringTableOids[i] = row.TableOid;
                    retiringCtids[i] = row.Ctid;
                    retiringKeys[i] = row.RecordKey;
                }

                string[] confirmedKeys = [];
                await using (
                    var deleteCmd = new NpgsqlCommand(
                        deleteSql,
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
                            Value = retiringTableOids,
                        }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("retiringCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiringCtids,
                        }
                    );
                    deleteCmd.Parameters.Add(
                        new NpgsqlParameter("retiringKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiringKeys,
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

                await PostgresBatchSweepEngine
                    .LogConfirmedRowsAndExecuteStepsAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        cohortSchema,
                        entity,
                        RetentionStrategy.Purge,
                        runId,
                        scopedTenantId,
                        asOf,
                        confirmedKeys,
                        static key => key,
                        loadedEntities,
                        ct,
                        recordRowKeys: item.RecordRowKeys
                    )
                    .ConfigureAwait(false);

                return new BatchMutationResult(
                    confirmedKeys.Length,
                    classification.HeldCount,
                    classification.BlockedCount
                );
            },
            cancellationToken,
            erasureFilter: item.ErasureFilter,
            timeZone: item.TimeZone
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
        var hierarchy = entity.TptHierarchy
            ?? throw new InvalidOperationException(
                $"Entity '{entity.EntityType.Name}' is missing TPT hierarchy metadata."
            );
        if (entity.Schema is null || entity.TableName is null)
        {
            throw new InvalidOperationException(
                $"Entity '{entity.EntityType.Name}' is missing schema or table metadata."
            );
        }

        var asOfUtc = asOf.ToUniversalTime();
        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(entity, hierarchy, scopedTenantId is not null);

        var referencedAncestors = new SortedSet<int>();
        var referencedDescendants = new SortedSet<int>();
        var blockingClause = ForeignKeyBlockingSql.BuildPredicate(
            item.BlockingPaths,
            (schema, table) =>
            {
                if (
                    !TptSqlPlanBuilder.TryResolveTptTable(
                        entity,
                        hierarchy,
                        schema,
                        table,
                        out var role,
                        out var index,
                        out var alias
                    )
                )
                {
                    return null;
                }

                if (role == TptTableRole.Ancestor)
                {
                    referencedAncestors.Add(index);
                }
                else if (role == TptTableRole.OwnedDescendant)
                {
                    referencedDescendants.Add(index);
                }

                return alias;
            },
            (schema, table) =>
            {
                if (
                    !TptSqlPlanBuilder.TryResolveTptTable(
                        entity,
                        hierarchy,
                        schema,
                        table,
                        out var role,
                        out var index,
                        out var alias
                    )
                    || role != TptTableRole.OwnedDescendant
                )
                {
                    return null;
                }

                var firstPk = CohortHoldGuardSql.QuoteIdentifier(
                    hierarchy.OwnedDescendantTables[index].PrimaryKeyColumns[0].ColumnName
                );
                return $"{alias}.{firstPk}";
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
                var descendantsToLock = TptSqlPlanBuilder.ExpandOwnedDescendantsToLock(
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

            var intermediateLockSqls = ForeignKeyBlockingSql.BuildIntermediateLockStatements(
                item.BlockingPaths,
                plan.QualifiedOwningTable,
                "lockedTableOids",
                "lockedCtids",
                (schema, table) =>
                    TptSqlPlanBuilder.ResolveTptTargetBinding(
                        entity,
                        entity.Schema,
                        entity.TableName,
                        schema,
                        table
                    )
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
            extraLeftJoins.Count > 0 ? string.Join("\n", extraLeftJoins) : null;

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
            hierarchy,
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

                // Statement 2a runs in its own statement after Statement 1's FOR UPDATE locks (and
                // any owned-descendant / intermediate locks) are held so READ COMMITTED takes a
                // fresh snapshot and sees any PlaceHold or child write committed before locking.
                var classification = await PostgresBatchSweepEngine
                    .ClassifyLockedRowsAsync(
                        unitOfWork,
                        cohortSchema,
                        entity.EntityId,
                        asOfUtc,
                        s1,
                        holdSqlContract,
                        plan.QualifiedOwningTable,
                        pkColumns: entity.PrimaryKeyColumns,
                        blockingPredicateSql: hasBlockingCheck ? blockingClause.PredicateSql : null,
                        blockingParameters: hasBlockingCheck ? blockingClause.Parameters : null,
                        extraLeftJoinsClause: extraLeftJoinsClause,
                        cancellationToken: ct
                    )
                    .ConfigureAwait(false);

                if (classification.EligibleRows.Count == 0)
                {
                    return new BatchMutationResult(
                        0,
                        classification.HeldCount,
                        classification.BlockedCount
                    );
                }

                var loadedEntities = await PostgresBatchSweepEngine
                    .LoadPreMutationStepEntitiesAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        entity.EntityType,
                        hasSteps,
                        classification.EligibleRows,
                        static row => (row.RecordKey, row.PkValues),
                        ct
                    )
                    .ConfigureAwait(false);

                // Delete sequentially in strict leaf-to-root order inside a savepoint so CASCADE,
                // NO ACTION, RESTRICT TPT foreign keys, and BEFORE DELETE triggers returning NULL
                // all resolve atomically with zero partial-table deletes.
                var confirmedRows = await PostgresBatchSweepEngine
                    .ExecuteMultiTableTptWithSavepointAsync(
                        unitOfWork,
                        totalTables,
                        classification.EligibleRows,
                        static row => row.RecordKey,
                        (tableIndex, rows, token) =>
                        {
                            if (tableIndex < descCount)
                            {
                                // A base-class row may have no row in an owned descendant table;
                                // only rows that existed in this descendant table and were
                                // suppressed by a BEFORE DELETE trigger returning NULL are
                                // excluded from the surviving set.
                                return PostgresBatchSweepEngine.ExecuteChunkedPrimaryKeyValuesMutationAsync(
                                    unitOfWork.Connection,
                                    unitOfWork.Transaction,
                                    hierarchy.OwnedDescendantTables[tableIndex],
                                    rows,
                                    valuesTableAlias: "tg",
                                    buildChunkSql: static (
                                        qualifiedTable,
                                        valuesTuples,
                                        valuesAliasList,
                                        whereClause
                                    ) => $"""
                                        WITH targets({valuesAliasList}, __cohort_record_key) AS (
                                            VALUES {valuesTuples}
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
                                        """,
                                    extraParameters: null,
                                    readConfirmedKey: static reader =>
                                    {
                                        var existed = reader.GetBoolean(1);
                                        var deleted = reader.GetBoolean(2);
                                        return !existed || deleted ? reader.GetString(0) : null;
                                    },
                                    token
                                );
                            }

                            var targetTable =
                                tableIndex == descCount
                                    ? owningTarget
                                    : hierarchy.AncestorTables[tableIndex - descCount - 1];

                            return PostgresBatchSweepEngine.ExecuteChunkedPrimaryKeyValuesMutationAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                targetTable,
                                rows,
                                valuesTableAlias: "v",
                                buildChunkSql: static (
                                    qualifiedTable,
                                    valuesTuples,
                                    valuesAliasList,
                                    whereClause
                                ) => $"""
                                    DELETE FROM {qualifiedTable} t
                                    USING (VALUES {valuesTuples}) AS v({valuesAliasList}, __cohort_record_key)
                                    WHERE {whereClause}
                                    RETURNING v.__cohort_record_key;
                                    """,
                                extraParameters: null,
                                readConfirmedKey: null,
                                token
                            );
                        },
                        ct
                    )
                    .ConfigureAwait(false);

                await PostgresBatchSweepEngine
                    .LogConfirmedRowsAndExecuteStepsAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        cohortSchema,
                        entity,
                        RetentionStrategy.Purge,
                        runId,
                        scopedTenantId,
                        asOf,
                        confirmedRows,
                        static row => row.RecordKey,
                        loadedEntities,
                        ct,
                        recordRowKeys: item.RecordRowKeys
                    )
                    .ConfigureAwait(false);

                return new BatchMutationResult(
                    confirmedRows.Count,
                    classification.HeldCount,
                    classification.BlockedCount
                );
            },
            cancellationToken,
            erasureFilter: item.ErasureFilter,
            timeZone: item.TimeZone
        );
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
}
