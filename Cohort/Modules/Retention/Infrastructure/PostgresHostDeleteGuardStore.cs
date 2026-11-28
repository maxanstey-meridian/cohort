using System.Globalization;
using System.Text;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresHostDeleteGuardStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract
) : IHostDeleteGuardStore
{
    public async Task<HostDeleteOutcome> ExecuteAsync(
        string cohortSchema,
        DateTimeOffset asOfUtc,
        IReadOnlyList<HostDeleteTargetRow> targets,
        Func<CancellationToken, Task> deleteAction,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(targets);
        ArgumentNullException.ThrowIfNull(deleteAction);

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);
        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        var orderedTargets = OrderTargetsDeterministically(targets);

        // Statement 1: lock target rows, any referenced TPT owned descendant tables, and all
        // cascade-reachable rows with FOR UPDATE before checking holds and LegalMin in a fresh
        // READ COMMITTED snapshot.
        var (lockedTargets, tenantMismatch) = await LockTargetRowsAsync(
                unitOfWork,
                orderedTargets,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (tenantMismatch)
        {
            await unitOfWork.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return HostDeleteOutcome.Protected;
        }

        await LockTptOwnedDescendantsAsync(unitOfWork, lockedTargets, cancellationToken)
            .ConfigureAwait(false);

        await LockCascadeReachableRowsAsync(unitOfWork, lockedTargets, cancellationToken)
            .ConfigureAwait(false);

        // Statement 2: evaluate active holds and positive LegalMin in a fresh READ COMMITTED
        // snapshot now that every target and cascade-reachable row is locked.
        var isProtected = await IsAnyLockedTargetOrDescendantProtectedAsync(
                unitOfWork,
                cohortSchema,
                asOfUtc,
                lockedTargets,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (isProtected)
        {
            await unitOfWork.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return HostDeleteOutcome.Protected;
        }

        var caughtHoldGuard = false;
        await using (
            var _ = await DbContextTransactionEnlistment
                .EnlistAsync(
                    dbContext,
                    unitOfWork,
                    disableAutoTransactionForRawCallerTx: true,
                    cancellationToken
                )
                .ConfigureAwait(false)
        )
        {
            try
            {
                await deleteAction(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsHoldGuardException(ex))
            {
                caughtHoldGuard = true;
            }
        }

        if (caughtHoldGuard)
        {
            await unitOfWork.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            return HostDeleteOutcome.Protected;
        }

        await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
        return HostDeleteOutcome.Executed;
    }

    private static List<HostDeleteTargetRow> OrderTargetsDeterministically(
        IReadOnlyList<HostDeleteTargetRow> targets
    )
    {
        List<HostDeleteTargetRow> ordered = [.. targets];
        ordered.Sort(CompareTargets);
        return ordered;
    }

    private static int CompareTargets(HostDeleteTargetRow left, HostDeleteTargetRow right)
    {
        var cmp = StringComparer.Ordinal.Compare(
            left.Entity.EntityId.ToString("D", CultureInfo.InvariantCulture),
            right.Entity.EntityId.ToString("D", CultureInfo.InvariantCulture)
        );
        if (cmp != 0)
        {
            return cmp;
        }

        var minCount = Math.Min(left.Row.KeyValues.Count, right.Row.KeyValues.Count);
        for (var i = 0; i < minCount; i++)
        {
            var leftKey = FormatKeyValueForSort(left.Row.KeyValues[i]);
            var rightKey = FormatKeyValueForSort(right.Row.KeyValues[i]);
            cmp = StringComparer.Ordinal.Compare(leftKey, rightKey);
            if (cmp != 0)
            {
                return cmp;
            }
        }

        return left.Row.KeyValues.Count.CompareTo(right.Row.KeyValues.Count);
    }

    private static string FormatKeyValueForSort(object? value) =>
        value switch
        {
            null => string.Empty,
            Guid guid => guid.ToString("D", CultureInfo.InvariantCulture),
            DateTimeOffset dto => dto.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            DateTime dt => dt.ToString("O", CultureInfo.InvariantCulture),
            DateOnly d => d.ToString("O", CultureInfo.InvariantCulture),
            byte[] bytes => Convert.ToHexString(bytes),
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? string.Empty,
        };

    private static async Task<(
        List<LockedTargetRow> LockedTargets,
        bool TenantMismatch
    )> LockTargetRowsAsync(
        PostgresUnitOfWork unitOfWork,
        List<HostDeleteTargetRow> orderedTargets,
        CancellationToken cancellationToken
    )
    {
        var locked = new List<LockedTargetRow>(orderedTargets.Count);

        for (var i = 0; i < orderedTargets.Count; i++)
        {
            var target = orderedTargets[i];
            if (HasNullKeyValue(target.Row.KeyValues))
            {
                continue;
            }

            var outcome = await TryLockTargetAsync(unitOfWork, target, locked, cancellationToken)
                .ConfigureAwait(false);
            if (outcome == TargetLockOutcome.TenantMismatch)
            {
                return (locked, true);
            }

            if (
                outcome == TargetLockOutcome.NotFound
                && target.FallbackSubtypeTargets is { Count: > 0 } fallbacks
            )
            {
                for (var f = 0; f < fallbacks.Count; f++)
                {
                    var fallbackOutcome = await TryLockTargetAsync(
                            unitOfWork,
                            fallbacks[f],
                            locked,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (fallbackOutcome == TargetLockOutcome.TenantMismatch)
                    {
                        return (locked, true);
                    }

                    if (fallbackOutcome == TargetLockOutcome.Locked)
                    {
                        break;
                    }
                }
            }
        }

        return (locked, false);
    }

    private static async Task<TargetLockOutcome> TryLockTargetAsync(
        PostgresUnitOfWork unitOfWork,
        HostDeleteTargetRow target,
        List<LockedTargetRow> locked,
        CancellationToken cancellationToken
    )
    {
        var entity = target.Entity;
        var isTenanted =
            !entity.IsTenantless
            && entity.TenantColumn is not null
            && target.Row.TenantId is not null;

        switch (entity.MappingKind)
        {
            case EntityMappingKind.Tpc:
                var lockedAny = false;
                for (var t = 0; t < entity.PhysicalTables.Count; t++)
                {
                    var physicalTarget = entity.PhysicalTables[t];
                    var (outcome, lockedRow) = await LockSingleTableTargetRowAsync(
                            unitOfWork,
                            target,
                            physicalTarget,
                            tphFilter: null,
                            isTenanted,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (outcome == TargetLockOutcome.TenantMismatch)
                    {
                        return TargetLockOutcome.TenantMismatch;
                    }

                    if (lockedRow is not null)
                    {
                        locked.Add(lockedRow);
                        lockedAny = true;
                    }
                }

                return lockedAny ? TargetLockOutcome.Locked : TargetLockOutcome.NotFound;

            case EntityMappingKind.Tpt:
                var (tptOutcome, tptLocked) = await LockTptTargetRowAsync(
                        unitOfWork,
                        target,
                        isTenanted,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (tptLocked is not null)
                {
                    locked.Add(tptLocked);
                }

                return tptOutcome;

            default:
                if (entity.PhysicalTables.Count == 0)
                {
                    return TargetLockOutcome.NotFound;
                }

                var singleTarget = entity.PhysicalTables[0];
                var tphFilter =
                    entity.MappingKind == EntityMappingKind.Tph ? entity.TphFilter : null;
                var (singleOutcome, singleLocked) = await LockSingleTableTargetRowAsync(
                        unitOfWork,
                        target,
                        singleTarget,
                        tphFilter,
                        isTenanted,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (singleLocked is not null)
                {
                    locked.Add(singleLocked);
                }

                return singleOutcome;
        }
    }

    private static async Task<(
        TargetLockOutcome Outcome,
        LockedTargetRow? LockedRow
    )> LockSingleTableTargetRowAsync(
        PostgresUnitOfWork unitOfWork,
        HostDeleteTargetRow target,
        PhysicalTableTarget physicalTarget,
        TphFilterMetadata? tphFilter,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        if (
            tphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return (TargetLockOutcome.NotFound, null);
        }

        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(
            physicalTarget.Schema,
            physicalTarget.TableName
        );
        var pkColumns = physicalTarget.PrimaryKeyColumns;
        var tenantColumn = isTenanted
            ? physicalTarget.TenantColumn ?? target.Entity.TenantColumn
            : null;

        var predicates = new List<string>(pkColumns.Count + 1);
        for (var i = 0; i < pkColumns.Count; i++)
        {
            var quotedCol = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            predicates.Add($"t.{quotedCol} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (tphFilter is { MatchesAllRows: false } activeFilter)
        {
            predicates.Add(
                PostgresBatchSweepEngine.BuildTphDiscriminatorPredicate(
                    activeFilter,
                    aliasPrefix: "t"
                )
            );
        }

        var selectColumns = tenantColumn is not null
            ? $"t.tableoid::text, t.ctid::text, t.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}"
            : "t.tableoid::text, t.ctid::text";

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT {selectColumns}
            FROM {qualifiedTable} t
            WHERE {string.Join(" AND ", predicates)}
            FOR UPDATE OF t;
            """,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );

        for (var i = 0; i < pkColumns.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    pkColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    target.Row.KeyValues[i]
                )
            );
        }

        PostgresBatchSweepEngine.AddTphDiscriminatorParameters(cmd, tphFilter);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return (TargetLockOutcome.NotFound, null);
        }

        if (tenantColumn is not null)
        {
            var rawTenant = reader.IsDBNull(2) ? null : reader.GetValue(2);
            var rowTenantId = TryConvertProviderTenantId(tenantColumn, rawTenant);
            if (rowTenantId != target.Row.TenantId)
            {
                return (TargetLockOutcome.TenantMismatch, null);
            }
        }

        return (
            TargetLockOutcome.Locked,
            new LockedTargetRow(
                target,
                physicalTarget,
                reader.GetString(0),
                reader.GetString(1),
                TptPlan: null
            )
        );
    }

    private static async Task<(
        TargetLockOutcome Outcome,
        LockedTargetRow? LockedRow
    )> LockTptTargetRowAsync(
        PostgresUnitOfWork unitOfWork,
        HostDeleteTargetRow target,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        var entity = target.Entity;
        if (
            entity.TptHierarchy is not { } hierarchy
            || entity.Schema is null
            || entity.TableName is null
        )
        {
            return (TargetLockOutcome.NotFound, null);
        }

        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(
            entity,
            hierarchy,
            isTenanted: isTenanted || target.ResolveTenantLegalMinCutoff is not null
        );
        var pkColumns = entity.PrimaryKeyColumns;

        var predicates = new List<string>(pkColumns.Count + plan.ExcludedPredicates.Count);
        for (var i = 0; i < pkColumns.Count; i++)
        {
            predicates.Add(
                $"{plan.QuotedPkOnT[i]} = @pk{i.ToString(CultureInfo.InvariantCulture)}"
            );
        }

        predicates.AddRange(plan.ExcludedPredicates);

        var checkTenant =
            isTenanted && plan.TenantExpr is not null && plan.TenantColumn is not null;
        var selectColumns = checkTenant
            ? $"t.tableoid::text, t.ctid::text, {plan.TenantExpr}"
            : "t.tableoid::text, t.ctid::text";

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT {selectColumns}
            FROM {plan.QualifiedOwningTable} t
            {plan.AncestorJoinClause}
            WHERE {string.Join(" AND ", predicates)}
            FOR UPDATE OF {plan.LockTargetsList};
            """,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );

        for (var i = 0; i < pkColumns.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    pkColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    target.Row.KeyValues[i]
                )
            );
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return (TargetLockOutcome.NotFound, null);
        }

        if (checkTenant)
        {
            var rawTenant = reader.IsDBNull(2) ? null : reader.GetValue(2);
            var rowTenantId = TryConvertProviderTenantId(plan.TenantColumn!, rawTenant);
            if (rowTenantId != target.Row.TenantId)
            {
                return (TargetLockOutcome.TenantMismatch, null);
            }
        }

        var owningPhysical = ResolveOwningPhysicalTable(entity);
        return (
            TargetLockOutcome.Locked,
            new LockedTargetRow(
                target,
                owningPhysical,
                reader.GetString(0),
                reader.GetString(1),
                plan
            )
        );
    }

    private static async Task LockTptOwnedDescendantsAsync(
        PostgresUnitOfWork unitOfWork,
        List<LockedTargetRow> lockedTargets,
        CancellationToken cancellationToken
    )
    {
        for (var i = 0; i < lockedTargets.Count; i++)
        {
            var locked = lockedTargets[i];
            if (
                locked.TptPlan is not { } plan
                || locked.Target.Entity.TptHierarchy
                    is not { OwnedDescendantTables.Count: > 0 } hierarchy
                || locked.Target.CascadeGraphs.Count == 0
            )
            {
                continue;
            }

            var referencedDescendants = new SortedSet<int>();
            var cascadeGraphs = locked.Target.CascadeGraphs;
            for (var c = 0; c < cascadeGraphs.Count; c++)
            {
                var graph = cascadeGraphs[c];
                if (graph.Edges.Count == 0 || !HasActiveDescendant(graph))
                {
                    continue;
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var owned = hierarchy.OwnedDescendantTables[j];
                    if ((graph.TargetSchema, graph.TargetTable) == (owned.Schema, owned.TableName))
                    {
                        referencedDescendants.Add(j);
                        break;
                    }
                }
            }

            if (referencedDescendants.Count == 0)
            {
                continue;
            }

            // OwnedDescendantTables is ordered deepest-first for leaf-to-root deletion; lock
            // every referenced owned descendant and any intermediate owned descendant between
            // the owning table and that descendant root-to-leaf (ascending inheritance depth).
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
                await using var cmd = new NpgsqlCommand(
                    $"""
                    SELECT 1
                    FROM {plan.QualifiedOwningTable} t
                    JOIN {PostgresBatchSweepEngine.QualifyTable(desc.Schema, desc.TableName)} d
                      ON {descJoin}
                    WHERE t.tableoid = @tableOid::oid
                      AND t.ctid = @ctid::tid
                    FOR UPDATE OF d;
                    """,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                );
                cmd.Parameters.Add(
                    new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = locked.TableOid }
                );
                cmd.Parameters.Add(
                    new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = locked.Ctid }
                );
                await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static async Task LockCascadeReachableRowsAsync(
        PostgresUnitOfWork unitOfWork,
        List<LockedTargetRow> lockedTargets,
        CancellationToken cancellationToken
    )
    {
        for (var i = 0; i < lockedTargets.Count; i++)
        {
            var locked = lockedTargets[i];
            var cascadeGraphs = locked.Target.CascadeGraphs;
            if (cascadeGraphs.Count == 0)
            {
                continue;
            }

            var qualifiedOwning = PostgresBatchSweepEngine.QualifyTable(
                locked.PhysicalTarget.Schema,
                locked.PhysicalTarget.TableName
            );

            for (var c = 0; c < cascadeGraphs.Count; c++)
            {
                var graph = cascadeGraphs[c];
                if (graph.Edges.Count == 0 || !HasActiveDescendant(graph))
                {
                    continue;
                }

                var binding = TptSqlPlanBuilder.ResolveTptTargetBinding(
                    locked.Target.Entity,
                    locked.PhysicalTarget.Schema,
                    locked.PhysicalTarget.TableName,
                    graph.TargetSchema,
                    graph.TargetTable
                );
                if (binding is not { } targetBinding)
                {
                    continue;
                }

                await LockCascadeGraphAsync(
                        unitOfWork,
                        qualifiedOwning,
                        locked.TableOid,
                        locked.Ctid,
                        targetBinding,
                        graph,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
        }
    }

    private static async Task LockCascadeGraphAsync(
        PostgresUnitOfWork unitOfWork,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeGraphTarget graph,
        CancellationToken cancellationToken
    )
    {
        var cteSql = BuildCascadeGraphCte(qualifiedOwning, targetBinding, graph);
        var findSql =
            $"{cteSql}\nSELECT DISTINCT node_id, row_tableoid::text, row_ctid::text FROM cascade_walk WHERE NOT is_seed;";

        // Loop find + lock until a fresh READ COMMITTED snapshot after locking discovers zero new
        // unlocked tuples. This closes both READ COMMITTED races on recursive cascades:
        // 1) a concurrent UPDATE moving a discovered tuple's ctid causes EvalPlanQual to skip it
        //    on the first pass (it is not added to lockedTuples, so the next pass locks its new
        //    ctid);
        // 2) a concurrent INSERT attaching a child under a not-yet-locked descendant is discovered
        //    and locked on the following pass once its parent is pinned FOR UPDATE.
        var lockedTuples = new HashSet<(int NodeId, string TableOid, string Ctid)>();
        var pendingByNode = new SortedDictionary<int, (List<string> Oids, List<string> Ctids)>();

        while (true)
        {
            pendingByNode.Clear();

            await using (
                var findCmd = new NpgsqlCommand(
                    findSql,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                )
            )
            {
                findCmd.Parameters.Add(
                    new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = tableOid }
                );
                findCmd.Parameters.Add(
                    new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = ctid }
                );

                await using var reader = await findCmd
                    .ExecuteReaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var nodeId = reader.GetInt32(0);
                    var rowOid = reader.GetString(1);
                    var rowCtid = reader.GetString(2);
                    if (lockedTuples.Contains((nodeId, rowOid, rowCtid)))
                    {
                        continue;
                    }

                    if (!pendingByNode.TryGetValue(nodeId, out var lists))
                    {
                        lists = ([], []);
                        pendingByNode[nodeId] = lists;
                    }

                    lists.Oids.Add(rowOid);
                    lists.Ctids.Add(rowCtid);
                }
            }

            if (pendingByNode.Count == 0)
            {
                break;
            }

            foreach (var (nodeId, (oids, ctids)) in pendingByNode)
            {
                var (nodeSchema, nodeTable) = graph.Nodes[nodeId];
                var qualifiedNode = PostgresBatchSweepEngine.QualifyTable(nodeSchema, nodeTable);
                var lockNodeSql = BuildLockTuplesSql(qualifiedNode);

                await using var lockCmd = new NpgsqlCommand(
                    lockNodeSql,
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                );
                lockCmd.Parameters.Add(
                    new NpgsqlParameter("rowOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                    {
                        Value = oids.ToArray(),
                    }
                );
                lockCmd.Parameters.Add(
                    new NpgsqlParameter("rowCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                    {
                        Value = ctids.ToArray(),
                    }
                );

                await using var lockReader = await lockCmd
                    .ExecuteReaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                while (await lockReader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    lockedTuples.Add((nodeId, lockReader.GetString(0), lockReader.GetString(1)));
                }
            }
        }

        if (lockedTuples.Count == 0)
        {
            return;
        }

        for (var d = 0; d < graph.Descendants.Count; d++)
        {
            var descendant = graph.Descendants[d];
            if (
                descendant.DescendantEntity
                is not { MappingKind: EntityMappingKind.Tpt, TptHierarchy: not null } tpt
            )
            {
                continue;
            }

            var leafTuples = new List<(string TableOid, string Ctid)>();
            foreach (var (nodeId, lockedOid, lockedCtid) in lockedTuples)
            {
                if (nodeId == descendant.NodeId)
                {
                    leafTuples.Add((lockedOid, lockedCtid));
                }
            }

            if (leafTuples.Count == 0)
            {
                continue;
            }

            var (leafSchema, leafTable) = graph.Nodes[descendant.NodeId];
            var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(leafSchema, leafTable);
            await LockTptDescendantAncestorsAsync(
                    unitOfWork,
                    qualifiedLeaf,
                    leafSchema,
                    leafTable,
                    tpt,
                    leafTuples,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    private static string BuildLockTuplesSql(string qualifiedTable) => $"""
        SELECT lock_t.tableoid::text, lock_t.ctid::text
        FROM unnest(@rowOids, @rowCtids) AS u(row_tableoid, row_ctid)
        JOIN {qualifiedTable} lock_t
          ON lock_t.tableoid = u.row_tableoid::oid
         AND lock_t.ctid = u.row_ctid::tid
        ORDER BY lock_t.tableoid, lock_t.ctid
        FOR UPDATE OF lock_t;
        """;

    private static async Task LockTptDescendantAncestorsAsync(
        PostgresUnitOfWork unitOfWork,
        string qualifiedLeaf,
        string leafSchema,
        string leafTable,
        RetainedEntityMetadata tptDescendant,
        List<(string TableOid, string Ctid)> lockedTuples,
        CancellationToken cancellationToken
    )
    {
        var tptLockSql = new StringBuilder();
        tptLockSql.Append(
            "SELECT 1 FROM unnest(@rowOids, @rowCtids) AS u(row_tableoid, row_ctid) JOIN "
        );
        tptLockSql.Append(qualifiedLeaf);
        tptLockSql.Append(
            " lock_t ON lock_t.tableoid = u.row_tableoid::oid AND lock_t.ctid = u.row_ctid::tid"
        );

        var tptLockTargets = new List<string>();
        AppendTptDescendantLockJoins(
            tptLockSql,
            "lock_t",
            leafSchema,
            leafTable,
            tptDescendant,
            tptLockTargets
        );

        if (tptLockTargets.Count == 0)
        {
            return;
        }

        tptLockSql.Append(" ORDER BY lock_t.tableoid, lock_t.ctid FOR UPDATE OF ");
        tptLockSql.Append(string.Join(", ", tptLockTargets));
        tptLockSql.Append(';');

        var allLockedOids = new string[lockedTuples.Count];
        var allLockedCtids = new string[lockedTuples.Count];
        var idx = 0;
        foreach (var (lockedOid, lockedCtid) in lockedTuples)
        {
            allLockedOids[idx] = lockedOid;
            allLockedCtids[idx] = lockedCtid;
            idx++;
        }

        await using var tptLockCmd = new NpgsqlCommand(
            tptLockSql.ToString(),
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        tptLockCmd.Parameters.Add(
            new NpgsqlParameter("rowOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = allLockedOids,
            }
        );
        tptLockCmd.Parameters.Add(
            new NpgsqlParameter("rowCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = allLockedCtids,
            }
        );
        await tptLockCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> IsAnyLockedTargetOrDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        List<LockedTargetRow> lockedTargets,
        CancellationToken cancellationToken
    )
    {
        for (var i = 0; i < lockedTargets.Count; i++)
        {
            var locked = lockedTargets[i];

            if (
                await IsLockedTargetRowProtectedAsync(
                        unitOfWork,
                        cohortSchema,
                        asOfUtc,
                        locked,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
            {
                return true;
            }

            if (
                await IsAnyCascadeDescendantProtectedAsync(
                        unitOfWork,
                        cohortSchema,
                        asOfUtc,
                        locked,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
            {
                return true;
            }
        }

        return false;
    }

    private async Task<bool> IsLockedTargetRowProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        LockedTargetRow locked,
        CancellationToken cancellationToken
    )
    {
        var entity = locked.Target.Entity;
        string qualifiedFrom;
        string extraJoinClause;
        string[] quotedPkOnT;
        ColumnMetadata anchorColumn;
        string anchorExpr;
        ColumnMetadata? tenantColumn;
        string? tenantExpr;

        if (locked.TptPlan is { } plan)
        {
            qualifiedFrom = plan.QualifiedOwningTable;
            extraJoinClause = plan.AncestorJoinClause;
            quotedPkOnT = plan.QuotedPkOnT;
            anchorColumn = plan.AnchorColumn;
            anchorExpr = plan.AnchorExpr;
            tenantColumn = plan.TenantColumn;
            tenantExpr = plan.TenantExpr;
        }
        else
        {
            var physical = locked.PhysicalTarget;
            qualifiedFrom = PostgresBatchSweepEngine.QualifyTable(
                physical.Schema,
                physical.TableName
            );
            extraJoinClause = string.Empty;
            quotedPkOnT = new string[physical.PrimaryKeyColumns.Count];
            for (var i = 0; i < physical.PrimaryKeyColumns.Count; i++)
            {
                quotedPkOnT[i] =
                    $"t.{CohortHoldGuardSql.QuoteIdentifier(physical.PrimaryKeyColumns[i].ColumnName)}";
            }

            anchorColumn = physical.AnchorColumn ?? entity.AnchorColumn;
            anchorExpr = $"t.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";
            tenantColumn = physical.TenantColumn ?? entity.TenantColumn;
            tenantExpr = tenantColumn is not null
                ? $"t.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}"
                : null;
        }

        var legalMinCutoff = locked.Target.LegalMinCutoff;
        if (
            locked.Target.ResolveTenantLegalMinCutoff is { } resolveTargetTenantCutoff
            && tenantColumn is not null
            && tenantExpr is not null
        )
        {
            await using var tenantCmd = new NpgsqlCommand(
                $"""
                SELECT {tenantExpr}
                FROM {qualifiedFrom} t
                {extraJoinClause}
                WHERE t.tableoid = @tableOid::oid
                  AND t.ctid = @ctid::tid;
                """,
                unitOfWork.Connection,
                unitOfWork.Transaction
            );
            tenantCmd.Parameters.Add(
                new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = locked.TableOid }
            );
            tenantCmd.Parameters.Add(
                new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = locked.Ctid }
            );

            var rawTenant = await tenantCmd
                .ExecuteScalarAsync(cancellationToken)
                .ConfigureAwait(false);
            var rowTenantId = TryConvertProviderTenantId(tenantColumn, rawTenant);
            legalMinCutoff = await resolveTargetTenantCutoff(rowTenantId, cancellationToken)
                .ConfigureAwait(false);
        }

        var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkOnT);
        var activeHoldPredicate = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            keyTextExpr,
            "asOf"
        );
        var protectionPredicate = legalMinCutoff is not null
            ? $"({activeHoldPredicate}) OR ({anchorExpr} IS NOT NULL AND {anchorExpr} > @legalMinCutoff)"
            : activeHoldPredicate;

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT EXISTS (
                SELECT 1
                FROM {qualifiedFrom} t
                {extraJoinClause}
                WHERE t.tableoid = @tableOid::oid
                  AND t.ctid = @ctid::tid
                  AND ({protectionPredicate})
            );
            """,
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = locked.TableOid }
        );
        cmd.Parameters.Add(new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = locked.Ctid });
        cmd.Parameters.Add(
            new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entity.EntityId }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
        );
        if (legalMinCutoff is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    anchorColumn,
                    legalMinCutoff.CutoffUtc,
                    legalMinCutoff.CutoffDate,
                    "legalMinCutoff"
                )
            );
        }

        return await ExecuteExistsAsync(cmd, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> IsAnyCascadeDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        LockedTargetRow locked,
        CancellationToken cancellationToken
    )
    {
        var cascadeGraphs = locked.Target.CascadeGraphs;
        if (cascadeGraphs.Count == 0)
        {
            return false;
        }

        var qualifiedOwning = PostgresBatchSweepEngine.QualifyTable(
            locked.PhysicalTarget.Schema,
            locked.PhysicalTarget.TableName
        );

        for (var i = 0; i < cascadeGraphs.Count; i++)
        {
            var graph = cascadeGraphs[i];
            if (graph.Edges.Count == 0 || !HasActiveDescendant(graph))
            {
                continue;
            }

            var binding = TptSqlPlanBuilder.ResolveTptTargetBinding(
                locked.Target.Entity,
                locked.PhysicalTarget.Schema,
                locked.PhysicalTarget.TableName,
                graph.TargetSchema,
                graph.TargetTable
            );
            if (binding is not { } targetBinding)
            {
                continue;
            }

            var cteSql = BuildCascadeGraphCte(qualifiedOwning, targetBinding, graph);

            for (var d = 0; d < graph.Descendants.Count; d++)
            {
                var descendant = graph.Descendants[d];
                if (IsEmptyTphEntity(descendant.DescendantEntity))
                {
                    continue;
                }

                var (leafSchema, leafTable) = graph.Nodes[descendant.NodeId];
                var isTptOwningLeaf = IsTptOwningLeaf(
                    descendant.DescendantEntity,
                    leafSchema,
                    leafTable
                );
                var leafAlias = isTptOwningLeaf ? "t" : "leaf";
                var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(leafSchema, leafTable);
                var fromAndJoins =
                    $"cascade_walk leaf_ref JOIN {qualifiedLeaf} {leafAlias} ON {leafAlias}.tableoid = leaf_ref.row_tableoid AND {leafAlias}.ctid = leaf_ref.row_ctid";
                var baseWhere =
                    $"leaf_ref.node_id = {descendant.NodeId.ToString(CultureInfo.InvariantCulture)} AND NOT leaf_ref.is_seed";

                var protectedFound = await ExecuteDescendantProtectionCheckAsync(
                        unitOfWork,
                        cohortSchema,
                        asOfUtc,
                        locked.TableOid,
                        locked.Ctid,
                        descendant,
                        leafSchema,
                        leafTable,
                        cteSql,
                        fromAndJoins,
                        baseWhere,
                        leafAlias,
                        isTptOwningLeaf,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (protectedFound)
                {
                    return true;
                }
            }
        }

        return false;
    }

    private async Task<bool> ExecuteDescendantProtectionCheckAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string tableOid,
        string ctid,
        HostDeleteCascadeDescendant descendant,
        string leafSchema,
        string leafTable,
        string ctePrefixSql,
        string fromAndJoinsSql,
        string baseWherePredicate,
        string leafAlias,
        bool isTptOwningLeaf,
        CancellationToken cancellationToken
    )
    {
        var descendantEntity = descendant.DescendantEntity;
        var clause = BuildDescendantProtectionClause(
            cohortSchema,
            descendantEntity,
            leafSchema,
            leafTable,
            leafAlias,
            isTptOwningLeaf,
            needTenant: descendant.ResolveTenantLegalMinCutoff is not null
        );

        var filterConditions = new List<string>(1 + clause.FilterPredicates.Count)
        {
            baseWherePredicate,
        };
        for (var p = 0; p < clause.FilterPredicates.Count; p++)
        {
            filterConditions.Add(clause.FilterPredicates[p]);
        }

        var fullFromClause = string.IsNullOrEmpty(clause.ExtraJoinsSql)
            ? fromAndJoinsSql
            : $"{fromAndJoinsSql} {clause.ExtraJoinsSql}";

        List<(Guid TenantId, HostDeleteLegalMinCutoff Cutoff)>? perTenantCutoffs = null;
        HostDeleteLegalMinCutoff? nullTenantCutoff = null;
        string protectionPredicate;

        if (
            descendant.ResolveTenantLegalMinCutoff is { } resolveTenantCutoff
            && clause.TenantExpr is not null
            && clause.TenantColumn is not null
        )
        {
            var tenantQuerySql = new StringBuilder();
            tenantQuerySql.Append(ctePrefixSql);
            tenantQuerySql.Append('\n');
            tenantQuerySql.Append("SELECT DISTINCT ");
            tenantQuerySql.Append(clause.TenantExpr);
            tenantQuerySql.Append(" FROM ");
            tenantQuerySql.Append(fullFromClause);
            tenantQuerySql.Append(" WHERE ");
            tenantQuerySql.Append(string.Join(" AND ", filterConditions));
            tenantQuerySql.Append(';');

            var distinctTenantIds = new HashSet<Guid>();
            var hasNullTenant = false;
            await using (
                var tenantCmd = new NpgsqlCommand(
                    tenantQuerySql.ToString(),
                    unitOfWork.Connection,
                    unitOfWork.Transaction
                )
            )
            {
                tenantCmd.Parameters.Add(
                    new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = tableOid }
                );
                tenantCmd.Parameters.Add(
                    new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = ctid }
                );
                PostgresBatchSweepEngine.AddTphDiscriminatorParameters(tenantCmd, clause.TphFilter);

                await using var reader = await tenantCmd
                    .ExecuteReaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    if (reader.IsDBNull(0))
                    {
                        hasNullTenant = true;
                        continue;
                    }

                    var rawTenant = reader.GetValue(0);
                    var converted = TryConvertProviderTenantId(clause.TenantColumn, rawTenant);
                    if (converted is { } tid)
                    {
                        distinctTenantIds.Add(tid);
                    }
                    else
                    {
                        hasNullTenant = true;
                    }
                }
            }

            if (distinctTenantIds.Count > 0)
            {
                var sortedTenants = distinctTenantIds.ToList();
                sortedTenants.Sort(
                    static (left, right) =>
                        StringComparer.Ordinal.Compare(
                            left.ToString("D", CultureInfo.InvariantCulture),
                            right.ToString("D", CultureInfo.InvariantCulture)
                        )
                );

                perTenantCutoffs = new List<(Guid, HostDeleteLegalMinCutoff)>(sortedTenants.Count);
                for (var t = 0; t < sortedTenants.Count; t++)
                {
                    var tid = sortedTenants[t];
                    var cutoff = await resolveTenantCutoff(tid, cancellationToken)
                        .ConfigureAwait(false);
                    if (cutoff is not null)
                    {
                        perTenantCutoffs.Add((tid, cutoff));
                    }
                }
            }

            if (hasNullTenant)
            {
                nullTenantCutoff = await resolveTenantCutoff(null, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (perTenantCutoffs is { Count: > 0 } || nullTenantCutoff is not null)
            {
                var predBuilder = new StringBuilder();
                predBuilder.Append('(');
                predBuilder.Append(clause.ActiveHoldPredicate);
                predBuilder.Append(')');
                if (perTenantCutoffs is not null)
                {
                    for (var i = 0; i < perTenantCutoffs.Count; i++)
                    {
                        var idx = i.ToString(CultureInfo.InvariantCulture);
                        predBuilder.Append(" OR (");
                        predBuilder.Append(clause.TenantExpr);
                        predBuilder.Append(" = @lmTenant");
                        predBuilder.Append(idx);
                        predBuilder.Append(" AND ");
                        predBuilder.Append(clause.AnchorExpr);
                        predBuilder.Append(" IS NOT NULL AND ");
                        predBuilder.Append(clause.AnchorExpr);
                        predBuilder.Append(" > @lmCutoff");
                        predBuilder.Append(idx);
                        predBuilder.Append(')');
                    }
                }

                if (nullTenantCutoff is not null)
                {
                    predBuilder.Append(" OR (");
                    predBuilder.Append(clause.TenantExpr);
                    predBuilder.Append(" IS NULL AND ");
                    predBuilder.Append(clause.AnchorExpr);
                    predBuilder.Append(" IS NOT NULL AND ");
                    predBuilder.Append(clause.AnchorExpr);
                    predBuilder.Append(" > @lmNullCutoff)");
                }

                protectionPredicate = predBuilder.ToString();
            }
            else
            {
                protectionPredicate = clause.ActiveHoldPredicate;
            }
        }
        else
        {
            protectionPredicate = descendant.LegalMinCutoff is not null
                ? $"({clause.ActiveHoldPredicate}) OR ({clause.AnchorExpr} IS NOT NULL AND {clause.AnchorExpr} > @legalMinCutoff)"
                : clause.ActiveHoldPredicate;
        }

        var sql = new StringBuilder();
        sql.Append(ctePrefixSql);
        sql.Append('\n');
        sql.Append("SELECT EXISTS (SELECT 1 FROM ");
        sql.Append(fullFromClause);
        sql.Append(" WHERE ");
        sql.Append(string.Join(" AND ", filterConditions));
        sql.Append(" AND (");
        sql.Append(protectionPredicate);
        sql.Append("));");

        await using var cmd = new NpgsqlCommand(
            sql.ToString(),
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        cmd.Parameters.Add(new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = tableOid });
        cmd.Parameters.Add(new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = ctid });
        cmd.Parameters.Add(
            new NpgsqlParameter("descEntityId", NpgsqlDbType.Uuid)
            {
                Value = descendantEntity.EntityId,
            }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
        );

        if (perTenantCutoffs is { Count: > 0 })
        {
            for (var i = 0; i < perTenantCutoffs.Count; i++)
            {
                var idx = i.ToString(CultureInfo.InvariantCulture);
                var (tid, cutoff) = perTenantCutoffs[i];
                cmd.Parameters.Add(
                    PostgresParameterBinder.CreateTenantParameter(
                        clause.TenantColumn!,
                        tid,
                        $"lmTenant{idx}"
                    )
                );
                cmd.Parameters.Add(
                    PostgresParameterBinder.CreateCutoffParameter(
                        clause.AnchorColumn,
                        cutoff.CutoffUtc,
                        cutoff.CutoffDate,
                        $"lmCutoff{idx}"
                    )
                );
            }
        }

        if (nullTenantCutoff is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    clause.AnchorColumn,
                    nullTenantCutoff.CutoffUtc,
                    nullTenantCutoff.CutoffDate,
                    "lmNullCutoff"
                )
            );
        }
        else if (
            descendant.ResolveTenantLegalMinCutoff is null
            && descendant.LegalMinCutoff is not null
        )
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    clause.AnchorColumn,
                    descendant.LegalMinCutoff.CutoffUtc,
                    descendant.LegalMinCutoff.CutoffDate,
                    "legalMinCutoff"
                )
            );
        }

        PostgresBatchSweepEngine.AddTphDiscriminatorParameters(cmd, clause.TphFilter);

        return await ExecuteExistsAsync(cmd, cancellationToken).ConfigureAwait(false);
    }

    private DescendantProtectionClause BuildDescendantProtectionClause(
        string cohortSchema,
        RetainedEntityMetadata descendant,
        string leafSchema,
        string leafTable,
        string leafAlias,
        bool isTptOwningLeaf,
        bool needTenant
    )
    {
        if (descendant.MappingKind == EntityMappingKind.Tpt && descendant.TptHierarchy is { } tpt)
        {
            var descPlan = TptSqlPlanBuilder.BuildTptSqlPlan(
                descendant,
                tpt,
                isTenanted: needTenant
            );
            var extraJoins = new StringBuilder();

            if (!isTptOwningLeaf)
            {
                var leafPhysical = ResolvePhysicalTable(descendant, leafSchema, leafTable);
                var leafPkExprs = new string[leafPhysical.PrimaryKeyColumns.Count];
                for (var k = 0; k < leafPhysical.PrimaryKeyColumns.Count; k++)
                {
                    leafPkExprs[k] =
                        $"{leafAlias}.{CohortHoldGuardSql.QuoteIdentifier(leafPhysical.PrimaryKeyColumns[k].ColumnName)}";
                }

                var owningJoin = TptSqlPlanBuilder.BuildTptPkJoin(
                    "t",
                    descendant.PrimaryKeyColumns,
                    leafPkExprs
                );
                extraJoins.Append("JOIN ");
                extraJoins.Append(descPlan.QualifiedOwningTable);
                extraJoins.Append(" t ON ");
                extraJoins.Append(owningJoin);
            }

            if (!string.IsNullOrEmpty(descPlan.AncestorJoinClause))
            {
                if (extraJoins.Length > 0)
                {
                    extraJoins.Append(' ');
                }

                extraJoins.Append(descPlan.AncestorJoinClause);
            }

            var tptKeyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(
                cohortSchema,
                descPlan.QuotedPkOnT
            );
            var tptActiveHold = holdSqlContract.ActiveHoldExistsPredicate(
                cohortSchema,
                "descEntityId",
                tptKeyTextExpr,
                "asOf"
            );

            return new DescendantProtectionClause(
                ExtraJoinsSql: extraJoins.ToString(),
                FilterPredicates: descPlan.ExcludedPredicates,
                ActiveHoldPredicate: tptActiveHold,
                AnchorExpr: descPlan.AnchorExpr,
                AnchorColumn: descPlan.AnchorColumn,
                TenantExpr: descPlan.TenantExpr,
                TenantColumn: descPlan.TenantColumn,
                TphFilter: null
            );
        }

        var physical = ResolvePhysicalTable(descendant, leafSchema, leafTable);
        var quotedPkOnLeaf = new string[physical.PrimaryKeyColumns.Count];
        for (var i = 0; i < physical.PrimaryKeyColumns.Count; i++)
        {
            quotedPkOnLeaf[i] =
                $"{leafAlias}.{CohortHoldGuardSql.QuoteIdentifier(physical.PrimaryKeyColumns[i].ColumnName)}";
        }

        var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkOnLeaf);
        var activeHold = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "descEntityId",
            keyTextExpr,
            "asOf"
        );
        var anchorColumn = physical.AnchorColumn ?? descendant.AnchorColumn;
        var quotedAnchor =
            $"{leafAlias}.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";
        var tenantColumn = needTenant ? physical.TenantColumn ?? descendant.TenantColumn : null;
        var tenantExpr = tenantColumn is not null
            ? $"{leafAlias}.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}"
            : null;

        var filterPredicates = new List<string>(1);
        var tphFilter =
            descendant.MappingKind == EntityMappingKind.Tph ? descendant.TphFilter : null;
        if (tphFilter is { MatchesAllRows: false } activeFilter)
        {
            filterPredicates.Add(
                PostgresBatchSweepEngine.BuildTphDiscriminatorPredicate(activeFilter, leafAlias)
            );
        }

        return new DescendantProtectionClause(
            ExtraJoinsSql: string.Empty,
            FilterPredicates: filterPredicates,
            ActiveHoldPredicate: activeHold,
            AnchorExpr: quotedAnchor,
            AnchorColumn: anchorColumn,
            TenantExpr: tenantExpr,
            TenantColumn: tenantColumn,
            TphFilter: tphFilter
        );
    }

    private static string BuildCascadeGraphCte(
        string qualifiedOwning,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeGraphTarget graph
    )
    {
        var sb = new StringBuilder();
        sb.Append(
            "WITH RECURSIVE cascade_walk(node_id, row_tableoid, row_ctid, is_seed) AS (SELECT "
        );
        sb.Append(graph.TargetNodeId.ToString(CultureInfo.InvariantCulture));
        sb.Append(", ");
        sb.Append(targetBinding.Alias);
        sb.Append(".tableoid, ");
        sb.Append(targetBinding.Alias);
        sb.Append(".ctid, TRUE FROM ");
        sb.Append(qualifiedOwning);
        sb.Append(" p");
        if (!string.IsNullOrEmpty(targetBinding.JoinClause))
        {
            sb.Append(' ');
            sb.Append(targetBinding.JoinClause);
        }

        sb.Append(" WHERE p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid UNION ");
        sb.Append(
            "SELECT next_row.node_id, next_row.row_tableoid, next_row.row_ctid, FALSE FROM cascade_walk prev_ref CROSS JOIN LATERAL ("
        );

        for (var i = 0; i < graph.Edges.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(" UNION ALL ");
            }

            var edge = graph.Edges[i];
            var (fromSchema, fromTable) = graph.Nodes[edge.FromNodeId];
            var qualifiedFrom = PostgresBatchSweepEngine.QualifyTable(fromSchema, fromTable);

            sb.Append("SELECT ");
            sb.Append(edge.ToNodeId.ToString(CultureInfo.InvariantCulture));
            sb.Append(" AS node_id, c.tableoid AS row_tableoid, c.ctid AS row_ctid FROM ");
            sb.Append(qualifiedFrom);
            sb.Append(" prev_t");
            ForeignKeyBlockingSql.AppendHopJoin(
                sb,
                edge.Hop,
                "c",
                "prev_t",
                fromSchema,
                fromTable,
                excludeSelfTuple: true
            );
            sb.Append(" WHERE prev_ref.node_id = ");
            sb.Append(edge.FromNodeId.ToString(CultureInfo.InvariantCulture));
            sb.Append(
                " AND prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid"
            );
        }

        sb.Append(") AS next_row)");
        return sb.ToString();
    }

    private static void AppendTptDescendantLockJoins(
        StringBuilder sql,
        string leafAlias,
        string leafSchema,
        string leafTable,
        RetainedEntityMetadata descendant,
        List<string> lockTargets
    )
    {
        var hierarchy = descendant.TptHierarchy!;
        var owningAlias = leafAlias;

        if (
            descendant.Schema is not null
            && descendant.TableName is not null
            && (leafSchema, leafTable) != (descendant.Schema, descendant.TableName)
        )
        {
            var leafPhysical = ResolvePhysicalTable(descendant, leafSchema, leafTable);
            var leafPkExprs = new string[leafPhysical.PrimaryKeyColumns.Count];
            for (var k = 0; k < leafPhysical.PrimaryKeyColumns.Count; k++)
            {
                leafPkExprs[k] =
                    $"{leafAlias}.{CohortHoldGuardSql.QuoteIdentifier(leafPhysical.PrimaryKeyColumns[k].ColumnName)}";
            }

            owningAlias = "dt";
            var owningJoin = TptSqlPlanBuilder.BuildTptPkJoin(
                owningAlias,
                descendant.PrimaryKeyColumns,
                leafPkExprs
            );
            sql.Append(" JOIN ");
            sql.Append(
                PostgresBatchSweepEngine.QualifyTable(descendant.Schema, descendant.TableName)
            );
            sql.Append(" dt ON ");
            sql.Append(owningJoin);
            lockTargets.Add(owningAlias);
        }

        var owningPkExprs = new string[descendant.PrimaryKeyColumns.Count];
        for (var k = 0; k < descendant.PrimaryKeyColumns.Count; k++)
        {
            owningPkExprs[k] =
                $"{owningAlias}.{CohortHoldGuardSql.QuoteIdentifier(descendant.PrimaryKeyColumns[k].ColumnName)}";
        }

        for (var a = 0; a < hierarchy.AncestorTables.Count; a++)
        {
            var ancestor = hierarchy.AncestorTables[a];
            var ancestorAlias = $"da{a.ToString(CultureInfo.InvariantCulture)}";
            var joinCond = TptSqlPlanBuilder.BuildTptPkJoin(
                ancestorAlias,
                ancestor.PrimaryKeyColumns,
                owningPkExprs
            );
            sql.Append(" JOIN ");
            sql.Append(PostgresBatchSweepEngine.QualifyTable(ancestor.Schema, ancestor.TableName));
            sql.Append(' ');
            sql.Append(ancestorAlias);
            sql.Append(" ON ");
            sql.Append(joinCond);
            lockTargets.Add(ancestorAlias);
        }
    }

    internal static PhysicalTableTarget ResolveOwningPhysicalTable(RetainedEntityMetadata entity)
    {
        if (entity.Schema is not null && entity.TableName is not null)
        {
            for (var i = 0; i < entity.PhysicalTables.Count; i++)
            {
                var table = entity.PhysicalTables[i];
                if ((table.Schema, table.TableName) == (entity.Schema, entity.TableName))
                {
                    return table;
                }
            }
        }

        throw new InvalidOperationException(
            $"Owning physical table '{entity.Schema}.{entity.TableName}' was not found for entity '{entity.EntityType.Name}'."
        );
    }

    internal static PhysicalTableTarget ResolvePhysicalTable(
        RetainedEntityMetadata entity,
        string schema,
        string tableName
    )
    {
        for (var i = 0; i < entity.PhysicalTables.Count; i++)
        {
            var table = entity.PhysicalTables[i];
            if ((table.Schema, table.TableName) == (schema, tableName))
            {
                return table;
            }
        }

        if (entity.TptHierarchy is { } hierarchy)
        {
            for (var i = 0; i < hierarchy.OwnedDescendantTables.Count; i++)
            {
                var table = hierarchy.OwnedDescendantTables[i];
                if ((table.Schema, table.TableName) == (schema, tableName))
                {
                    return table;
                }
            }
        }

        throw new InvalidOperationException(
            $"Physical table '{schema}.{tableName}' was not found for entity '{entity.EntityType.Name}'."
        );
    }

    private static Guid? TryConvertProviderTenantId(ColumnMetadata tenantColumn, object? rawValue)
    {
        if (rawValue is null || rawValue is DBNull)
        {
            return null;
        }

        object? modelValue;
        if (tenantColumn.ValueConverter is { } converter)
        {
            var underlyingModelType = Nullable.GetUnderlyingType(converter.ModelClrType)
                ?? converter.ModelClrType;
            var underlyingProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
                ?? converter.ProviderClrType;
            if (
                underlyingModelType != typeof(Guid)
                && underlyingProviderType == typeof(Guid)
                && rawValue is Guid providerGuid
            )
            {
                return providerGuid;
            }

            modelValue = converter.ConvertFromProvider(rawValue);
        }
        else
        {
            modelValue = rawValue;
        }

        return modelValue switch
        {
            null => null,
            Guid guid => guid,
            string s when Guid.TryParse(s, out var parsed) => parsed,
            _ => throw new InvalidOperationException(
                $"Tenant column '{tenantColumn.ColumnName}' value '{modelValue}' of type '{modelValue.GetType().Name}' could not be converted to Guid."
            ),
        };
    }

    private static bool IsTptOwningLeaf(
        RetainedEntityMetadata descendant,
        string leafRootSchema,
        string leafRootTable
    ) =>
        descendant.MappingKind == EntityMappingKind.Tpt
        && descendant.Schema is not null
        && descendant.TableName is not null
        && (leafRootSchema, leafRootTable) == (descendant.Schema, descendant.TableName);

    private static bool HasNullKeyValue(IReadOnlyList<object> keyValues)
    {
        for (var i = 0; i < keyValues.Count; i++)
        {
            if (keyValues[i] is null)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsEmptyTphEntity(RetainedEntityMetadata entity) =>
        entity.MappingKind == EntityMappingKind.Tph
        && entity.TphFilter is { MatchesAllRows: false } filter
        && filter.IncludedDiscriminatorValues.Count == 0;

    private static bool HasActiveDescendant(HostDeleteCascadeGraphTarget graph)
    {
        for (var i = 0; i < graph.Descendants.Count; i++)
        {
            if (!IsEmptyTphEntity(graph.Descendants[i].DescendantEntity))
            {
                return true;
            }
        }

        return false;
    }

    private static async Task<bool> ExecuteExistsAsync(
        NpgsqlCommand cmd,
        CancellationToken cancellationToken
    )
    {
        var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is true;
    }

    private static bool IsHoldGuardException(Exception exception)
    {
        for (Exception? current = exception; current is not null; current = current.InnerException)
        {
            if (
                current is PostgresException pgEx
                && string.Equals(pgEx.SqlState, HoldGuard.SqlState, StringComparison.Ordinal)
            )
            {
                return true;
            }

            if (current is AggregateException aggregate)
            {
                for (var i = 0; i < aggregate.InnerExceptions.Count; i++)
                {
                    if (IsHoldGuardException(aggregate.InnerExceptions[i]))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private enum TargetLockOutcome
    {
        NotFound = 0,
        Locked = 1,
        TenantMismatch = 2,
    }

    private sealed record LockedTargetRow(
        HostDeleteTargetRow Target,
        PhysicalTableTarget PhysicalTarget,
        string TableOid,
        string Ctid,
        TptSqlPlan? TptPlan
    );

    private sealed record DescendantProtectionClause(
        string ExtraJoinsSql,
        IReadOnlyList<string> FilterPredicates,
        string ActiveHoldPredicate,
        string AnchorExpr,
        ColumnMetadata AnchorColumn,
        string? TenantExpr,
        ColumnMetadata? TenantColumn,
        TphFilterMetadata? TphFilter
    );
}
