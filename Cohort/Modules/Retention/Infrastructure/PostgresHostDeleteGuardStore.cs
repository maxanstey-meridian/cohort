using System.Globalization;
using System.Text;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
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
        var lockedTargets = await LockTargetRowsAsync(unitOfWork, orderedTargets, cancellationToken)
            .ConfigureAwait(false);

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
        var ordered = new List<HostDeleteTargetRow>(targets.Count);
        for (var i = 0; i < targets.Count; i++)
        {
            ordered.Add(targets[i]);
        }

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

    private static async Task<List<LockedTargetRow>> LockTargetRowsAsync(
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

            var matched = await TryLockTargetAsync(unitOfWork, target, locked, cancellationToken)
                .ConfigureAwait(false);

            if (!matched && target.FallbackSubtypeTargets is { Count: > 0 } fallbacks)
            {
                for (var f = 0; f < fallbacks.Count; f++)
                {
                    if (
                        await TryLockTargetAsync(
                                unitOfWork,
                                fallbacks[f],
                                locked,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                    {
                        break;
                    }
                }
            }
        }

        return locked;
    }

    private static async Task<bool> TryLockTargetAsync(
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
                    var lockedRow = await LockSingleTableTargetRowAsync(
                            unitOfWork,
                            target,
                            physicalTarget,
                            tphFilter: null,
                            isTenanted,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (lockedRow is not null)
                    {
                        locked.Add(lockedRow);
                        lockedAny = true;
                    }
                }

                return lockedAny;

            case EntityMappingKind.Tpt:
                var tptLocked = await LockTptTargetRowAsync(
                        unitOfWork,
                        target,
                        isTenanted,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (tptLocked is not null)
                {
                    locked.Add(tptLocked);
                    return true;
                }

                return false;

            default:
                if (entity.PhysicalTables.Count == 0)
                {
                    return false;
                }

                var singleTarget = entity.PhysicalTables[0];
                var tphFilter =
                    entity.MappingKind == EntityMappingKind.Tph ? entity.TphFilter : null;
                var singleLocked = await LockSingleTableTargetRowAsync(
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
                    return true;
                }

                return false;
        }
    }

    private static async Task<LockedTargetRow?> LockSingleTableTargetRowAsync(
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
            return null;
        }

        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(
            physicalTarget.Schema,
            physicalTarget.TableName
        );
        var pkColumns = physicalTarget.PrimaryKeyColumns;
        var tenantColumn = isTenanted
            ? physicalTarget.TenantColumn ?? target.Entity.TenantColumn
            : null;

        var predicates = new List<string>(pkColumns.Count + 2);
        for (var i = 0; i < pkColumns.Count; i++)
        {
            var quotedCol = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            predicates.Add($"t.{quotedCol} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (tenantColumn is not null)
        {
            var quotedTenant = CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName);
            predicates.Add($"t.{quotedTenant} = @tenantId");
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

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT t.tableoid::text, t.ctid::text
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

        if (tenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(
                    tenantColumn,
                    target.Row.TenantId!.Value
                )
            );
        }

        PostgresBatchSweepEngine.AddTphDiscriminatorParameters(cmd, tphFilter);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return new LockedTargetRow(
            target,
            physicalTarget,
            reader.GetString(0),
            reader.GetString(1),
            TptPlan: null
        );
    }

    private static async Task<LockedTargetRow?> LockTptTargetRowAsync(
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
            return null;
        }

        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(
            entity,
            hierarchy,
            isTenanted: isTenanted || target.ResolveTenantLegalMinCutoff is not null
        );
        var pkColumns = entity.PrimaryKeyColumns;

        var predicates = new List<string>(
            pkColumns.Count + (isTenanted ? 1 : 0) + plan.ExcludedPredicates.Count
        );
        for (var i = 0; i < pkColumns.Count; i++)
        {
            predicates.Add(
                $"{plan.QuotedPkOnT[i]} = @pk{i.ToString(CultureInfo.InvariantCulture)}"
            );
        }

        if (isTenanted && plan.TenantExpr is not null)
        {
            predicates.Add($"{plan.TenantExpr} = @tenantId");
        }

        predicates.AddRange(plan.ExcludedPredicates);

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT t.tableoid::text, t.ctid::text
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

        if (isTenanted && plan.TenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(
                    plan.TenantColumn,
                    target.Row.TenantId!.Value
                )
            );
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var owningPhysical = ResolveOwningPhysicalTable(entity);
        return new LockedTargetRow(
            target,
            owningPhysical,
            reader.GetString(0),
            reader.GetString(1),
            plan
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
                || locked.Target.CascadeTargets.Count == 0
            )
            {
                continue;
            }

            var referencedDescendants = new SortedSet<int>();
            var cascadeTargets = locked.Target.CascadeTargets;
            for (var c = 0; c < cascadeTargets.Count; c++)
            {
                var cascadeTarget = cascadeTargets[c];
                if (
                    cascadeTarget.Hops.Count == 0
                    || IsEmptyTphEntity(cascadeTarget.DescendantEntity)
                )
                {
                    continue;
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var owned = hierarchy.OwnedDescendantTables[j];
                    if (
                        SchemaTableComparer.Equals(
                            cascadeTarget.TargetSchema,
                            cascadeTarget.TargetTable,
                            owned.Schema,
                            owned.TableName
                        )
                    )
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
            var cascadeTargets = locked.Target.CascadeTargets;
            if (cascadeTargets.Count == 0)
            {
                continue;
            }

            var qualifiedOwning = PostgresBatchSweepEngine.QualifyTable(
                locked.PhysicalTarget.Schema,
                locked.PhysicalTarget.TableName
            );

            for (var c = 0; c < cascadeTargets.Count; c++)
            {
                var cascadeTarget = cascadeTargets[c];
                if (
                    cascadeTarget.Hops.Count == 0
                    || IsEmptyTphEntity(cascadeTarget.DescendantEntity)
                )
                {
                    continue;
                }

                var binding = TptSqlPlanBuilder.ResolveTptTargetBinding(
                    locked.Target.Entity,
                    locked.PhysicalTarget.Schema,
                    locked.PhysicalTarget.TableName,
                    cascadeTarget.TargetSchema,
                    cascadeTarget.TargetTable
                );
                if (binding is not { } targetBinding)
                {
                    continue;
                }

                if (cascadeTarget.CycleEdges is { Count: > 0 })
                {
                    await LockCyclicCascadeAsync(
                            unitOfWork,
                            qualifiedOwning,
                            locked.TableOid,
                            locked.Ctid,
                            targetBinding,
                            cascadeTarget,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    continue;
                }

                var hasSelfRef = HasAnySelfReferenceHop(cascadeTarget.Hops);
                for (var depth = 0; depth < cascadeTarget.Hops.Count; depth++)
                {
                    var isLeaf = depth == cascadeTarget.Hops.Count - 1;
                    var descendantForLock = isLeaf ? cascadeTarget.DescendantEntity : null;

                    if (hasSelfRef)
                    {
                        await LockRecursiveCascadeDepthAsync(
                                unitOfWork,
                                qualifiedOwning,
                                locked.TableOid,
                                locked.Ctid,
                                targetBinding,
                                cascadeTarget,
                                depth,
                                descendantForLock,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await LockFlatCascadeDepthAsync(
                                unitOfWork,
                                qualifiedOwning,
                                locked.TableOid,
                                locked.Ctid,
                                targetBinding,
                                cascadeTarget,
                                depth,
                                descendantForLock,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
                }
            }
        }
    }

    private static async Task LockFlatCascadeDepthAsync(
        PostgresUnitOfWork unitOfWork,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        int depth,
        RetainedEntityMetadata? descendantForLock,
        CancellationToken cancellationToken
    )
    {
        var sql = new StringBuilder();
        sql.Append("SELECT 1 FROM ");
        sql.Append(qualifiedOwning);
        sql.Append(" p");

        if (!string.IsNullOrEmpty(targetBinding.JoinClause))
        {
            sql.Append(' ');
            sql.Append(targetBinding.JoinClause);
        }

        for (var h = 0; h <= depth; h++)
        {
            var hop = cascadeTarget.Hops[h];
            var hopAlias = $"h{h.ToString(CultureInfo.InvariantCulture)}";
            var prevAlias =
                h == 0 ? targetBinding.Alias : $"h{(h - 1).ToString(CultureInfo.InvariantCulture)}";
            var expectedParentSchema =
                h == 0 ? cascadeTarget.TargetSchema : cascadeTarget.Hops[h - 1].ChildSchema;
            var expectedParentTable =
                h == 0 ? cascadeTarget.TargetTable : cascadeTarget.Hops[h - 1].ChildTable;

            AppendHopJoin(sql, hop, hopAlias, prevAlias, expectedParentSchema, expectedParentTable);
        }

        var leafAlias = $"h{depth.ToString(CultureInfo.InvariantCulture)}";
        var lockTargets = new List<string> { leafAlias };
        if (descendantForLock is { MappingKind: EntityMappingKind.Tpt, TptHierarchy: not null } tpt)
        {
            var leafRoots = GetHopRoots(cascadeTarget, depth);
            AppendTptDescendantLockJoins(
                sql,
                leafAlias,
                leafRoots.ChildRootSchema,
                leafRoots.ChildRootTable,
                tpt,
                lockTargets
            );
        }

        sql.Append(" WHERE p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid ORDER BY ");
        for (var l = 0; l < lockTargets.Count; l++)
        {
            if (l > 0)
            {
                sql.Append(", ");
            }

            sql.Append(lockTargets[l]);
            sql.Append(".tableoid, ");
            sql.Append(lockTargets[l]);
            sql.Append(".ctid");
        }

        sql.Append(" FOR UPDATE OF ");
        sql.Append(string.Join(", ", lockTargets));
        sql.Append(';');

        await using var cmd = new NpgsqlCommand(
            sql.ToString(),
            unitOfWork.Connection,
            unitOfWork.Transaction
        );
        cmd.Parameters.Add(new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = tableOid });
        cmd.Parameters.Add(new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = ctid });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task LockRecursiveCascadeDepthAsync(
        PostgresUnitOfWork unitOfWork,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        int depth,
        RetainedEntityMetadata? descendantForLock,
        CancellationToken cancellationToken
    )
    {
        var cteSql = BuildRecursiveCascadeCtes(
            qualifiedOwning,
            targetBinding,
            cascadeTarget,
            depth
        );
        var stepName = $"step_{depth.ToString(CultureInfo.InvariantCulture)}";
        var leafHop = cascadeTarget.Hops[depth];
        var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(
            leafHop.ChildSchema,
            leafHop.ChildTable
        );

        var findSql =
            $"{cteSql}\nSELECT DISTINCT row_tableoid::text, row_ctid::text FROM {stepName};";
        var lockLeafSql = BuildLockTuplesSql(qualifiedLeaf);

        // Loop find + lock until a fresh READ COMMITTED snapshot after locking discovers zero new
        // unlocked tuples. This closes both READ COMMITTED races on recursive cascades:
        // 1) a concurrent UPDATE moving a discovered tuple's ctid causes EvalPlanQual to skip it
        //    on the first pass (it is not added to lockedTuples, so the next pass locks its new
        //    ctid);
        // 2) a concurrent INSERT attaching a child under a not-yet-locked descendant is discovered
        //    and locked on the following pass once its parent is pinned FOR UPDATE.
        var lockedTuples = new HashSet<(string TableOid, string Ctid)>();
        var newOids = new List<string>();
        var newCtids = new List<string>();

        while (true)
        {
            newOids.Clear();
            newCtids.Clear();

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
                    var rowOid = reader.GetString(0);
                    var rowCtid = reader.GetString(1);
                    if (!lockedTuples.Contains((rowOid, rowCtid)))
                    {
                        newOids.Add(rowOid);
                        newCtids.Add(rowCtid);
                    }
                }
            }

            if (newOids.Count == 0)
            {
                break;
            }

            await LockTupleBatchAsync(
                    unitOfWork,
                    lockLeafSql,
                    newOids,
                    newCtids,
                    lockedTuples,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        if (
            lockedTuples.Count > 0
            && descendantForLock
                is { MappingKind: EntityMappingKind.Tpt, TptHierarchy: not null } tpt
        )
        {
            var leafRoots = GetHopRoots(cascadeTarget, depth);
            await LockTptDescendantAncestorsAsync(
                    unitOfWork,
                    qualifiedLeaf,
                    leafRoots.ChildRootSchema,
                    leafRoots.ChildRootTable,
                    tpt,
                    lockedTuples,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    private static async Task LockCyclicCascadeAsync(
        PostgresUnitOfWork unitOfWork,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        CancellationToken cancellationToken
    )
    {
        var cyclicPlan = BuildCyclicCascadePlan(cascadeTarget);
        var cteSql = BuildCyclicCascadeCte(qualifiedOwning, targetBinding, cyclicPlan);
        var findSql =
            $"{cteSql}\nSELECT DISTINCT node_id, row_tableoid::text, row_ctid::text FROM cascade_walk;";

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
                var (nodeSchema, nodeTable) = cyclicPlan.Nodes[nodeId];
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

        if (
            cascadeTarget.DescendantEntity
            is not { MappingKind: EntityMappingKind.Tpt, TptHierarchy: not null } tpt
        )
        {
            return;
        }

        var leafTuples = new List<(string TableOid, string Ctid)>();
        foreach (var (nodeId, lockedOid, lockedCtid) in lockedTuples)
        {
            if (nodeId == cyclicPlan.LeafNodeId)
            {
                leafTuples.Add((lockedOid, lockedCtid));
            }
        }

        if (leafTuples.Count == 0)
        {
            return;
        }

        var leafRoots = GetHopRoots(cascadeTarget, cascadeTarget.Hops.Count - 1);
        var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(
            leafRoots.ChildRootSchema,
            leafRoots.ChildRootTable
        );
        await LockTptDescendantAncestorsAsync(
                unitOfWork,
                qualifiedLeaf,
                leafRoots.ChildRootSchema,
                leafRoots.ChildRootTable,
                tpt,
                leafTuples,
                cancellationToken
            )
            .ConfigureAwait(false);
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

    private static async Task LockTupleBatchAsync(
        PostgresUnitOfWork unitOfWork,
        string lockSql,
        List<string> oids,
        List<string> ctids,
        HashSet<(string TableOid, string Ctid)> lockedTuples,
        CancellationToken cancellationToken
    )
    {
        await using var lockCmd = new NpgsqlCommand(
            lockSql,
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
            lockedTuples.Add((lockReader.GetString(0), lockReader.GetString(1)));
        }
    }

    private static async Task LockTptDescendantAncestorsAsync(
        PostgresUnitOfWork unitOfWork,
        string qualifiedLeaf,
        string leafSchema,
        string leafTable,
        RetainedEntityMetadata tptDescendant,
        IReadOnlyCollection<(string TableOid, string Ctid)> lockedTuples,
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
            if (rowTenantId is { } resolvedTenantId)
            {
                legalMinCutoff = await resolveTargetTenantCutoff(
                        resolvedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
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
        var cascadeTargets = locked.Target.CascadeTargets;
        if (cascadeTargets.Count == 0)
        {
            return false;
        }

        var qualifiedOwning = PostgresBatchSweepEngine.QualifyTable(
            locked.PhysicalTarget.Schema,
            locked.PhysicalTarget.TableName
        );

        for (var i = 0; i < cascadeTargets.Count; i++)
        {
            var cascadeTarget = cascadeTargets[i];
            if (cascadeTarget.Hops.Count == 0 || IsEmptyTphEntity(cascadeTarget.DescendantEntity))
            {
                continue;
            }

            var binding = TptSqlPlanBuilder.ResolveTptTargetBinding(
                locked.Target.Entity,
                locked.PhysicalTarget.Schema,
                locked.PhysicalTarget.TableName,
                cascadeTarget.TargetSchema,
                cascadeTarget.TargetTable
            );
            if (binding is not { } targetBinding)
            {
                continue;
            }

            bool protectedFound;
            if (cascadeTarget.CycleEdges is { Count: > 0 })
            {
                protectedFound = await IsCyclicCascadeDescendantProtectedAsync(
                        unitOfWork,
                        cohortSchema,
                        asOfUtc,
                        qualifiedOwning,
                        locked.TableOid,
                        locked.Ctid,
                        targetBinding,
                        cascadeTarget,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            else if (HasAnySelfReferenceHop(cascadeTarget.Hops))
            {
                protectedFound = await IsRecursiveCascadeDescendantProtectedAsync(
                        unitOfWork,
                        cohortSchema,
                        asOfUtc,
                        qualifiedOwning,
                        locked.TableOid,
                        locked.Ctid,
                        targetBinding,
                        cascadeTarget,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            else
            {
                protectedFound = await IsFlatCascadeDescendantProtectedAsync(
                        unitOfWork,
                        cohortSchema,
                        asOfUtc,
                        qualifiedOwning,
                        locked.TableOid,
                        locked.Ctid,
                        targetBinding,
                        cascadeTarget,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            if (protectedFound)
            {
                return true;
            }
        }

        return false;
    }

    private Task<bool> IsFlatCascadeDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        CancellationToken cancellationToken
    )
    {
        var lastIndex = cascadeTarget.Hops.Count - 1;
        var leafRoots = GetHopRoots(cascadeTarget, lastIndex);
        var isTptOwningLeaf = IsTptOwningLeaf(
            cascadeTarget.DescendantEntity,
            leafRoots.ChildRootSchema,
            leafRoots.ChildRootTable
        );
        var leafAlias = isTptOwningLeaf
            ? "t"
            : $"h{lastIndex.ToString(CultureInfo.InvariantCulture)}";

        var fromSql = new StringBuilder();
        fromSql.Append(qualifiedOwning);
        fromSql.Append(" p");
        if (!string.IsNullOrEmpty(targetBinding.JoinClause))
        {
            fromSql.Append(' ');
            fromSql.Append(targetBinding.JoinClause);
        }

        for (var h = 0; h < cascadeTarget.Hops.Count; h++)
        {
            var hop = cascadeTarget.Hops[h];
            var hopAlias =
                h == lastIndex && isTptOwningLeaf
                    ? "t"
                    : $"h{h.ToString(CultureInfo.InvariantCulture)}";
            var prevAlias =
                h == 0 ? targetBinding.Alias : $"h{(h - 1).ToString(CultureInfo.InvariantCulture)}";
            var expectedParentSchema =
                h == 0 ? cascadeTarget.TargetSchema : cascadeTarget.Hops[h - 1].ChildSchema;
            var expectedParentTable =
                h == 0 ? cascadeTarget.TargetTable : cascadeTarget.Hops[h - 1].ChildTable;

            AppendHopJoin(
                fromSql,
                hop,
                hopAlias,
                prevAlias,
                expectedParentSchema,
                expectedParentTable
            );
        }

        return ExecuteDescendantProtectionCheckAsync(
            unitOfWork,
            cohortSchema,
            asOfUtc,
            tableOid,
            ctid,
            cascadeTarget,
            ctePrefixSql: string.Empty,
            fromAndJoinsSql: fromSql.ToString(),
            baseWherePredicate: "p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid",
            leafAlias,
            isTptOwningLeaf,
            cancellationToken
        );
    }

    private Task<bool> IsRecursiveCascadeDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        CancellationToken cancellationToken
    )
    {
        var lastIndex = cascadeTarget.Hops.Count - 1;
        var lastHop = cascadeTarget.Hops[lastIndex];
        var leafRoots = GetHopRoots(cascadeTarget, lastIndex);
        var isTptOwningLeaf = IsTptOwningLeaf(
            cascadeTarget.DescendantEntity,
            leafRoots.ChildRootSchema,
            leafRoots.ChildRootTable
        );
        var leafAlias = isTptOwningLeaf ? "t" : "leaf";

        var cteSql = BuildRecursiveCascadeCtes(
            qualifiedOwning,
            targetBinding,
            cascadeTarget,
            lastIndex
        );
        var stepName = $"step_{lastIndex.ToString(CultureInfo.InvariantCulture)}";
        var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(
            lastHop.ChildSchema,
            lastHop.ChildTable
        );
        var fromAndJoins =
            $"{stepName} leaf_ref JOIN {qualifiedLeaf} {leafAlias} ON {leafAlias}.tableoid = leaf_ref.row_tableoid AND {leafAlias}.ctid = leaf_ref.row_ctid";

        return ExecuteDescendantProtectionCheckAsync(
            unitOfWork,
            cohortSchema,
            asOfUtc,
            tableOid,
            ctid,
            cascadeTarget,
            ctePrefixSql: cteSql,
            fromAndJoinsSql: fromAndJoins,
            baseWherePredicate: null,
            leafAlias,
            isTptOwningLeaf,
            cancellationToken
        );
    }

    private Task<bool> IsCyclicCascadeDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        CancellationToken cancellationToken
    )
    {
        var cyclicPlan = BuildCyclicCascadePlan(cascadeTarget);
        var leafRoots = GetHopRoots(cascadeTarget, cascadeTarget.Hops.Count - 1);
        var isTptOwningLeaf = IsTptOwningLeaf(
            cascadeTarget.DescendantEntity,
            leafRoots.ChildRootSchema,
            leafRoots.ChildRootTable
        );
        var leafAlias = isTptOwningLeaf ? "t" : "leaf";

        var cteSql = BuildCyclicCascadeCte(qualifiedOwning, targetBinding, cyclicPlan);
        var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(
            leafRoots.ChildRootSchema,
            leafRoots.ChildRootTable
        );
        var fromAndJoins =
            $"cascade_walk leaf_ref JOIN {qualifiedLeaf} {leafAlias} ON {leafAlias}.tableoid = leaf_ref.row_tableoid AND {leafAlias}.ctid = leaf_ref.row_ctid";
        var baseWhere =
            $"leaf_ref.node_id = {cyclicPlan.LeafNodeId.ToString(CultureInfo.InvariantCulture)}";

        return ExecuteDescendantProtectionCheckAsync(
            unitOfWork,
            cohortSchema,
            asOfUtc,
            tableOid,
            ctid,
            cascadeTarget,
            ctePrefixSql: cteSql,
            fromAndJoinsSql: fromAndJoins,
            baseWherePredicate: baseWhere,
            leafAlias,
            isTptOwningLeaf,
            cancellationToken
        );
    }

    private async Task<bool> ExecuteDescendantProtectionCheckAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string tableOid,
        string ctid,
        HostDeleteCascadeTarget cascadeTarget,
        string ctePrefixSql,
        string fromAndJoinsSql,
        string? baseWherePredicate,
        string leafAlias,
        bool isTptOwningLeaf,
        CancellationToken cancellationToken
    )
    {
        var descendant = cascadeTarget.DescendantEntity;
        var leafRoots = GetHopRoots(cascadeTarget, cascadeTarget.Hops.Count - 1);
        var clause = BuildDescendantProtectionClause(
            cohortSchema,
            descendant,
            leafRoots.ChildRootSchema,
            leafRoots.ChildRootTable,
            leafAlias,
            isTptOwningLeaf,
            needTenant: cascadeTarget.ResolveTenantLegalMinCutoff is not null
        );

        var filterConditions = new List<string>(
            (baseWherePredicate is not null ? 1 : 0) + clause.FilterPredicates.Count
        );
        if (baseWherePredicate is not null)
        {
            filterConditions.Add(baseWherePredicate);
        }

        for (var p = 0; p < clause.FilterPredicates.Count; p++)
        {
            filterConditions.Add(clause.FilterPredicates[p]);
        }

        var fullFromClause = string.IsNullOrEmpty(clause.ExtraJoinsSql)
            ? fromAndJoinsSql
            : $"{fromAndJoinsSql} {clause.ExtraJoinsSql}";

        List<(Guid TenantId, HostDeleteLegalMinCutoff Cutoff)>? perTenantCutoffs = null;
        string protectionPredicate;

        if (
            cascadeTarget.ResolveTenantLegalMinCutoff is { } resolveTenantCutoff
            && clause.TenantExpr is not null
            && clause.TenantColumn is not null
        )
        {
            var tenantWhere = new List<string>(filterConditions.Count + 1);
            tenantWhere.AddRange(filterConditions);
            tenantWhere.Add($"{clause.TenantExpr} IS NOT NULL");

            var tenantQuerySql = new StringBuilder();
            if (!string.IsNullOrEmpty(ctePrefixSql))
            {
                tenantQuerySql.Append(ctePrefixSql);
                tenantQuerySql.Append('\n');
            }

            tenantQuerySql.Append("SELECT DISTINCT ");
            tenantQuerySql.Append(clause.TenantExpr);
            tenantQuerySql.Append(" FROM ");
            tenantQuerySql.Append(fullFromClause);
            tenantQuerySql.Append(" WHERE ");
            tenantQuerySql.Append(string.Join(" AND ", tenantWhere));
            tenantQuerySql.Append(';');

            var distinctTenantIds = new HashSet<Guid>();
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
                    var rawTenant = reader.IsDBNull(0) ? null : reader.GetValue(0);
                    var converted = TryConvertProviderTenantId(clause.TenantColumn, rawTenant);
                    if (converted is { } tid)
                    {
                        distinctTenantIds.Add(tid);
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

            if (perTenantCutoffs is { Count: > 0 })
            {
                var predBuilder = new StringBuilder();
                predBuilder.Append('(');
                predBuilder.Append(clause.ActiveHoldPredicate);
                predBuilder.Append(')');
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

                protectionPredicate = predBuilder.ToString();
            }
            else
            {
                protectionPredicate = clause.ActiveHoldPredicate;
            }
        }
        else
        {
            protectionPredicate = cascadeTarget.LegalMinCutoff is not null
                ? $"({clause.ActiveHoldPredicate}) OR ({clause.AnchorExpr} IS NOT NULL AND {clause.AnchorExpr} > @legalMinCutoff)"
                : clause.ActiveHoldPredicate;
        }

        var sql = new StringBuilder();
        if (!string.IsNullOrEmpty(ctePrefixSql))
        {
            sql.Append(ctePrefixSql);
            sql.Append('\n');
        }

        sql.Append("SELECT EXISTS (SELECT 1 FROM ");
        sql.Append(fullFromClause);
        sql.Append(" WHERE ");
        if (filterConditions.Count > 0)
        {
            sql.Append(string.Join(" AND ", filterConditions));
            sql.Append(" AND ");
        }

        sql.Append('(');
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
            new NpgsqlParameter("descEntityId", NpgsqlDbType.Uuid) { Value = descendant.EntityId }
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
        else if (
            cascadeTarget.ResolveTenantLegalMinCutoff is null
            && cascadeTarget.LegalMinCutoff is not null
        )
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    clause.AnchorColumn,
                    cascadeTarget.LegalMinCutoff.CutoffUtc,
                    cascadeTarget.LegalMinCutoff.CutoffDate,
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

    private static string BuildRecursiveCascadeCtes(
        string qualifiedOwning,
        (string Alias, string JoinClause) targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        int maxDepth
    )
    {
        var sb = new StringBuilder();
        sb.Append("WITH RECURSIVE step_root(row_tableoid, row_ctid) AS (SELECT ");
        sb.Append(targetBinding.Alias);
        sb.Append(".tableoid, ");
        sb.Append(targetBinding.Alias);
        sb.Append(".ctid FROM ");
        sb.Append(qualifiedOwning);
        sb.Append(" p");
        if (!string.IsNullOrEmpty(targetBinding.JoinClause))
        {
            sb.Append(' ');
            sb.Append(targetBinding.JoinClause);
        }

        sb.Append(" WHERE p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid)");

        for (var h = 0; h <= maxDepth; h++)
        {
            var hop = cascadeTarget.Hops[h];
            var stepName = $"step_{h.ToString(CultureInfo.InvariantCulture)}";
            var prevCte =
                h == 0 ? "step_root" : $"step_{(h - 1).ToString(CultureInfo.InvariantCulture)}";
            var prevSchema =
                h == 0 ? cascadeTarget.TargetSchema : cascadeTarget.Hops[h - 1].ChildSchema;
            var prevTable =
                h == 0 ? cascadeTarget.TargetTable : cascadeTarget.Hops[h - 1].ChildTable;
            var qualifiedPrev = PostgresBatchSweepEngine.QualifyTable(prevSchema, prevTable);
            var qualifiedChild = PostgresBatchSweepEngine.QualifyTable(
                hop.ChildSchema,
                hop.ChildTable
            );

            sb.Append(", ");
            sb.Append(stepName);
            sb.Append("(row_tableoid, row_ctid) AS (");

            if (!hop.IsSelfReference)
            {
                sb.Append("SELECT DISTINCT c.tableoid, c.ctid FROM ");
                sb.Append(prevCte);
                sb.Append(" prev_ref JOIN ");
                sb.Append(qualifiedPrev);
                sb.Append(
                    " prev_t ON prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid"
                );
                AppendHopJoin(sb, hop, "c", "prev_t", prevSchema, prevTable);
            }
            else
            {
                sb.Append("SELECT c.tableoid, c.ctid FROM ");
                sb.Append(prevCte);
                sb.Append(" prev_ref JOIN ");
                sb.Append(qualifiedPrev);
                sb.Append(
                    " prev_t ON prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid"
                );
                AppendHopJoin(sb, hop, "c", "prev_t", prevSchema, prevTable);
                sb.Append(" AND (c.tableoid, c.ctid) <> (prev_t.tableoid, prev_t.ctid)");

                sb.Append(" UNION SELECT c.tableoid, c.ctid FROM ");
                sb.Append(stepName);
                sb.Append(" prev_ref JOIN ");
                sb.Append(qualifiedChild);
                sb.Append(
                    " prev_t ON prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid"
                );
                AppendHopJoin(sb, hop, "c", "prev_t", hop.ChildSchema, hop.ChildTable);
                sb.Append(" AND (c.tableoid, c.ctid) <> (prev_t.tableoid, prev_t.ctid)");
            }

            sb.Append(')');
        }

        return sb.ToString();
    }

    private static CyclicCascadePlan BuildCyclicCascadePlan(HostDeleteCascadeTarget cascadeTarget)
    {
        var nodeSet = new HashSet<(string Schema, string Table)>(SchemaTableComparer.Instance)
        {
            (cascadeTarget.TargetSchema, cascadeTarget.TargetTable),
        };

        for (var i = 0; i < cascadeTarget.Hops.Count; i++)
        {
            var roots = GetHopRoots(cascadeTarget, i);
            nodeSet.Add((roots.ParentRootSchema, roots.ParentRootTable));
            nodeSet.Add((roots.ChildRootSchema, roots.ChildRootTable));
        }

        if (cascadeTarget.CycleEdges is { Count: > 0 } cycleEdges)
        {
            for (var i = 0; i < cycleEdges.Count; i++)
            {
                var roots = GetCycleEdgeRoots(cascadeTarget, i);
                nodeSet.Add((roots.ParentRootSchema, roots.ParentRootTable));
                nodeSet.Add((roots.ChildRootSchema, roots.ChildRootTable));
            }
        }

        var nodes = nodeSet.ToList();
        nodes.Sort(
            static (left, right) =>
            {
                var cmp = StringComparer.Ordinal.Compare(left.Schema, right.Schema);
                return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(left.Table, right.Table);
            }
        );

        var nodeIdByTable = new Dictionary<(string Schema, string Table), int>(
            nodes.Count,
            SchemaTableComparer.Instance
        );
        for (var i = 0; i < nodes.Count; i++)
        {
            nodeIdByTable[nodes[i]] = i;
        }

        var targetNodeId = nodeIdByTable[(cascadeTarget.TargetSchema, cascadeTarget.TargetTable)];
        var lastHopRoots = GetHopRoots(cascadeTarget, cascadeTarget.Hops.Count - 1);
        var leafNodeId = nodeIdByTable[(lastHopRoots.ChildRootSchema, lastHopRoots.ChildRootTable)];

        var seenEdges = new HashSet<CyclicCascadeEdge>(CyclicCascadeEdgeComparer.Instance);
        var edges = new List<CyclicCascadeEdge>();

        void AddEdge(
            (string Schema, string Table) fromNode,
            (string Schema, string Table) toNode,
            CascadePathHop hop
        )
        {
            var entry = new CyclicCascadeEdge(nodeIdByTable[fromNode], nodeIdByTable[toNode], hop);
            if (seenEdges.Add(entry))
            {
                edges.Add(entry);
            }
        }

        for (var i = 0; i < cascadeTarget.Hops.Count; i++)
        {
            var hop = cascadeTarget.Hops[i];
            var roots = GetHopRoots(cascadeTarget, i);
            AddEdge(
                (roots.ParentRootSchema, roots.ParentRootTable),
                (roots.ChildRootSchema, roots.ChildRootTable),
                hop
            );
        }

        if (cascadeTarget.CycleEdges is { Count: > 0 } extraEdges)
        {
            for (var i = 0; i < extraEdges.Count; i++)
            {
                var edge = extraEdges[i];
                var roots = GetCycleEdgeRoots(cascadeTarget, i);
                AddEdge(
                    (roots.ParentRootSchema, roots.ParentRootTable),
                    (roots.ChildRootSchema, roots.ChildRootTable),
                    edge
                );
            }
        }

        return new CyclicCascadePlan(nodes, targetNodeId, leafNodeId, edges);
    }

    private static string BuildCyclicCascadeCte(
        string qualifiedOwning,
        (string Alias, string JoinClause) targetBinding,
        CyclicCascadePlan plan
    )
    {
        var sb = new StringBuilder();
        sb.Append("WITH RECURSIVE cascade_walk(node_id, row_tableoid, row_ctid) AS (SELECT ");
        sb.Append(plan.TargetNodeId.ToString(CultureInfo.InvariantCulture));
        sb.Append(", ");
        sb.Append(targetBinding.Alias);
        sb.Append(".tableoid, ");
        sb.Append(targetBinding.Alias);
        sb.Append(".ctid FROM ");
        sb.Append(qualifiedOwning);
        sb.Append(" p");
        if (!string.IsNullOrEmpty(targetBinding.JoinClause))
        {
            sb.Append(' ');
            sb.Append(targetBinding.JoinClause);
        }

        sb.Append(" WHERE p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid UNION ");
        sb.Append(
            "SELECT next_row.node_id, next_row.row_tableoid, next_row.row_ctid FROM cascade_walk prev_ref CROSS JOIN LATERAL ("
        );

        for (var i = 0; i < plan.Edges.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(" UNION ALL ");
            }

            var edge = plan.Edges[i];
            var (fromSchema, fromTable) = plan.Nodes[edge.FromNodeId];
            var qualifiedFrom = PostgresBatchSweepEngine.QualifyTable(fromSchema, fromTable);

            sb.Append("SELECT ");
            sb.Append(edge.ToNodeId.ToString(CultureInfo.InvariantCulture));
            sb.Append(" AS node_id, c.tableoid AS row_tableoid, c.ctid AS row_ctid FROM ");
            sb.Append(qualifiedFrom);
            sb.Append(" prev_t");
            AppendHopJoin(sb, edge.Hop, "c", "prev_t", fromSchema, fromTable);
            if (edge.Hop.IsSelfReference)
            {
                sb.Append(" AND (c.tableoid, c.ctid) <> (prev_t.tableoid, prev_t.ctid)");
            }

            sb.Append(" WHERE prev_ref.node_id = ");
            sb.Append(edge.FromNodeId.ToString(CultureInfo.InvariantCulture));
            sb.Append(
                " AND prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid"
            );
        }

        sb.Append(") AS next_row)");
        return sb.ToString();
    }

    private static void AppendHopJoin(
        StringBuilder sql,
        CascadePathHop hop,
        string hopAlias,
        string prevAlias,
        string expectedParentSchema,
        string expectedParentTable
    )
    {
        sql.Append(" JOIN ");
        sql.Append(PostgresBatchSweepEngine.QualifyTable(hop.ChildSchema, hop.ChildTable));
        sql.Append(' ');
        sql.Append(hopAlias);
        sql.Append(" ON ");
        ForeignKeyBlockingSql.AppendColumnJoin(
            sql,
            hopAlias,
            hop.ChildColumns,
            prevAlias,
            hop.ParentColumns
        );

        if (
            !SchemaTableComparer.Equals(
                hop.ParentSchema,
                hop.ParentTable,
                expectedParentSchema,
                expectedParentTable
            )
        )
        {
            ForeignKeyBlockingSql.AppendPartitionSubtreeFilter(
                sql,
                prevAlias,
                hop.ParentSchema,
                hop.ParentTable
            );
        }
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
            && !SchemaTableComparer.Equals(
                leafSchema,
                leafTable,
                descendant.Schema,
                descendant.TableName
            )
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
        ArgumentNullException.ThrowIfNull(entity);

        if (entity.Schema is not null && entity.TableName is not null)
        {
            for (var i = 0; i < entity.PhysicalTables.Count; i++)
            {
                var table = entity.PhysicalTables[i];
                if (
                    SchemaTableComparer.Equals(
                        table.Schema,
                        table.TableName,
                        entity.Schema,
                        entity.TableName
                    )
                )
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
        ArgumentNullException.ThrowIfNull(entity);

        for (var i = 0; i < entity.PhysicalTables.Count; i++)
        {
            var table = entity.PhysicalTables[i];
            if (SchemaTableComparer.Equals(table.Schema, table.TableName, schema, tableName))
            {
                return table;
            }
        }

        if (entity.TptHierarchy is { } hierarchy)
        {
            for (var i = 0; i < hierarchy.OwnedDescendantTables.Count; i++)
            {
                var table = hierarchy.OwnedDescendantTables[i];
                if (SchemaTableComparer.Equals(table.Schema, table.TableName, schema, tableName))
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

    private static CascadeEdgeRoots GetHopRoots(HostDeleteCascadeTarget cascadeTarget, int index)
    {
        if (cascadeTarget.HopRoots is { Count: > 0 } hopRoots && index < hopRoots.Count)
        {
            return hopRoots[index];
        }

        var hop = cascadeTarget.Hops[index];
        return new CascadeEdgeRoots(
            hop.ParentSchema,
            hop.ParentTable,
            hop.ChildSchema,
            hop.ChildTable
        );
    }

    private static CascadeEdgeRoots GetCycleEdgeRoots(
        HostDeleteCascadeTarget cascadeTarget,
        int index
    )
    {
        if (cascadeTarget.CycleEdgeRoots is { Count: > 0 } cycleRoots && index < cycleRoots.Count)
        {
            return cycleRoots[index];
        }

        var edge = cascadeTarget.CycleEdges![index];
        return new CascadeEdgeRoots(
            edge.ParentSchema,
            edge.ParentTable,
            edge.ChildSchema,
            edge.ChildTable
        );
    }

    private static bool IsTptOwningLeaf(
        RetainedEntityMetadata descendant,
        string leafRootSchema,
        string leafRootTable
    ) =>
        descendant.MappingKind == EntityMappingKind.Tpt
        && descendant.Schema is not null
        && descendant.TableName is not null
        && SchemaTableComparer.Equals(
            leafRootSchema,
            leafRootTable,
            descendant.Schema,
            descendant.TableName
        );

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

    private static bool HasAnySelfReferenceHop(IReadOnlyList<CascadePathHop> hops)
    {
        for (var i = 0; i < hops.Count; i++)
        {
            if (hops[i].IsSelfReference)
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

    private sealed record CyclicCascadeEdge(int FromNodeId, int ToNodeId, CascadePathHop Hop);

    private sealed record CyclicCascadePlan(
        IReadOnlyList<(string Schema, string Table)> Nodes,
        int TargetNodeId,
        int LeafNodeId,
        IReadOnlyList<CyclicCascadeEdge> Edges
    );

    private sealed class CyclicCascadeEdgeComparer : IEqualityComparer<CyclicCascadeEdge>
    {
        public static readonly CyclicCascadeEdgeComparer Instance = new();

        public bool Equals(CyclicCascadeEdge? x, CyclicCascadeEdge? y)
        {
            if (ReferenceEquals(x, y))
            {
                return true;
            }

            if (x is null || y is null)
            {
                return false;
            }

            return x.FromNodeId == y.FromNodeId
                && x.ToNodeId == y.ToNodeId
                && x.Hop.IsSelfReference == y.Hop.IsSelfReference
                && SchemaTableComparer.Equals(
                    x.Hop.ChildSchema,
                    x.Hop.ChildTable,
                    y.Hop.ChildSchema,
                    y.Hop.ChildTable
                )
                && SchemaTableComparer.Equals(
                    x.Hop.ParentSchema,
                    x.Hop.ParentTable,
                    y.Hop.ParentSchema,
                    y.Hop.ParentTable
                )
                && ColumnsEqual(x.Hop.ChildColumns, y.Hop.ChildColumns)
                && ColumnsEqual(x.Hop.ParentColumns, y.Hop.ParentColumns);
        }

        public int GetHashCode(CyclicCascadeEdge obj)
        {
            var hash = new HashCode();
            hash.Add(obj.FromNodeId);
            hash.Add(obj.ToNodeId);
            hash.Add(obj.Hop.IsSelfReference);
            hash.Add(obj.Hop.ChildSchema, StringComparer.Ordinal);
            hash.Add(obj.Hop.ChildTable, StringComparer.Ordinal);
            hash.Add(obj.Hop.ParentSchema, StringComparer.Ordinal);
            hash.Add(obj.Hop.ParentTable, StringComparer.Ordinal);
            for (var i = 0; i < obj.Hop.ChildColumns.Count; i++)
            {
                hash.Add(obj.Hop.ChildColumns[i], StringComparer.Ordinal);
            }

            for (var i = 0; i < obj.Hop.ParentColumns.Count; i++)
            {
                hash.Add(obj.Hop.ParentColumns[i], StringComparer.Ordinal);
            }

            return hash.ToHashCode();
        }

        private static bool ColumnsEqual(IReadOnlyList<string> left, IReadOnlyList<string> right)
        {
            if (left.Count != right.Count)
            {
                return false;
            }

            for (var i = 0; i < left.Count; i++)
            {
                if (!string.Equals(left[i], right[i], StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }
    }
}
