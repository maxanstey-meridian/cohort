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
using Microsoft.EntityFrameworkCore;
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

        var enlisted =
            dbContext.Database.CurrentTransaction is null && unitOfWork.Transaction is not null;
        var disableAutoTransaction =
            !enlisted
            && unitOfWork.HasCallerTransaction
            && dbContext.Database.CurrentTransaction is null
            && unitOfWork.Transaction is null;
        var previousAutoTransactionBehavior = dbContext.Database.AutoTransactionBehavior;

        if (enlisted)
        {
            await dbContext
                .Database.UseTransactionAsync(unitOfWork.Transaction, cancellationToken)
                .ConfigureAwait(false);
        }
        else if (disableAutoTransaction)
        {
            dbContext.Database.AutoTransactionBehavior = AutoTransactionBehavior.Never;
        }

        var caughtHoldGuard = false;
        try
        {
            await deleteAction(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsHoldGuardException(ex))
        {
            caughtHoldGuard = true;
        }
        finally
        {
            if (disableAutoTransaction)
            {
                dbContext.Database.AutoTransactionBehavior = previousAutoTransactionBehavior;
            }

            if (enlisted)
            {
                await dbContext
                    .Database.UseTransactionAsync(null, CancellationToken.None)
                    .ConfigureAwait(false);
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

            var entity = target.Entity;
            var isTenanted =
                !entity.IsTenantless
                && entity.TenantColumn is not null
                && target.Row.TenantId is not null;

            switch (entity.MappingKind)
            {
                case EntityMappingKind.Tpc:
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
                        }
                    }

                    break;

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
                    }

                    break;

                default:
                    if (entity.PhysicalTables.Count == 0)
                    {
                        break;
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
                    }

                    break;
            }
        }

        return locked;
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

        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(entity, hierarchy, isTenanted);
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
                        SchemaTableEquals(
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
            var descendantsToLock = ExpandOwnedDescendantsToLock(hierarchy, referencedDescendants);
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
                if (!SchemaTableEquals(link.ChildSchema, link.ChildTable, childSchema, childTable))
                {
                    continue;
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var candidate = hierarchy.OwnedDescendantTables[j];
                    if (
                        SchemaTableEquals(
                            candidate.Schema,
                            candidate.TableName,
                            link.ParentSchema,
                            link.ParentTable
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

                var binding = ResolveTargetBinding(
                    locked,
                    cascadeTarget.TargetSchema,
                    cascadeTarget.TargetTable
                );
                if (binding is not { } targetBinding)
                {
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
        TargetTableBinding targetBinding,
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

            var expectedParentSchema =
                h == 0 ? cascadeTarget.TargetSchema : cascadeTarget.Hops[h - 1].ChildSchema;
            var expectedParentTable =
                h == 0 ? cascadeTarget.TargetTable : cascadeTarget.Hops[h - 1].ChildTable;
            if (
                !SchemaTableEquals(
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

        var leafAlias = $"h{depth.ToString(CultureInfo.InvariantCulture)}";
        var lockTargets = new List<string> { leafAlias };
        if (descendantForLock is { MappingKind: EntityMappingKind.Tpt, TptHierarchy: not null } tpt)
        {
            var leafHop = cascadeTarget.Hops[depth];
            AppendTptDescendantLockJoins(
                sql,
                leafAlias,
                leafHop.ChildSchema,
                leafHop.ChildTable,
                tpt,
                lockTargets
            );
        }

        sql.Append(" WHERE p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid FOR UPDATE OF ");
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
        TargetTableBinding targetBinding,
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
        var lockLeafSql = $"""
            SELECT lock_t.tableoid::text, lock_t.ctid::text
            FROM unnest(@rowOids, @rowCtids) AS u(row_tableoid, row_ctid)
            JOIN {qualifiedLeaf} lock_t
              ON lock_t.tableoid = u.row_tableoid::oid
             AND lock_t.ctid = u.row_ctid::tid
            ORDER BY lock_t.tableoid, lock_t.ctid
            FOR UPDATE OF lock_t;
            """;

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

            await using var lockCmd = new NpgsqlCommand(
                lockLeafSql,
                unitOfWork.Connection,
                unitOfWork.Transaction
            );
            lockCmd.Parameters.Add(
                new NpgsqlParameter("rowOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                {
                    Value = newOids.ToArray(),
                }
            );
            lockCmd.Parameters.Add(
                new NpgsqlParameter("rowCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                {
                    Value = newCtids.ToArray(),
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

        if (
            lockedTuples.Count == 0
            || descendantForLock
                is not { MappingKind: EntityMappingKind.Tpt, TptHierarchy: not null } tpt
        )
        {
            return;
        }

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
            leafHop.ChildSchema,
            leafHop.ChildTable,
            tpt,
            tptLockTargets
        );

        if (tptLockTargets.Count == 0)
        {
            return;
        }

        tptLockSql.Append(" FOR UPDATE OF ");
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
        var legalMinCutoff = locked.Target.LegalMinCutoff;

        if (locked.TptPlan is { } plan)
        {
            var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(
                cohortSchema,
                plan.QuotedPkOnT
            );
            var activeHoldPredicate = holdSqlContract.ActiveHoldExistsPredicate(
                cohortSchema,
                "@entityId",
                keyTextExpr,
                "@asOf"
            );
            var protectionPredicate = legalMinCutoff is not null
                ? $"({activeHoldPredicate}) OR ({plan.AnchorExpr} IS NOT NULL AND {plan.AnchorExpr} > @legalMinCutoff)"
                : activeHoldPredicate;

            await using var tptCmd = new NpgsqlCommand(
                $"""
                SELECT EXISTS (
                    SELECT 1
                    FROM {plan.QualifiedOwningTable} t
                    {plan.AncestorJoinClause}
                    WHERE t.tableoid = @tableOid::oid
                      AND t.ctid = @ctid::tid
                      AND ({protectionPredicate})
                );
                """,
                unitOfWork.Connection,
                unitOfWork.Transaction
            );
            tptCmd.Parameters.Add(
                new NpgsqlParameter("tableOid", NpgsqlDbType.Text) { Value = locked.TableOid }
            );
            tptCmd.Parameters.Add(
                new NpgsqlParameter("ctid", NpgsqlDbType.Text) { Value = locked.Ctid }
            );
            tptCmd.Parameters.Add(
                new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entity.EntityId }
            );
            tptCmd.Parameters.Add(
                new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
            );
            if (legalMinCutoff is not null)
            {
                tptCmd.Parameters.Add(
                    PostgresParameterBinder.CreateCutoffParameter(
                        plan.AnchorColumn,
                        legalMinCutoff.CutoffUtc,
                        legalMinCutoff.CutoffDate,
                        "legalMinCutoff"
                    )
                );
            }

            return await ExecuteExistsAsync(tptCmd, cancellationToken).ConfigureAwait(false);
        }

        var physical = locked.PhysicalTarget;
        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(
            physical.Schema,
            physical.TableName
        );
        var quotedPkOnT = new string[physical.PrimaryKeyColumns.Count];
        for (var i = 0; i < physical.PrimaryKeyColumns.Count; i++)
        {
            quotedPkOnT[i] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(physical.PrimaryKeyColumns[i].ColumnName)}";
        }

        var singleKeyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(
            cohortSchema,
            quotedPkOnT
        );
        var singleActiveHoldPredicate = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "@entityId",
            singleKeyTextExpr,
            "@asOf"
        );
        var anchorColumn = physical.AnchorColumn ?? entity.AnchorColumn;
        var quotedAnchor = $"t.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";
        var singleProtectionPredicate = legalMinCutoff is not null
            ? $"({singleActiveHoldPredicate}) OR ({quotedAnchor} IS NOT NULL AND {quotedAnchor} > @legalMinCutoff)"
            : singleActiveHoldPredicate;

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT EXISTS (
                SELECT 1
                FROM {qualifiedTable} t
                WHERE t.tableoid = @tableOid::oid
                  AND t.ctid = @ctid::tid
                  AND ({singleProtectionPredicate})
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

            var binding = ResolveTargetBinding(
                locked,
                cascadeTarget.TargetSchema,
                cascadeTarget.TargetTable
            );
            if (binding is not { } targetBinding)
            {
                continue;
            }

            var protectedFound = HasAnySelfReferenceHop(cascadeTarget.Hops)
                ? await IsRecursiveCascadeDescendantProtectedAsync(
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
                    .ConfigureAwait(false)
                : await IsFlatCascadeDescendantProtectedAsync(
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

            if (protectedFound)
            {
                return true;
            }
        }

        return false;
    }

    private async Task<bool> IsFlatCascadeDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        TargetTableBinding targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        CancellationToken cancellationToken
    )
    {
        var descendant = cascadeTarget.DescendantEntity;
        var lastIndex = cascadeTarget.Hops.Count - 1;
        var lastHop = cascadeTarget.Hops[lastIndex];
        var isTptOwningLeaf =
            descendant.MappingKind == EntityMappingKind.Tpt
            && descendant.Schema is not null
            && descendant.TableName is not null
            && SchemaTableEquals(
                lastHop.ChildSchema,
                lastHop.ChildTable,
                descendant.Schema,
                descendant.TableName
            );

        var sql = new StringBuilder();
        sql.Append("SELECT EXISTS (SELECT 1 FROM ");
        sql.Append(qualifiedOwning);
        sql.Append(" p");

        if (!string.IsNullOrEmpty(targetBinding.JoinClause))
        {
            sql.Append(' ');
            sql.Append(targetBinding.JoinClause);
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

            var expectedParentSchema =
                h == 0 ? cascadeTarget.TargetSchema : cascadeTarget.Hops[h - 1].ChildSchema;
            var expectedParentTable =
                h == 0 ? cascadeTarget.TargetTable : cascadeTarget.Hops[h - 1].ChildTable;
            if (
                !SchemaTableEquals(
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

        var leafAlias = isTptOwningLeaf
            ? "t"
            : $"h{lastIndex.ToString(CultureInfo.InvariantCulture)}";

        var clause = BuildDescendantProtectionClause(
            cohortSchema,
            descendant,
            lastHop.ChildSchema,
            lastHop.ChildTable,
            leafAlias,
            isTptOwningLeaf,
            cascadeTarget.LegalMinCutoff
        );

        if (!string.IsNullOrEmpty(clause.ExtraJoinsSql))
        {
            sql.Append(' ');
            sql.Append(clause.ExtraJoinsSql);
        }

        sql.Append(" WHERE p.tableoid = @tableOid::oid AND p.ctid = @ctid::tid");
        for (var p = 0; p < clause.FilterPredicates.Count; p++)
        {
            sql.Append(" AND ");
            sql.Append(clause.FilterPredicates[p]);
        }

        sql.Append(" AND (");
        sql.Append(clause.ProtectionPredicate);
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
        if (cascadeTarget.LegalMinCutoff is not null)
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

    private async Task<bool> IsRecursiveCascadeDescendantProtectedAsync(
        PostgresUnitOfWork unitOfWork,
        string cohortSchema,
        DateTimeOffset asOfUtc,
        string qualifiedOwning,
        string tableOid,
        string ctid,
        TargetTableBinding targetBinding,
        HostDeleteCascadeTarget cascadeTarget,
        CancellationToken cancellationToken
    )
    {
        var descendant = cascadeTarget.DescendantEntity;
        var lastIndex = cascadeTarget.Hops.Count - 1;
        var lastHop = cascadeTarget.Hops[lastIndex];
        var isTptOwningLeaf =
            descendant.MappingKind == EntityMappingKind.Tpt
            && descendant.Schema is not null
            && descendant.TableName is not null
            && SchemaTableEquals(
                lastHop.ChildSchema,
                lastHop.ChildTable,
                descendant.Schema,
                descendant.TableName
            );

        var cteSql = BuildRecursiveCascadeCtes(
            qualifiedOwning,
            targetBinding,
            cascadeTarget,
            lastIndex
        );
        var stepName = $"step_{lastIndex.ToString(CultureInfo.InvariantCulture)}";
        var leafAlias = isTptOwningLeaf ? "t" : "leaf";
        var qualifiedLeaf = PostgresBatchSweepEngine.QualifyTable(
            lastHop.ChildSchema,
            lastHop.ChildTable
        );

        var clause = BuildDescendantProtectionClause(
            cohortSchema,
            descendant,
            lastHop.ChildSchema,
            lastHop.ChildTable,
            leafAlias,
            isTptOwningLeaf,
            cascadeTarget.LegalMinCutoff
        );

        var sql = new StringBuilder();
        sql.Append(cteSql);
        sql.Append("\nSELECT EXISTS (SELECT 1 FROM ");
        sql.Append(stepName);
        sql.Append(" leaf_ref JOIN ");
        sql.Append(qualifiedLeaf);
        sql.Append(' ');
        sql.Append(leafAlias);
        sql.Append(" ON ");
        sql.Append(leafAlias);
        sql.Append(".tableoid = leaf_ref.row_tableoid AND ");
        sql.Append(leafAlias);
        sql.Append(".ctid = leaf_ref.row_ctid");

        if (!string.IsNullOrEmpty(clause.ExtraJoinsSql))
        {
            sql.Append(' ');
            sql.Append(clause.ExtraJoinsSql);
        }

        sql.Append(" WHERE (");
        sql.Append(clause.ProtectionPredicate);
        sql.Append(')');
        for (var p = 0; p < clause.FilterPredicates.Count; p++)
        {
            sql.Append(" AND ");
            sql.Append(clause.FilterPredicates[p]);
        }

        sql.Append(");");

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
        if (cascadeTarget.LegalMinCutoff is not null)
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
        HostDeleteLegalMinCutoff? legalMinCutoff
    )
    {
        if (descendant.MappingKind == EntityMappingKind.Tpt && descendant.TptHierarchy is { } tpt)
        {
            var descPlan = TptSqlPlanBuilder.BuildTptSqlPlan(descendant, tpt, isTenanted: false);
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
                "@descEntityId",
                tptKeyTextExpr,
                "@asOf"
            );
            var tptProtection = legalMinCutoff is not null
                ? $"({tptActiveHold}) OR ({descPlan.AnchorExpr} IS NOT NULL AND {descPlan.AnchorExpr} > @legalMinCutoff)"
                : tptActiveHold;

            return new DescendantProtectionClause(
                ExtraJoinsSql: extraJoins.ToString(),
                FilterPredicates: descPlan.ExcludedPredicates,
                ProtectionPredicate: tptProtection,
                AnchorColumn: descPlan.AnchorColumn,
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
            "@descEntityId",
            keyTextExpr,
            "@asOf"
        );
        var anchorColumn = physical.AnchorColumn ?? descendant.AnchorColumn;
        var quotedAnchor =
            $"{leafAlias}.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";
        var protection = legalMinCutoff is not null
            ? $"({activeHold}) OR ({quotedAnchor} IS NOT NULL AND {quotedAnchor} > @legalMinCutoff)"
            : activeHold;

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
            ProtectionPredicate: protection,
            AnchorColumn: anchorColumn,
            TphFilter: tphFilter
        );
    }

    private static string BuildRecursiveCascadeCtes(
        string qualifiedOwning,
        TargetTableBinding targetBinding,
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
                    " prev_t ON prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid JOIN "
                );
                sb.Append(qualifiedChild);
                sb.Append(" c ON ");
                ForeignKeyBlockingSql.AppendColumnJoin(
                    sb,
                    "c",
                    hop.ChildColumns,
                    "prev_t",
                    hop.ParentColumns
                );

                if (!SchemaTableEquals(hop.ParentSchema, hop.ParentTable, prevSchema, prevTable))
                {
                    ForeignKeyBlockingSql.AppendPartitionSubtreeFilter(
                        sb,
                        "prev_t",
                        hop.ParentSchema,
                        hop.ParentTable
                    );
                }
            }
            else
            {
                sb.Append("SELECT c.tableoid, c.ctid FROM ");
                sb.Append(prevCte);
                sb.Append(" prev_ref JOIN ");
                sb.Append(qualifiedPrev);
                sb.Append(
                    " prev_t ON prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid JOIN "
                );
                sb.Append(qualifiedChild);
                sb.Append(" c ON ");
                ForeignKeyBlockingSql.AppendColumnJoin(
                    sb,
                    "c",
                    hop.ChildColumns,
                    "prev_t",
                    hop.ParentColumns
                );

                if (!SchemaTableEquals(hop.ParentSchema, hop.ParentTable, prevSchema, prevTable))
                {
                    ForeignKeyBlockingSql.AppendPartitionSubtreeFilter(
                        sb,
                        "prev_t",
                        hop.ParentSchema,
                        hop.ParentTable
                    );
                }

                sb.Append(" AND (c.tableoid, c.ctid) <> (prev_t.tableoid, prev_t.ctid)");

                sb.Append(" UNION SELECT c.tableoid, c.ctid FROM ");
                sb.Append(stepName);
                sb.Append(" prev_ref JOIN ");
                sb.Append(qualifiedChild);
                sb.Append(
                    " prev_t ON prev_t.tableoid = prev_ref.row_tableoid AND prev_t.ctid = prev_ref.row_ctid JOIN "
                );
                sb.Append(qualifiedChild);
                sb.Append(" c ON ");
                ForeignKeyBlockingSql.AppendColumnJoin(
                    sb,
                    "c",
                    hop.ChildColumns,
                    "prev_t",
                    hop.ParentColumns
                );

                if (
                    !SchemaTableEquals(
                        hop.ParentSchema,
                        hop.ParentTable,
                        hop.ChildSchema,
                        hop.ChildTable
                    )
                )
                {
                    ForeignKeyBlockingSql.AppendPartitionSubtreeFilter(
                        sb,
                        "prev_t",
                        hop.ParentSchema,
                        hop.ParentTable
                    );
                }

                sb.Append(" AND (c.tableoid, c.ctid) <> (prev_t.tableoid, prev_t.ctid)");
            }

            sb.Append(')');
        }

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
        string[] owningPkExprs;

        if (
            descendant.Schema is not null
            && descendant.TableName is not null
            && !SchemaTableEquals(leafSchema, leafTable, descendant.Schema, descendant.TableName)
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

        owningPkExprs = new string[descendant.PrimaryKeyColumns.Count];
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

    private static TargetTableBinding? ResolveTargetBinding(
        LockedTargetRow locked,
        string targetSchema,
        string targetTable
    )
    {
        if (
            SchemaTableEquals(
                targetSchema,
                targetTable,
                locked.PhysicalTarget.Schema,
                locked.PhysicalTarget.TableName
            )
        )
        {
            return new TargetTableBinding("p", string.Empty);
        }

        var entity = locked.Target.Entity;
        if (entity.TptHierarchy is not { } hierarchy)
        {
            return null;
        }

        PhysicalTableTarget? matched = null;
        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            if (SchemaTableEquals(targetSchema, targetTable, ancestor.Schema, ancestor.TableName))
            {
                matched = ancestor;
                break;
            }
        }

        if (matched is null)
        {
            for (var i = 0; i < hierarchy.OwnedDescendantTables.Count; i++)
            {
                var owned = hierarchy.OwnedDescendantTables[i];
                if (SchemaTableEquals(targetSchema, targetTable, owned.Schema, owned.TableName))
                {
                    matched = owned;
                    break;
                }
            }
        }

        if (matched is null)
        {
            return null;
        }

        var pkOnP = new string[entity.PrimaryKeyColumns.Count];
        for (var k = 0; k < entity.PrimaryKeyColumns.Count; k++)
        {
            pkOnP[k] =
                $"p.{CohortHoldGuardSql.QuoteIdentifier(entity.PrimaryKeyColumns[k].ColumnName)}";
        }

        var joinCond = TptSqlPlanBuilder.BuildTptPkJoin("tgt", matched.PrimaryKeyColumns, pkOnP);
        var qualifiedTarget = PostgresBatchSweepEngine.QualifyTable(
            matched.Schema,
            matched.TableName
        );
        return new TargetTableBinding("tgt", $"JOIN {qualifiedTarget} tgt ON {joinCond}");
    }

    private static PhysicalTableTarget ResolveOwningPhysicalTable(RetainedEntityMetadata entity)
    {
        for (var i = 0; i < entity.PhysicalTables.Count; i++)
        {
            var table = entity.PhysicalTables[i];
            if (
                entity.Schema is not null
                && entity.TableName is not null
                && SchemaTableEquals(table.Schema, table.TableName, entity.Schema, entity.TableName)
            )
            {
                return table;
            }
        }

        return entity.PhysicalTables[0];
    }

    private static PhysicalTableTarget ResolvePhysicalTable(
        RetainedEntityMetadata entity,
        string schema,
        string tableName
    )
    {
        for (var i = 0; i < entity.PhysicalTables.Count; i++)
        {
            var table = entity.PhysicalTables[i];
            if (SchemaTableEquals(table.Schema, table.TableName, schema, tableName))
            {
                return table;
            }
        }

        if (entity.TptHierarchy is { } hierarchy)
        {
            for (var i = 0; i < hierarchy.OwnedDescendantTables.Count; i++)
            {
                var table = hierarchy.OwnedDescendantTables[i];
                if (SchemaTableEquals(table.Schema, table.TableName, schema, tableName))
                {
                    return table;
                }
            }
        }

        return entity.PhysicalTables[0];
    }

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

    private static bool SchemaTableEquals(
        string schemaA,
        string tableA,
        string schemaB,
        string tableB
    ) => SchemaTableComparer.Instance.Equals((schemaA, tableA), (schemaB, tableB));

    private sealed record LockedTargetRow(
        HostDeleteTargetRow Target,
        PhysicalTableTarget PhysicalTarget,
        string TableOid,
        string Ctid,
        TptSqlPlan? TptPlan
    );

    private sealed record TargetTableBinding(string Alias, string JoinClause);

    private sealed record DescendantProtectionClause(
        string ExtraJoinsSql,
        IReadOnlyList<string> FilterPredicates,
        string ProtectionPredicate,
        ColumnMetadata AnchorColumn,
        TphFilterMetadata? TphFilter
    );
}
