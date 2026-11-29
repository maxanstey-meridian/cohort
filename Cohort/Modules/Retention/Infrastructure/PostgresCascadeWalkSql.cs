using System.Globalization;
using System.Text;
using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Contracts;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

/// <summary>
/// Shared PostgreSQL recursive cascade-walk CTE builder and fixpoint <c>FOR UPDATE</c> row locker
/// used by both <see cref="PostgresHostDeleteGuardStore"/> and
/// <see cref="PostgresPurgeBatchStore"/>.
/// </summary>
internal static class PostgresCascadeWalkSql
{
    internal static string BuildCascadeWalkCte(
        string seedSql,
        IReadOnlyList<(string Schema, string Table)> nodes,
        IReadOnlyList<CascadeGraphEdge> edges
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(seedSql);
        ArgumentNullException.ThrowIfNull(nodes);
        ArgumentNullException.ThrowIfNull(edges);

        var sb = new StringBuilder();
        sb.Append("WITH RECURSIVE cascade_walk(node_id, row_tableoid, row_ctid, is_seed) AS (");
        sb.Append(seedSql);
        sb.Append(
            " UNION SELECT next_row.node_id, next_row.row_tableoid, next_row.row_ctid, FALSE FROM cascade_walk prev_ref CROSS JOIN LATERAL ("
        );

        for (var i = 0; i < edges.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(" UNION ALL ");
            }

            var edge = edges[i];
            var (fromSchema, fromTable) = nodes[edge.FromNodeId];
            var qualifiedFrom = PostgresRowLocatorSql.QualifyTable(fromSchema, fromTable);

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

    internal static string BuildLockTuplesSql(string qualifiedTable) => $"""
        SELECT lock_t.tableoid::text, lock_t.ctid::text
        FROM unnest(@rowOids, @rowCtids) AS u(row_tableoid, row_ctid)
        JOIN {qualifiedTable} lock_t
          ON lock_t.tableoid = u.row_tableoid::oid
         AND lock_t.ctid = u.row_ctid::tid
        ORDER BY lock_t.tableoid, lock_t.ctid
        FOR UPDATE OF lock_t;
        """;

    internal static async Task<
        HashSet<(int NodeId, string TableOid, string Ctid)>
    > LockReachableRowsToFixpointAsync(
        PostgresUnitOfWork unitOfWork,
        string cteSql,
        IReadOnlyList<(string Schema, string Table)> nodes,
        Action<NpgsqlCommand> bindSeedParameters,
        HashSet<int>? nodeIdsToLock,
        CancellationToken cancellationToken
    )
    {
        var lockedTuples = new HashSet<(int NodeId, string TableOid, string Ctid)>();
        if (nodeIdsToLock is { Count: 0 })
        {
            return lockedTuples;
        }

        string findSql;
        if (nodeIdsToLock is null)
        {
            findSql =
                $"{cteSql}\nSELECT DISTINCT node_id, row_tableoid::text, row_ctid::text FROM cascade_walk WHERE NOT is_seed;";
        }
        else
        {
            var sortedNodeIds = nodeIdsToLock.ToList();
            sortedNodeIds.Sort();
            var nodeIdList = string.Join(
                ", ",
                sortedNodeIds.Select(static id => id.ToString(CultureInfo.InvariantCulture))
            );
            findSql =
                $"{cteSql}\nSELECT DISTINCT node_id, row_tableoid::text, row_ctid::text FROM cascade_walk WHERE NOT is_seed AND node_id IN ({nodeIdList});";
        }

        // Loop find + lock until a fresh READ COMMITTED snapshot after locking discovers zero new
        // unlocked tuples. This closes both READ COMMITTED races on recursive cascades:
        // 1) a concurrent UPDATE moving a discovered tuple's ctid causes EvalPlanQual to skip it
        //    on the first pass (it is not added to lockedTuples, so the next pass locks its new
        //    ctid);
        // 2) a concurrent INSERT attaching a child under a not-yet-locked intermediate or
        //    descendant is discovered and locked on the following pass once its parent is pinned
        //    FOR UPDATE.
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
                bindSeedParameters(findCmd);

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
                var (nodeSchema, nodeTable) = nodes[nodeId];
                var qualifiedNode = PostgresRowLocatorSql.QualifyTable(nodeSchema, nodeTable);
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

        return lockedTuples;
    }
}
