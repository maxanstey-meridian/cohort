using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application;

internal sealed record PlannedHostDeleteCascadeDescendant(
    int NodeId,
    RetainedEntityMetadata DescendantEntity
);

internal sealed record PlannedHostDeleteCascadeGraph(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<(string Schema, string Table)> Nodes,
    int TargetNodeId,
    IReadOnlyList<CascadeGraphEdge> Edges,
    IReadOnlyList<PlannedHostDeleteCascadeDescendant> Descendants
);

/// <summary>
/// Plans the partition-root-keyed <c>ON DELETE CASCADE</c> reachability graph from a host-deleted
/// target table to retained descendants (including cycles, self-references, and unmarked
/// intermediates). Exists alongside database <c>CH001</c> hold triggers because triggers cannot
/// evaluate dynamic <c>LegalMin</c> rules from
/// <see cref="Cohort.Application.IRetentionRuleProvider"/>.
/// </summary>
internal static class HostDeleteCascadePlanner
{
    internal static IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadeGraph>> Plan(
        IReadOnlyCollection<RetainedEntityMetadata> targetEntities,
        IRetentionRegistry registry,
        IReadOnlyList<ForeignKeyEdge> edges
    )
    {
        var ownedTableMap = BuildOwnedTableMap(registry.Entities);
        var incomingCascadeByParentRoot = BuildIncomingCascadeEdgeIndex(edges);

        var plans = new Dictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadeGraph>>(
            targetEntities.Count
        );
        foreach (var targetEntity in targetEntities)
        {
            plans[targetEntity.EntityId] = PlanForEntity(
                targetEntity,
                ownedTableMap,
                incomingCascadeByParentRoot
            );
        }

        return plans;
    }

    private static Dictionary<
        (string Schema, string Table),
        List<RetainedEntityMetadata>
    > BuildOwnedTableMap(IReadOnlyList<RetainedEntityMetadata> entities)
    {
        var map = new Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>>();
        foreach (var entity in entities)
        {
            var seenForEntity = new HashSet<(string Schema, string Table)>();
            foreach (var ownedTable in entity.EnumerateOwnedTables())
            {
                if (!seenForEntity.Add(ownedTable))
                {
                    continue;
                }

                if (!map.TryGetValue(ownedTable, out var owners))
                {
                    owners = [];
                    map[ownedTable] = owners;
                }

                owners.Add(entity);
            }
        }

        foreach (var owners in map.Values)
        {
            owners.Sort(
                static (left, right) =>
                    StringComparer.Ordinal.Compare(
                        left.EntityId.ToString("D"),
                        right.EntityId.ToString("D")
                    )
            );
        }

        return map;
    }

    private static Dictionary<
        (string Schema, string Table),
        List<ForeignKeyEdge>
    > BuildIncomingCascadeEdgeIndex(IReadOnlyList<ForeignKeyEdge> edges)
    {
        var index = new Dictionary<(string Schema, string Table), List<ForeignKeyEdge>>();
        foreach (var edge in edges)
        {
            if (edge.DeleteAction != ForeignKeyDeleteAction.Cascade)
            {
                continue;
            }

            var parentRoot = (edge.ParentRootSchema, edge.ParentRootTable);
            if (!index.TryGetValue(parentRoot, out var list))
            {
                list = [];
                index[parentRoot] = list;
            }

            list.Add(edge);
        }

        foreach (var list in index.Values)
        {
            list.Sort(ForeignKeyEdge.Compare);
        }

        return index;
    }

    private static List<PlannedHostDeleteCascadeGraph> PlanForEntity(
        RetainedEntityMetadata targetEntity,
        Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>> ownedTableMap,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingCascadeByParentRoot
    )
    {
        var results = new List<PlannedHostDeleteCascadeGraph>();
        var seenStartTables = new HashSet<(string Schema, string Table)>();
        var tptLinks = targetEntity.TptHierarchy?.InheritanceLinks ?? [];
        var selfOwnedTptTables = targetEntity.TptHierarchy is not null
            ? new HashSet<(string Schema, string Table)>(targetEntity.EnumerateOwnedTables())
            : null;

        foreach (var physicalTable in targetEntity.PhysicalTables)
        {
            var startKey = (physicalTable.Schema, physicalTable.TableName);
            if (!seenStartTables.Add(startKey))
            {
                continue;
            }

            var graph = PlanForStartTable(
                startKey,
                tptLinks,
                selfOwnedTptTables,
                ownedTableMap,
                incomingCascadeByParentRoot
            );
            if (graph is not null)
            {
                results.Add(graph);
            }
        }

        results.Sort(
            static (left, right) =>
            {
                var cmp = StringComparer.Ordinal.Compare(left.TargetSchema, right.TargetSchema);
                return cmp != 0
                    ? cmp
                    : StringComparer.Ordinal.Compare(left.TargetTable, right.TargetTable);
            }
        );
        return results;
    }

    private static PlannedHostDeleteCascadeGraph? PlanForStartTable(
        (string Schema, string Table) startKey,
        IReadOnlyList<TptInheritanceLink> tptLinks,
        HashSet<(string Schema, string Table)>? selfOwnedTptTables,
        Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>> ownedTableMap,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingCascadeByParentRoot
    )
    {
        if (!incomingCascadeByParentRoot.ContainsKey(startKey))
        {
            return null;
        }

        var forwardVisited = new HashSet<(string Schema, string Table)> { startKey };
        var reachedByAtLeastOneHop = new HashSet<(string Schema, string Table)>();
        var forwardEdges =
            new List<(
                (string Schema, string Table) From,
                (string Schema, string Table) To,
                ForeignKeyEdge Edge
            )>();
        var forwardQueue = new Queue<(string Schema, string Table)>();
        forwardQueue.Enqueue(startKey);

        while (forwardQueue.Count > 0)
        {
            var current = forwardQueue.Dequeue();
            if (!incomingCascadeByParentRoot.TryGetValue(current, out var outgoing))
            {
                continue;
            }

            foreach (var edge in outgoing)
            {
                if (IsSelfOwnedTptInheritanceLink(tptLinks, selfOwnedTptTables, edge))
                {
                    continue;
                }

                var childRoot = (edge.ChildRootSchema, edge.ChildRootTable);
                reachedByAtLeastOneHop.Add(childRoot);
                forwardEdges.Add((current, childRoot, edge));
                if (forwardVisited.Add(childRoot))
                {
                    forwardQueue.Enqueue(childRoot);
                }
            }
        }

        var descendantNodes = new List<(string Schema, string Table)>();
        foreach (var node in reachedByAtLeastOneHop)
        {
            if (ownedTableMap.ContainsKey(node))
            {
                descendantNodes.Add(node);
            }
        }

        if (descendantNodes.Count == 0)
        {
            return null;
        }

        var reverseAdj =
            new Dictionary<(string Schema, string Table), List<(string Schema, string Table)>>();
        foreach (var (from, to, _) in forwardEdges)
        {
            if (!reverseAdj.TryGetValue(to, out var preds))
            {
                preds = [];
                reverseAdj[to] = preds;
            }

            preds.Add(from);
        }

        var canReachDescendant = new HashSet<(string Schema, string Table)>(descendantNodes);
        var reverseQueue = new Queue<(string Schema, string Table)>(descendantNodes);
        while (reverseQueue.Count > 0)
        {
            var current = reverseQueue.Dequeue();
            if (!reverseAdj.TryGetValue(current, out var preds))
            {
                continue;
            }

            foreach (var pred in preds)
            {
                if (canReachDescendant.Add(pred))
                {
                    reverseQueue.Enqueue(pred);
                }
            }
        }

        var nodes = canReachDescendant.ToList();
        nodes.Sort(
            static (left, right) =>
            {
                var cmp = StringComparer.Ordinal.Compare(left.Schema, right.Schema);
                return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(left.Table, right.Table);
            }
        );

        var nodeIdByTable = new Dictionary<(string Schema, string Table), int>(nodes.Count);
        for (var i = 0; i < nodes.Count; i++)
        {
            nodeIdByTable[nodes[i]] = i;
        }

        var seenEdges = new HashSet<CascadeGraphEdge>();
        var plannedEdges = new List<CascadeGraphEdge>();
        foreach (var (from, to, edge) in forwardEdges)
        {
            if (!canReachDescendant.Contains(from) || !canReachDescendant.Contains(to))
            {
                continue;
            }

            var plannedEdge = new CascadeGraphEdge(
                nodeIdByTable[from],
                nodeIdByTable[to],
                edge.ToCascadePathHop()
            );
            if (seenEdges.Add(plannedEdge))
            {
                plannedEdges.Add(plannedEdge);
            }
        }

        plannedEdges.Sort(CascadeGraphEdge.Compare);

        var descendants = new List<PlannedHostDeleteCascadeDescendant>();
        foreach (var node in descendantNodes)
        {
            var nodeId = nodeIdByTable[node];
            foreach (var owner in ownedTableMap[node])
            {
                descendants.Add(new PlannedHostDeleteCascadeDescendant(nodeId, owner));
            }
        }

        descendants.Sort(
            static (left, right) =>
            {
                var cmp = left.NodeId.CompareTo(right.NodeId);
                return cmp != 0
                    ? cmp
                    : StringComparer.Ordinal.Compare(
                        left.DescendantEntity.EntityId.ToString("D"),
                        right.DescendantEntity.EntityId.ToString("D")
                    );
            }
        );

        return new PlannedHostDeleteCascadeGraph(
            startKey.Schema,
            startKey.Table,
            nodes,
            nodeIdByTable[startKey],
            plannedEdges,
            descendants
        );
    }

    private static bool IsSelfOwnedTptInheritanceLink(
        IReadOnlyList<TptInheritanceLink> links,
        HashSet<(string Schema, string Table)>? selfOwnedTptTables,
        ForeignKeyEdge edge
    )
    {
        if (links.Count == 0 || selfOwnedTptTables is null || selfOwnedTptTables.Count == 0)
        {
            return false;
        }

        if (!selfOwnedTptTables.Contains((edge.ChildRootSchema, edge.ChildRootTable)))
        {
            return false;
        }

        for (var i = 0; i < links.Count; i++)
        {
            var link = links[i];
            if (
                (edge.ChildSchema, edge.ChildTable) == (link.ChildSchema, link.ChildTable)
                && (edge.ParentSchema, edge.ParentTable) == (link.ParentSchema, link.ParentTable)
                && edge.ChildColumns.SequenceEqual(link.ChildPkColumns, StringComparer.Ordinal)
                && edge.ParentColumns.SequenceEqual(link.ParentPkColumns, StringComparer.Ordinal)
            )
            {
                return true;
            }
        }

        return false;
    }
}
