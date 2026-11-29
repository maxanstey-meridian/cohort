using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application;

internal sealed record PlannedHostDeleteCascadeEdge(
    int FromNodeId,
    int ToNodeId,
    CascadePathHop Hop
);

internal sealed record PlannedHostDeleteCascadeDescendant(
    int NodeId,
    RetainedEntityMetadata DescendantEntity
);

internal sealed record PlannedHostDeleteCascadeGraph(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<(string Schema, string Table)> Nodes,
    int TargetNodeId,
    IReadOnlyList<PlannedHostDeleteCascadeEdge> Edges,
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
            foreach (var ownedTable in EnumerateOwnedTables(entity))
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

    private static IEnumerable<(string Schema, string Table)> EnumerateOwnedTables(
        RetainedEntityMetadata entity
    )
    {
        if (entity.TptHierarchy is not null)
        {
            if (entity.Schema is not null && entity.TableName is not null)
            {
                yield return (entity.Schema, entity.TableName);
            }

            foreach (var ownedDescendant in entity.TptHierarchy.OwnedDescendantTables)
            {
                yield return (ownedDescendant.Schema, ownedDescendant.TableName);
            }

            yield break;
        }

        foreach (var physicalTable in entity.PhysicalTables)
        {
            yield return (physicalTable.Schema, physicalTable.TableName);
        }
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
            list.Sort(CompareEdges);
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
            ? new HashSet<(string Schema, string Table)>(EnumerateOwnedTables(targetEntity))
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

        var seenEdges = new HashSet<PlannedHostDeleteCascadeEdge>(
            PlannedCascadeEdgeComparer.Instance
        );
        var plannedEdges = new List<PlannedHostDeleteCascadeEdge>();
        foreach (var (from, to, edge) in forwardEdges)
        {
            if (!canReachDescendant.Contains(from) || !canReachDescendant.Contains(to))
            {
                continue;
            }

            var hop = CreateHop(edge, isSelfRef: from == to);
            var plannedEdge = new PlannedHostDeleteCascadeEdge(
                nodeIdByTable[from],
                nodeIdByTable[to],
                hop
            );
            if (seenEdges.Add(plannedEdge))
            {
                plannedEdges.Add(plannedEdge);
            }
        }

        plannedEdges.Sort(ComparePlannedEdges);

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

    private static CascadePathHop CreateHop(ForeignKeyEdge edge, bool isSelfRef) =>
        new(
            edge.ChildSchema,
            edge.ChildTable,
            edge.ChildColumns,
            edge.ParentSchema,
            edge.ParentTable,
            edge.ParentColumns,
            isSelfRef
        );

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

    private static int CompareEdges(ForeignKeyEdge left, ForeignKeyEdge right)
    {
        var cmp = StringComparer.Ordinal.Compare(left.ChildSchema, right.ChildSchema);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.ChildTable, right.ChildTable);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = CompareStringLists(left.ChildColumns, right.ChildColumns);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.ConstraintName, right.ConstraintName);
        if (cmp != 0)
        {
            return cmp;
        }

        return left.ConstraintOid.CompareTo(right.ConstraintOid);
    }

    private static int ComparePlannedEdges(
        PlannedHostDeleteCascadeEdge left,
        PlannedHostDeleteCascadeEdge right
    )
    {
        var cmp = left.FromNodeId.CompareTo(right.FromNodeId);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = left.ToNodeId.CompareTo(right.ToNodeId);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.Hop.ChildSchema, right.Hop.ChildSchema);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.Hop.ChildTable, right.Hop.ChildTable);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = CompareStringLists(left.Hop.ChildColumns, right.Hop.ChildColumns);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.Hop.ParentSchema, right.Hop.ParentSchema);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.Hop.ParentTable, right.Hop.ParentTable);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = CompareStringLists(left.Hop.ParentColumns, right.Hop.ParentColumns);
        if (cmp != 0)
        {
            return cmp;
        }

        return left.Hop.IsSelfReference.CompareTo(right.Hop.IsSelfReference);
    }

    private static int CompareStringLists(IReadOnlyList<string> left, IReadOnlyList<string> right)
    {
        var minCount = Math.Min(left.Count, right.Count);
        for (var i = 0; i < minCount; i++)
        {
            var cmp = StringComparer.Ordinal.Compare(left[i], right[i]);
            if (cmp != 0)
            {
                return cmp;
            }
        }

        return left.Count.CompareTo(right.Count);
    }

    private sealed class PlannedCascadeEdgeComparer
        : IEqualityComparer<PlannedHostDeleteCascadeEdge>
    {
        public static readonly PlannedCascadeEdgeComparer Instance = new();

        public bool Equals(PlannedHostDeleteCascadeEdge? x, PlannedHostDeleteCascadeEdge? y)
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
                && (x.Hop.ChildSchema, x.Hop.ChildTable) == (y.Hop.ChildSchema, y.Hop.ChildTable)
                && (x.Hop.ParentSchema, x.Hop.ParentTable)
                    == (y.Hop.ParentSchema, y.Hop.ParentTable)
                && x.Hop.ChildColumns.SequenceEqual(y.Hop.ChildColumns, StringComparer.Ordinal)
                && x.Hop.ParentColumns.SequenceEqual(y.Hop.ParentColumns, StringComparer.Ordinal);
        }

        public int GetHashCode(PlannedHostDeleteCascadeEdge obj)
        {
            var hash = new HashCode();
            hash.Add(obj.FromNodeId);
            hash.Add(obj.ToNodeId);
            hash.Add(obj.Hop.IsSelfReference);
            hash.Add(obj.Hop.ChildSchema, StringComparer.Ordinal);
            hash.Add(obj.Hop.ChildTable, StringComparer.Ordinal);
            hash.Add(obj.Hop.ParentSchema, StringComparer.Ordinal);
            hash.Add(obj.Hop.ParentTable, StringComparer.Ordinal);
            foreach (var col in obj.Hop.ChildColumns)
            {
                hash.Add(col, StringComparer.Ordinal);
            }

            foreach (var col in obj.Hop.ParentColumns)
            {
                hash.Add(col, StringComparer.Ordinal);
            }

            return hash.ToHashCode();
        }
    }
}
