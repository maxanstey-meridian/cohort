using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

namespace Cohort.Modules.Retention.Application;

internal sealed record PlannedHostDeleteCascadePath(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<CascadePathHop> Hops,
    RetainedEntityMetadata DescendantEntity,
    IReadOnlyList<CascadePathHop>? CycleEdges = null,
    IReadOnlyList<CascadeEdgeRoots>? HopRoots = null,
    IReadOnlyList<CascadeEdgeRoots>? CycleEdgeRoots = null
)
{
    public IReadOnlyList<CascadePathHop> CycleEdges { get; init; } = CycleEdges ?? [];

    public IReadOnlyList<CascadeEdgeRoots> HopRoots { get; init; } = HopRoots ?? [];

    public IReadOnlyList<CascadeEdgeRoots> CycleEdgeRoots { get; init; } = CycleEdgeRoots ?? [];
}

internal static class HostDeleteCascadePlanner
{
    internal static IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadePath>> Plan(
        IReadOnlyCollection<RetainedEntityMetadata> targetEntities,
        IRetentionRegistry registry,
        IReadOnlyList<ForeignKeyEdge> edges
    )
    {
        ArgumentNullException.ThrowIfNull(targetEntities);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(edges);

        var ownedTableMap = BuildOwnedTableMap(registry.Entities);
        var incomingCascadeByParentRoot = BuildIncomingCascadeEdgeIndex(edges);

        var plans = new Dictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadePath>>(
            targetEntities.Count
        );
        foreach (var targetEntity in targetEntities)
        {
            if (plans.ContainsKey(targetEntity.EntityId))
            {
                continue;
            }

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
        var map = new Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>>(
            SchemaTableComparer.Instance
        );
        foreach (var entity in entities)
        {
            var seenForEntity = new HashSet<(string Schema, string Table)>(
                SchemaTableComparer.Instance
            );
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
        var index = new Dictionary<(string Schema, string Table), List<ForeignKeyEdge>>(
            SchemaTableComparer.Instance
        );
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

    private static List<PlannedHostDeleteCascadePath> PlanForEntity(
        RetainedEntityMetadata targetEntity,
        Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>> ownedTableMap,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingCascadeByParentRoot
    )
    {
        var results = new List<PlannedHostDeleteCascadePath>();
        var seenStartTables = new HashSet<(string Schema, string Table)>(
            SchemaTableComparer.Instance
        );
        var selfOwnedTptTables = BuildSelfOwnedTptTableSet(targetEntity);
        var tptLinks = targetEntity.TptHierarchy?.InheritanceLinks ?? [];

        foreach (var physicalTable in targetEntity.PhysicalTables)
        {
            var startKey = (physicalTable.Schema, physicalTable.TableName);
            if (!seenStartTables.Add(startKey))
            {
                continue;
            }

            if (!incomingCascadeByParentRoot.TryGetValue(startKey, out var directIncoming))
            {
                continue;
            }

            var (nodeToMultiTableScc, sccCycleEdges) = ComputeMultiTableSccs(
                startKey,
                tptLinks,
                selfOwnedTptTables,
                incomingCascadeByParentRoot
            );

            var visitedTables = new HashSet<(string Schema, string Table)>(
                SchemaTableComparer.Instance
            );
            var visitedSelfRefs = new HashSet<(string Schema, string Table)>(
                SchemaTableComparer.Instance
            );
            var currentHops = new List<CascadePathHop>();
            var currentHopRoots = new List<CascadeEdgeRoots>();
            var currentChildRoots = new List<(string Schema, string Table)>();

            foreach (var edge in directIncoming)
            {
                if (IsSelfOwnedTptInheritanceLink(tptLinks, selfOwnedTptTables, edge))
                {
                    continue;
                }

                WalkCascadePath(
                    startKey,
                    edge,
                    tptLinks,
                    selfOwnedTptTables,
                    ownedTableMap,
                    incomingCascadeByParentRoot,
                    nodeToMultiTableScc,
                    sccCycleEdges,
                    visitedTables,
                    visitedSelfRefs,
                    currentHops,
                    currentHopRoots,
                    currentChildRoots,
                    results
                );
            }
        }

        results.Sort(ComparePlannedPaths);
        return results;
    }

    private static (
        Dictionary<(string Schema, string Table), int> NodeToScc,
        IReadOnlyList<(CascadePathHop[] Hops, CascadeEdgeRoots[] Roots)> SccCycleEdges
    ) ComputeMultiTableSccs(
        (string Schema, string Table) startKey,
        IReadOnlyList<TptInheritanceLink> tptLinks,
        HashSet<(string Schema, string Table)> selfOwnedTptTables,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingCascadeByParentRoot
    )
    {
        var nextIndex = 0;
        var indices = new Dictionary<(string Schema, string Table), int>(
            SchemaTableComparer.Instance
        );
        var lowlinks = new Dictionary<(string Schema, string Table), int>(
            SchemaTableComparer.Instance
        );
        var onStack = new HashSet<(string Schema, string Table)>(SchemaTableComparer.Instance);
        var stack = new Stack<(string Schema, string Table)>();
        var nodeToScc = new Dictionary<(string Schema, string Table), int>(
            SchemaTableComparer.Instance
        );
        var multiTableSccs = new List<HashSet<(string Schema, string Table)>>();

        void StrongConnect((string Schema, string Table) node)
        {
            indices[node] = nextIndex;
            lowlinks[node] = nextIndex;
            nextIndex++;
            stack.Push(node);
            onStack.Add(node);

            if (incomingCascadeByParentRoot.TryGetValue(node, out var outgoing))
            {
                foreach (var edge in outgoing)
                {
                    if (IsSelfOwnedTptInheritanceLink(tptLinks, selfOwnedTptTables, edge))
                    {
                        continue;
                    }

                    var next = (edge.ChildRootSchema, edge.ChildRootTable);
                    if (!indices.TryGetValue(next, out var nextNodeIndex))
                    {
                        StrongConnect(next);
                        lowlinks[node] = Math.Min(lowlinks[node], lowlinks[next]);
                    }
                    else if (onStack.Contains(next))
                    {
                        lowlinks[node] = Math.Min(lowlinks[node], nextNodeIndex);
                    }
                }
            }

            if (lowlinks[node] != indices[node])
            {
                return;
            }

            var component = new List<(string Schema, string Table)>();
            while (true)
            {
                var popped = stack.Pop();
                onStack.Remove(popped);
                component.Add(popped);
                if (SchemaTableComparer.Instance.Equals(popped, node))
                {
                    break;
                }
            }

            if (component.Count < 2)
            {
                return;
            }

            var sccId = multiTableSccs.Count;
            var nodeSet = new HashSet<(string Schema, string Table)>(
                component,
                SchemaTableComparer.Instance
            );
            multiTableSccs.Add(nodeSet);
            foreach (var member in nodeSet)
            {
                nodeToScc[member] = sccId;
            }
        }

        StrongConnect(startKey);

        if (multiTableSccs.Count == 0)
        {
            return (nodeToScc, []);
        }

        var sccCycleEdges = new (CascadePathHop[] Hops, CascadeEdgeRoots[] Roots)[
            multiTableSccs.Count
        ];
        for (var sccId = 0; sccId < multiTableSccs.Count; sccId++)
        {
            var sccNodes = multiTableSccs[sccId];
            var seenHops = new HashSet<CascadePathHop>(CascadePathHopComparer.Instance);
            var cycleHops = new List<(CascadePathHop Hop, CascadeEdgeRoots Roots)>();

            foreach (var parentNode in sccNodes)
            {
                if (!incomingCascadeByParentRoot.TryGetValue(parentNode, out var outgoing))
                {
                    continue;
                }

                foreach (var edge in outgoing)
                {
                    if (IsSelfOwnedTptInheritanceLink(tptLinks, selfOwnedTptTables, edge))
                    {
                        continue;
                    }

                    var childNode = (edge.ChildRootSchema, edge.ChildRootTable);
                    if (!sccNodes.Contains(childNode))
                    {
                        continue;
                    }

                    var isSelfRef = SchemaTableComparer.Instance.Equals(childNode, parentNode);
                    var hop = CreateHop(edge, isSelfRef);
                    if (seenHops.Add(hop))
                    {
                        cycleHops.Add((hop, CreateEdgeRoots(edge)));
                    }
                }
            }

            cycleHops.Sort(static (left, right) => CompareCycleEdgeHops(left.Hop, right.Hop));
            var hopsArr = new CascadePathHop[cycleHops.Count];
            var rootsArr = new CascadeEdgeRoots[cycleHops.Count];
            for (var i = 0; i < cycleHops.Count; i++)
            {
                hopsArr[i] = cycleHops[i].Hop;
                rootsArr[i] = cycleHops[i].Roots;
            }

            sccCycleEdges[sccId] = (hopsArr, rootsArr);
        }

        return (nodeToScc, sccCycleEdges);
    }

    private static (
        CascadePathHop[] CycleEdges,
        CascadeEdgeRoots[] CycleEdgeRoots
    ) CollectCycleEdgesForPath(
        (string Schema, string Table) startKey,
        List<(string Schema, string Table)> currentChildRoots,
        Dictionary<(string Schema, string Table), int> nodeToMultiTableScc,
        IReadOnlyList<(CascadePathHop[] Hops, CascadeEdgeRoots[] Roots)> sccCycleEdges
    )
    {
        if (nodeToMultiTableScc.Count == 0)
        {
            return ([], []);
        }

        var singleSccId = -1;
        HashSet<int>? multipleSccIds = null;

        void RecordNode((string Schema, string Table) node)
        {
            if (!nodeToMultiTableScc.TryGetValue(node, out var sccId))
            {
                return;
            }

            if (singleSccId == -1)
            {
                singleSccId = sccId;
                return;
            }

            if (multipleSccIds is null)
            {
                if (sccId == singleSccId)
                {
                    return;
                }

                multipleSccIds = [singleSccId, sccId];
                return;
            }

            multipleSccIds.Add(sccId);
        }

        RecordNode(startKey);
        for (var i = 0; i < currentChildRoots.Count; i++)
        {
            RecordNode(currentChildRoots[i]);
        }

        if (singleSccId == -1)
        {
            return ([], []);
        }

        if (multipleSccIds is null)
        {
            return sccCycleEdges[singleSccId];
        }

        var seen = new HashSet<CascadePathHop>(CascadePathHopComparer.Instance);
        var merged = new List<(CascadePathHop Hop, CascadeEdgeRoots Roots)>();
        foreach (var sccId in multipleSccIds)
        {
            var (hops, roots) = sccCycleEdges[sccId];
            for (var i = 0; i < hops.Length; i++)
            {
                if (seen.Add(hops[i]))
                {
                    merged.Add((hops[i], roots[i]));
                }
            }
        }

        merged.Sort(static (left, right) => CompareCycleEdgeHops(left.Hop, right.Hop));
        var mergedHops = new CascadePathHop[merged.Count];
        var mergedRoots = new CascadeEdgeRoots[merged.Count];
        for (var i = 0; i < merged.Count; i++)
        {
            mergedHops[i] = merged[i].Hop;
            mergedRoots[i] = merged[i].Roots;
        }

        return (mergedHops, mergedRoots);
    }

    private static HashSet<(string Schema, string Table)> BuildSelfOwnedTptTableSet(
        RetainedEntityMetadata entity
    )
    {
        var set = new HashSet<(string Schema, string Table)>(SchemaTableComparer.Instance);
        if (entity.TptHierarchy is null)
        {
            return set;
        }

        if (entity.Schema is not null && entity.TableName is not null)
        {
            set.Add((entity.Schema, entity.TableName));
        }

        foreach (var ownedDescendant in entity.TptHierarchy.OwnedDescendantTables)
        {
            set.Add((ownedDescendant.Schema, ownedDescendant.TableName));
        }

        return set;
    }

    private static void WalkCascadePath(
        (string Schema, string Table) startKey,
        ForeignKeyEdge edge,
        IReadOnlyList<TptInheritanceLink> tptLinks,
        HashSet<(string Schema, string Table)> selfOwnedTptTables,
        Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>> ownedTableMap,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingCascadeByParentRoot,
        Dictionary<(string Schema, string Table), int> nodeToMultiTableScc,
        IReadOnlyList<(CascadePathHop[] Hops, CascadeEdgeRoots[] Roots)> sccCycleEdges,
        HashSet<(string Schema, string Table)> visitedTables,
        HashSet<(string Schema, string Table)> visitedSelfRefs,
        List<CascadePathHop> currentHops,
        List<CascadeEdgeRoots> currentHopRoots,
        List<(string Schema, string Table)> currentChildRoots,
        List<PlannedHostDeleteCascadePath> results
    )
    {
        var childRoot = (edge.ChildRootSchema, edge.ChildRootTable);
        var parentRoot = (edge.ParentRootSchema, edge.ParentRootTable);
        var isSelfRef = SchemaTableComparer.Instance.Equals(childRoot, parentRoot);

        bool addedToVisitedTables;
        var addedToVisitedSelfRefs = false;

        if (isSelfRef)
        {
            if (!visitedSelfRefs.Add(childRoot))
            {
                return;
            }

            addedToVisitedSelfRefs = true;
            addedToVisitedTables = visitedTables.Add(childRoot);
        }
        else
        {
            if (!visitedTables.Add(childRoot))
            {
                return;
            }

            addedToVisitedTables = true;
        }

        currentHops.Add(CreateHop(edge, isSelfRef));
        currentHopRoots.Add(CreateEdgeRoots(edge));
        currentChildRoots.Add(childRoot);
        try
        {
            if (ownedTableMap.TryGetValue(childRoot, out var owners))
            {
                var hopSnapshot = currentHops.ToArray();
                var hopRootsSnapshot = currentHopRoots.ToArray();
                var (cycleEdges, cycleEdgeRoots) = CollectCycleEdgesForPath(
                    startKey,
                    currentChildRoots,
                    nodeToMultiTableScc,
                    sccCycleEdges
                );
                foreach (var descendantEntity in owners)
                {
                    results.Add(
                        new PlannedHostDeleteCascadePath(
                            startKey.Schema,
                            startKey.Table,
                            hopSnapshot,
                            descendantEntity,
                            cycleEdges,
                            hopRootsSnapshot,
                            cycleEdgeRoots
                        )
                    );
                }
            }

            // Continue walking even through full-table retained intermediates: an unprotected
            // retained child can still cascade-delete a held or LegalMin-protected grandchild.
            if (!incomingCascadeByParentRoot.TryGetValue(childRoot, out var nextIncoming))
            {
                return;
            }

            foreach (var nextEdge in nextIncoming)
            {
                if (IsSelfOwnedTptInheritanceLink(tptLinks, selfOwnedTptTables, nextEdge))
                {
                    continue;
                }

                WalkCascadePath(
                    startKey,
                    nextEdge,
                    tptLinks,
                    selfOwnedTptTables,
                    ownedTableMap,
                    incomingCascadeByParentRoot,
                    nodeToMultiTableScc,
                    sccCycleEdges,
                    visitedTables,
                    visitedSelfRefs,
                    currentHops,
                    currentHopRoots,
                    currentChildRoots,
                    results
                );
            }
        }
        finally
        {
            currentHops.RemoveAt(currentHops.Count - 1);
            currentHopRoots.RemoveAt(currentHopRoots.Count - 1);
            currentChildRoots.RemoveAt(currentChildRoots.Count - 1);
            if (addedToVisitedTables)
            {
                visitedTables.Remove(childRoot);
            }

            if (addedToVisitedSelfRefs)
            {
                visitedSelfRefs.Remove(childRoot);
            }
        }
    }

    private static CascadeEdgeRoots CreateEdgeRoots(ForeignKeyEdge edge) =>
        new(edge.ParentRootSchema, edge.ParentRootTable, edge.ChildRootSchema, edge.ChildRootTable);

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
        HashSet<(string Schema, string Table)> selfOwnedTptTables,
        ForeignKeyEdge edge
    )
    {
        if (links.Count == 0 || selfOwnedTptTables.Count == 0)
        {
            return false;
        }

        var childRoot = (edge.ChildRootSchema, edge.ChildRootTable);
        if (!selfOwnedTptTables.Contains(childRoot))
        {
            return false;
        }

        for (var i = 0; i < links.Count; i++)
        {
            var link = links[i];
            if (
                SchemaTableComparer.Equals(
                    edge.ChildSchema,
                    edge.ChildTable,
                    link.ChildSchema,
                    link.ChildTable
                )
                && SchemaTableComparer.Equals(
                    edge.ParentSchema,
                    edge.ParentTable,
                    link.ParentSchema,
                    link.ParentTable
                )
                && ColumnsEqual(edge.ChildColumns, link.ChildPkColumns)
                && ColumnsEqual(edge.ParentColumns, link.ParentPkColumns)
            )
            {
                return true;
            }
        }

        return false;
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

    private static int CompareCycleEdgeHops(CascadePathHop left, CascadePathHop right)
    {
        var cmp = StringComparer.Ordinal.Compare(left.ParentSchema, right.ParentSchema);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.ParentTable, right.ParentTable);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.ChildSchema, right.ChildSchema);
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

        cmp = CompareStringLists(left.ParentColumns, right.ParentColumns);
        if (cmp != 0)
        {
            return cmp;
        }

        return left.IsSelfReference.CompareTo(right.IsSelfReference);
    }

    private static int ComparePlannedPaths(
        PlannedHostDeleteCascadePath left,
        PlannedHostDeleteCascadePath right
    )
    {
        var cmp = StringComparer.Ordinal.Compare(left.TargetSchema, right.TargetSchema);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.TargetTable, right.TargetTable);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = left.Hops.Count.CompareTo(right.Hops.Count);
        if (cmp != 0)
        {
            return cmp;
        }

        for (var i = 0; i < left.Hops.Count; i++)
        {
            var leftHop = left.Hops[i];
            var rightHop = right.Hops[i];

            cmp = StringComparer.Ordinal.Compare(leftHop.ChildSchema, rightHop.ChildSchema);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = StringComparer.Ordinal.Compare(leftHop.ChildTable, rightHop.ChildTable);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStringLists(leftHop.ChildColumns, rightHop.ChildColumns);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = StringComparer.Ordinal.Compare(leftHop.ParentSchema, rightHop.ParentSchema);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = StringComparer.Ordinal.Compare(leftHop.ParentTable, rightHop.ParentTable);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = CompareStringLists(leftHop.ParentColumns, rightHop.ParentColumns);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = leftHop.IsSelfReference.CompareTo(rightHop.IsSelfReference);
            if (cmp != 0)
            {
                return cmp;
            }
        }

        return StringComparer.Ordinal.Compare(
            left.DescendantEntity.EntityId.ToString("D"),
            right.DescendantEntity.EntityId.ToString("D")
        );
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

    private sealed class CascadePathHopComparer : IEqualityComparer<CascadePathHop>
    {
        public static readonly CascadePathHopComparer Instance = new();

        public bool Equals(CascadePathHop? x, CascadePathHop? y)
        {
            if (ReferenceEquals(x, y))
            {
                return true;
            }

            if (x is null || y is null)
            {
                return false;
            }

            return SchemaTableComparer.Equals(
                    x.ChildSchema,
                    x.ChildTable,
                    y.ChildSchema,
                    y.ChildTable
                )
                && SchemaTableComparer.Equals(
                    x.ParentSchema,
                    x.ParentTable,
                    y.ParentSchema,
                    y.ParentTable
                )
                && x.IsSelfReference == y.IsSelfReference
                && ColumnsEqual(x.ChildColumns, y.ChildColumns)
                && ColumnsEqual(x.ParentColumns, y.ParentColumns);
        }

        public int GetHashCode(CascadePathHop obj)
        {
            var hash = new HashCode();
            hash.Add(obj.ChildSchema, StringComparer.Ordinal);
            hash.Add(obj.ChildTable, StringComparer.Ordinal);
            hash.Add(obj.ParentSchema, StringComparer.Ordinal);
            hash.Add(obj.ParentTable, StringComparer.Ordinal);
            hash.Add(obj.IsSelfReference);
            foreach (var col in obj.ChildColumns)
            {
                hash.Add(col, StringComparer.Ordinal);
            }

            foreach (var col in obj.ParentColumns)
            {
                hash.Add(col, StringComparer.Ordinal);
            }

            return hash.ToHashCode();
        }
    }
}
