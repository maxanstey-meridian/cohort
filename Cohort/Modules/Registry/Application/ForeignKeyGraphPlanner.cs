using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Registry.Application;

/// <summary>
/// Pure foreign-key graph planner that computes child-first retirement order and blocking
/// <c>ON DELETE</c> graphs from PostgreSQL's live <c>pg_constraint</c> edges. Uses Tarjan
/// strongly-connected-components cycle breaking so acyclic parent chains below a cycle are swept
/// after the cycle rather than stalling across multiple runs.
/// </summary>
internal static class ForeignKeyGraphPlanner
{
    internal static ForeignKeyGraph Build(
        IReadOnlyList<RetainedEntityMetadata> entities,
        IReadOnlyList<ForeignKeyEdge> edges
    )
    {
        var tableOwners = BuildTableOwnershipMap(entities);
        var incomingByParentRoot = BuildIncomingEdgeIndex(edges);

        var entityPlans = new Dictionary<Guid, EntityForeignKeyPlan>(entities.Count);
        foreach (var entity in entities)
        {
            var blockingGraphs = BuildBlockingGraphsForEntity(
                entity,
                tableOwners,
                incomingByParentRoot
            );
            entityPlans[entity.EntityId] = new EntityForeignKeyPlan(
                entity.EntityId,
                blockingGraphs
            );
        }

        var childFirstOrder = ComputeChildFirstOrder(entities, tableOwners, incomingByParentRoot);
        return new ForeignKeyGraph(edges, childFirstOrder, entityPlans);
    }

    private static Dictionary<(string Schema, string Table), TableOwnership> BuildTableOwnershipMap(
        IReadOnlyList<RetainedEntityMetadata> entities
    )
    {
        var map = new Dictionary<(string Schema, string Table), TableOwnership>();
        foreach (var entity in entities)
        {
            foreach (var ownedTable in entity.EnumerateOwnedTables())
            {
                if (!map.TryGetValue(ownedTable, out var ownership))
                {
                    ownership = new TableOwnership();
                    map[ownedTable] = ownership;
                }

                ownership.Add(entity);
            }
        }

        foreach (var ownership in map.Values)
        {
            ownership.SortPartialTphFilters();
        }

        return map;
    }

    private static Dictionary<
        (string Schema, string Table),
        List<RetainedEntityMetadata>
    > BuildTableUserMap(IReadOnlyList<RetainedEntityMetadata> entities)
    {
        var map = new Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>>();
        foreach (var entity in entities)
        {
            var seenForEntity = new HashSet<(string Schema, string Table)>();
            foreach (var physicalTable in entity.PhysicalTables)
            {
                var key = (physicalTable.Schema, physicalTable.TableName);
                if (!seenForEntity.Add(key))
                {
                    continue;
                }

                if (!map.TryGetValue(key, out var list))
                {
                    list = [];
                    map[key] = list;
                }

                list.Add(entity);
            }
        }

        return map;
    }

    private static Dictionary<
        (string Schema, string Table),
        List<ForeignKeyEdge>
    > BuildIncomingEdgeIndex(IReadOnlyList<ForeignKeyEdge> edges)
    {
        var index = new Dictionary<(string Schema, string Table), List<ForeignKeyEdge>>();
        foreach (var edge in edges)
        {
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

    private static List<BlockingForeignKeyGraph> BuildBlockingGraphsForEntity(
        RetainedEntityMetadata entity,
        Dictionary<(string Schema, string Table), TableOwnership> tableOwners,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingByParentRoot
    )
    {
        var results = new List<BlockingForeignKeyGraph>();
        var seenTargets = new HashSet<(string Schema, string Table)>();
        var tptLinks = entity.TptHierarchy?.InheritanceLinks ?? [];

        foreach (var physicalTable in entity.PhysicalTables)
        {
            var startKey = (physicalTable.Schema, physicalTable.TableName);
            if (!seenTargets.Add(startKey))
            {
                continue;
            }

            var graph = BuildBlockingGraphForStartTable(
                startKey,
                tptLinks,
                tableOwners,
                incomingByParentRoot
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

    private static BlockingForeignKeyGraph? BuildBlockingGraphForStartTable(
        (string Schema, string Table) startKey,
        IReadOnlyList<TptInheritanceLink> excludedTptLinks,
        Dictionary<(string Schema, string Table), TableOwnership> tableOwners,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingByParentRoot
    )
    {
        if (!incomingByParentRoot.ContainsKey(startKey))
        {
            return null;
        }

        var forwardVisited = new HashSet<(string Schema, string Table)> { startKey };
        var reachedByCascade = new HashSet<(string Schema, string Table)>();
        var forwardCascadeEdges =
            new List<(
                (string Schema, string Table) From,
                (string Schema, string Table) To,
                ForeignKeyEdge Edge
            )>();
        var restrictEdges = new List<((string Schema, string Table) From, ForeignKeyEdge Edge)>();
        var forwardQueue = new Queue<(string Schema, string Table)>();
        forwardQueue.Enqueue(startKey);

        while (forwardQueue.Count > 0)
        {
            var current = forwardQueue.Dequeue();
            if (!incomingByParentRoot.TryGetValue(current, out var outgoing))
            {
                continue;
            }

            foreach (var edge in outgoing)
            {
                if (MatchesAnyTptInheritanceLink(excludedTptLinks, edge))
                {
                    continue;
                }

                if (
                    edge.DeleteAction
                    is ForeignKeyDeleteAction.Restrict
                        or ForeignKeyDeleteAction.NoAction
                        or ForeignKeyDeleteAction.SetDefault
                )
                {
                    restrictEdges.Add((current, edge));
                }
                else if (edge.DeleteAction == ForeignKeyDeleteAction.Cascade)
                {
                    var childRoot = (edge.ChildRootSchema, edge.ChildRootTable);
                    reachedByCascade.Add(childRoot);
                    forwardCascadeEdges.Add((current, childRoot, edge));

                    // Full-table retained rows always block the cascade here; only unretained
                    // tables and partial TPH tables can contain unmarked rows that continue
                    // cascading further.
                    var isFullTableOwner =
                        tableOwners.TryGetValue(childRoot, out var childOwnership)
                        && childOwnership.HasFullTableOwner;
                    if (!isFullTableOwner && forwardVisited.Add(childRoot))
                    {
                        forwardQueue.Enqueue(childRoot);
                    }
                }
            }
        }

        var retainedTerminalMap =
            new Dictionary<
                (string Schema, string Table),
                (bool MatchesAllRows, TphFilterMetadata[] Filters)
            >();
        foreach (var node in reachedByCascade)
        {
            if (!tableOwners.TryGetValue(node, out var ownership))
            {
                continue;
            }

            if (ownership.HasFullTableOwner)
            {
                retainedTerminalMap[node] = (true, []);
            }
            else
            {
                var nonEmptyFilters = ownership.GetNonEmptyPartialTphFilters();
                if (nonEmptyFilters.Length > 0)
                {
                    retainedTerminalMap[node] = (false, nonEmptyFilters);
                }
            }
        }

        if (retainedTerminalMap.Count == 0 && restrictEdges.Count == 0)
        {
            return null;
        }

        var reverseAdj =
            new Dictionary<(string Schema, string Table), List<(string Schema, string Table)>>();
        foreach (var (from, to, _) in forwardCascadeEdges)
        {
            if (!reverseAdj.TryGetValue(to, out var preds))
            {
                preds = [];
                reverseAdj[to] = preds;
            }

            preds.Add(from);
        }

        var canReachTerminal = new HashSet<(string Schema, string Table)>();
        var reverseQueue = new Queue<(string Schema, string Table)>();
        foreach (var terminalNode in retainedTerminalMap.Keys)
        {
            if (canReachTerminal.Add(terminalNode))
            {
                reverseQueue.Enqueue(terminalNode);
            }
        }

        foreach (var (from, _) in restrictEdges)
        {
            if (canReachTerminal.Add(from))
            {
                reverseQueue.Enqueue(from);
            }
        }

        while (reverseQueue.Count > 0)
        {
            var current = reverseQueue.Dequeue();
            if (!reverseAdj.TryGetValue(current, out var preds))
            {
                continue;
            }

            foreach (var pred in preds)
            {
                if (canReachTerminal.Add(pred))
                {
                    reverseQueue.Enqueue(pred);
                }
            }
        }

        var nodes = canReachTerminal.ToList();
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

        var seenCascadeEdges = new HashSet<CascadeGraphEdge>();
        var cascadeEdges = new List<CascadeGraphEdge>();
        foreach (var (from, to, edge) in forwardCascadeEdges)
        {
            if (!canReachTerminal.Contains(from) || !canReachTerminal.Contains(to))
            {
                continue;
            }

            var graphEdge = new CascadeGraphEdge(
                nodeIdByTable[from],
                nodeIdByTable[to],
                edge.ToCascadePathHop()
            );
            if (seenCascadeEdges.Add(graphEdge))
            {
                cascadeEdges.Add(graphEdge);
            }
        }

        cascadeEdges.Sort(CascadeGraphEdge.Compare);

        var retainedTerminals = new List<BlockingRetainedNode>(retainedTerminalMap.Count);
        foreach (var (node, (matchesAllRows, filters)) in retainedTerminalMap)
        {
            retainedTerminals.Add(
                new BlockingRetainedNode(nodeIdByTable[node], matchesAllRows, filters)
            );
        }

        retainedTerminals.Sort(static (left, right) => left.NodeId.CompareTo(right.NodeId));

        var restrictTerminals = new List<BlockingRestrictEdge>(restrictEdges.Count);
        foreach (var (from, edge) in restrictEdges)
        {
            if (!canReachTerminal.Contains(from))
            {
                continue;
            }

            restrictTerminals.Add(
                new BlockingRestrictEdge(
                    nodeIdByTable[from],
                    edge.DeleteAction,
                    edge.ToCascadePathHop()
                )
            );
        }

        restrictTerminals.Sort(CompareBlockingRestrictEdges);

        return new BlockingForeignKeyGraph(
            startKey.Schema,
            startKey.Table,
            nodes,
            nodeIdByTable[startKey],
            cascadeEdges,
            retainedTerminals,
            restrictTerminals
        );
    }

    private static List<Guid> ComputeChildFirstOrder(
        IReadOnlyList<RetainedEntityMetadata> entities,
        Dictionary<(string Schema, string Table), TableOwnership> tableOwners,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingByParentRoot
    )
    {
        if (entities.Count == 0)
        {
            return [];
        }

        var tableUsers = BuildTableUserMap(entities);
        var entityById = new Dictionary<Guid, RetainedEntityMetadata>(entities.Count);
        var outgoing = new Dictionary<Guid, HashSet<Guid>>(entities.Count);
        var inDegree = new Dictionary<Guid, int>(entities.Count);

        foreach (var entity in entities)
        {
            entityById[entity.EntityId] = entity;
            outgoing[entity.EntityId] = [];
            inDegree[entity.EntityId] = 0;
        }

        // Add directed edge child -> parent whenever a table of child references a table of
        // parent directly or transitively through unmarked/exempt (or partial-TPH) tables.
        foreach (var parentEntity in entities)
        {
            var visitedTables = new HashSet<(string Schema, string Table)>();
            var queue = new Queue<(string Schema, string Table)>();
            var parentTptLinks = parentEntity.TptHierarchy?.InheritanceLinks ?? [];

            foreach (var physicalTable in parentEntity.PhysicalTables)
            {
                var startKey = (physicalTable.Schema, physicalTable.TableName);
                if (visitedTables.Add(startKey))
                {
                    queue.Enqueue(startKey);
                }
            }

            while (queue.Count > 0)
            {
                var currentTable = queue.Dequeue();
                if (!incomingByParentRoot.TryGetValue(currentTable, out var incomingEdges))
                {
                    continue;
                }

                foreach (var edge in incomingEdges)
                {
                    if (MatchesAnyTptInheritanceLink(parentTptLinks, edge))
                    {
                        continue;
                    }

                    var childRoot = (edge.ChildRootSchema, edge.ChildRootTable);
                    if (childRoot == currentTable)
                    {
                        continue;
                    }

                    if (tableUsers.TryGetValue(childRoot, out var childUsers))
                    {
                        foreach (var childEntity in childUsers)
                        {
                            if (
                                childEntity.EntityId != parentEntity.EntityId
                                && outgoing[childEntity.EntityId].Add(parentEntity.EntityId)
                            )
                            {
                                inDegree[parentEntity.EntityId]++;
                            }
                        }
                    }

                    var isOwned = tableOwners.TryGetValue(childRoot, out var childOwnership);

                    // Continue walking through unmarked/exempt tables and partial-TPH tables so
                    // transitive chains through them still order retained descendants first.
                    if (
                        (!isOwned || childOwnership is { HasFullTableOwner: false })
                        && visitedTables.Add(childRoot)
                    )
                    {
                        queue.Enqueue(childRoot);
                    }
                }
            }
        }

        var remaining = new HashSet<Guid>(entityById.Keys);
        var ordered = new List<Guid>(entities.Count);

        while (remaining.Count > 0)
        {
            RetainedEntityMetadata? bestZero = null;

            foreach (var id in remaining)
            {
                if (inDegree[id] != 0)
                {
                    continue;
                }

                var candidate = entityById[id];
                if (bestZero is null || CompareEntityOrder(candidate, bestZero) < 0)
                {
                    bestZero = candidate;
                }
            }

            var chosen = bestZero ?? SelectCycleBreakCandidate(remaining, entityById, outgoing);
            ordered.Add(chosen.EntityId);
            remaining.Remove(chosen.EntityId);

            foreach (var dependentId in outgoing[chosen.EntityId])
            {
                if (remaining.Contains(dependentId))
                {
                    inDegree[dependentId]--;
                }
            }
        }

        return ordered;
    }

    private static RetainedEntityMetadata SelectCycleBreakCandidate(
        HashSet<Guid> remaining,
        Dictionary<Guid, RetainedEntityMetadata> entityById,
        Dictionary<Guid, HashSet<Guid>> outgoing
    )
    {
        // Restrict cycle breaking to source SCCs (zero incoming edges from other remaining
        // SCCs) so acyclic downstream parents are never swept before a cycle referencing them.
        var index = 0;
        var indices = new Dictionary<Guid, int>(remaining.Count);
        var lowlink = new Dictionary<Guid, int>(remaining.Count);
        var onStack = new HashSet<Guid>(remaining.Count);
        var stack = new Stack<Guid>(remaining.Count);
        var sccByNode = new Dictionary<Guid, int>(remaining.Count);
        var sccCount = 0;

        void StrongConnect(Guid v)
        {
            indices[v] = index;
            lowlink[v] = index;
            index++;
            stack.Push(v);
            onStack.Add(v);

            foreach (var w in outgoing[v])
            {
                if (!remaining.Contains(w))
                {
                    continue;
                }

                if (!indices.TryGetValue(w, out var wIndex))
                {
                    StrongConnect(w);
                    lowlink[v] = Math.Min(lowlink[v], lowlink[w]);
                }
                else if (onStack.Contains(w))
                {
                    lowlink[v] = Math.Min(lowlink[v], wIndex);
                }
            }

            if (lowlink[v] == indices[v])
            {
                var currentScc = sccCount++;
                while (true)
                {
                    var w = stack.Pop();
                    onStack.Remove(w);
                    sccByNode[w] = currentScc;
                    if (w == v)
                    {
                        break;
                    }
                }
            }
        }

        foreach (var id in remaining)
        {
            if (!indices.ContainsKey(id))
            {
                StrongConnect(id);
            }
        }

        var hasIncomingFromOtherScc = new bool[sccCount];
        foreach (var v in remaining)
        {
            var fromScc = sccByNode[v];
            foreach (var w in outgoing[v])
            {
                if (!remaining.Contains(w))
                {
                    continue;
                }

                var toScc = sccByNode[w];
                if (fromScc != toScc)
                {
                    hasIncomingFromOtherScc[toScc] = true;
                }
            }
        }

        RetainedEntityMetadata? best = null;
        foreach (var id in remaining)
        {
            if (hasIncomingFromOtherScc[sccByNode[id]])
            {
                continue;
            }

            var candidate = entityById[id];
            if (best is null || CompareEntityOrder(candidate, best) < 0)
            {
                best = candidate;
            }
        }

        return best!;
    }

    private static bool MatchesAnyTptInheritanceLink(
        IReadOnlyList<TptInheritanceLink> links,
        ForeignKeyEdge edge
    )
    {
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

    private static int CompareEntityOrder(RetainedEntityMetadata left, RetainedEntityMetadata right)
    {
        var cmp = StringComparer.Ordinal.Compare(left.Schema ?? "", right.Schema ?? "");
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = StringComparer.Ordinal.Compare(left.TableName ?? "", right.TableName ?? "");
        if (cmp != 0)
        {
            return cmp;
        }

        return StringComparer.Ordinal.Compare(
            left.EntityId.ToString("D"),
            right.EntityId.ToString("D")
        );
    }

    private static int CompareBlockingRestrictEdges(
        BlockingRestrictEdge left,
        BlockingRestrictEdge right
    )
    {
        var cmp = left.FromNodeId.CompareTo(right.FromNodeId);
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

        cmp = ForeignKeyEdge.CompareStringLists(left.Hop.ChildColumns, right.Hop.ChildColumns);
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

        cmp = ForeignKeyEdge.CompareStringLists(left.Hop.ParentColumns, right.Hop.ParentColumns);
        if (cmp != 0)
        {
            return cmp;
        }

        return left.TriggeringAction.CompareTo(right.TriggeringAction);
    }

    private sealed class TableOwnership
    {
        private readonly List<(Guid EntityId, TphFilterMetadata Filter)> _partialTphFilters = [];
        private readonly HashSet<Guid> _seenPartialTphIds = [];

        public bool HasFullTableOwner { get; private set; }

        public void Add(RetainedEntityMetadata entity)
        {
            if (entity.TphFilter is null || entity.TphFilter.MatchesAllRows)
            {
                HasFullTableOwner = true;
            }
            else if (_seenPartialTphIds.Add(entity.EntityId))
            {
                _partialTphFilters.Add((entity.EntityId, entity.TphFilter));
            }
        }

        public void SortPartialTphFilters()
        {
            _partialTphFilters.Sort(
                static (a, b) =>
                    StringComparer.Ordinal.Compare(
                        a.EntityId.ToString("D"),
                        b.EntityId.ToString("D")
                    )
            );
        }

        public TphFilterMetadata[] GetNonEmptyPartialTphFilters()
        {
            var filters = new List<TphFilterMetadata>(_partialTphFilters.Count);
            for (var i = 0; i < _partialTphFilters.Count; i++)
            {
                var filter = _partialTphFilters[i].Filter;
                if (filter.IncludedDiscriminatorValues.Count > 0)
                {
                    filters.Add(filter);
                }
            }

            return [.. filters];
        }
    }
}
