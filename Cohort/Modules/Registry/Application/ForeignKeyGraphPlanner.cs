using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Registry.Application;

/// <summary>
/// Pure foreign-key graph planner that computes child-first retirement order and blocking
/// <c>ON DELETE</c> paths from PostgreSQL's live <c>pg_constraint</c> edges. Uses Tarjan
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
            var blockingPaths = BuildBlockingPathsForEntity(
                entity,
                tableOwners,
                incomingByParentRoot
            );
            entityPlans[entity.EntityId] = new EntityForeignKeyPlan(entity.EntityId, blockingPaths);
        }

        var childFirstOrder = ComputeChildFirstOrder(entities, tableOwners, incomingByParentRoot);
        return new ForeignKeyGraph(edges, childFirstOrder, entityPlans);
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

    private static Dictionary<(string Schema, string Table), TableOwnership> BuildTableOwnershipMap(
        IReadOnlyList<RetainedEntityMetadata> entities
    )
    {
        var map = new Dictionary<(string Schema, string Table), TableOwnership>();
        foreach (var entity in entities)
        {
            foreach (var ownedTable in EnumerateOwnedTables(entity))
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
            list.Sort(CompareEdges);
        }

        return index;
    }

    private static List<BlockingForeignKeyPath> BuildBlockingPathsForEntity(
        RetainedEntityMetadata entity,
        Dictionary<(string Schema, string Table), TableOwnership> tableOwners,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingByParentRoot
    )
    {
        var results = new List<BlockingForeignKeyPath>();
        var seenTargets = new HashSet<(string Schema, string Table)>();
        var tptLinks = entity.TptHierarchy?.InheritanceLinks ?? [];

        foreach (var physicalTable in entity.PhysicalTables)
        {
            var targetKey = (physicalTable.Schema, physicalTable.TableName);
            if (!seenTargets.Add(targetKey))
            {
                continue;
            }

            if (!incomingByParentRoot.TryGetValue(targetKey, out var directIncoming))
            {
                continue;
            }

            foreach (var edge in directIncoming)
            {
                if (MatchesAnyTptInheritanceLink(tptLinks, edge))
                {
                    continue;
                }

                if (
                    edge.DeleteAction
                    is ForeignKeyDeleteAction.Restrict
                        or ForeignKeyDeleteAction.NoAction
                )
                {
                    results.Add(
                        new BlockingForeignKeyPath(
                            targetKey.Schema,
                            targetKey.TableName,
                            edge.DeleteAction,
                            [CreateHop(edge)],
                            LeafMatchesAllRows: true,
                            LeafRetainedTphFilters: []
                        )
                    );
                }
                else if (edge.DeleteAction == ForeignKeyDeleteAction.Cascade)
                {
                    var visited = new HashSet<(string Schema, string Table)>();
                    var currentHops = new List<CascadePathHop>();
                    WalkCascadePath(
                        targetKey,
                        edge,
                        tptLinks,
                        tableOwners,
                        incomingByParentRoot,
                        visited,
                        currentHops,
                        results
                    );
                }
            }
        }

        results.Sort(CompareBlockingPaths);
        return results;
    }

    private static void WalkCascadePath(
        (string Schema, string Table) targetKey,
        ForeignKeyEdge edge,
        IReadOnlyList<TptInheritanceLink> excludedTptLinks,
        Dictionary<(string Schema, string Table), TableOwnership> tableOwners,
        Dictionary<(string Schema, string Table), List<ForeignKeyEdge>> incomingByParentRoot,
        HashSet<(string Schema, string Table)> visited,
        List<CascadePathHop> currentHops,
        List<BlockingForeignKeyPath> results
    )
    {
        var childRoot = (edge.ChildRootSchema, edge.ChildRootTable);
        if (!visited.Add(childRoot))
        {
            return;
        }

        currentHops.Add(CreateHop(edge));
        try
        {
            var hasOwnership = tableOwners.TryGetValue(childRoot, out var ownership);
            if (hasOwnership && ownership is not null)
            {
                results.Add(
                    new BlockingForeignKeyPath(
                        targetKey.Schema,
                        targetKey.Table,
                        ForeignKeyDeleteAction.Cascade,
                        [.. currentHops],
                        ownership.HasFullTableOwner,
                        ownership.HasFullTableOwner ? [] : ownership.GetPartialTphFilters()
                    )
                );

                // Full-table retained rows always block the cascade here; only partial TPH
                // tables can contain unmarked sibling rows that continue cascading further.
                if (ownership.HasFullTableOwner)
                {
                    return;
                }
            }

            if (!incomingByParentRoot.TryGetValue(childRoot, out var nextIncoming))
            {
                return;
            }

            foreach (var nextEdge in nextIncoming)
            {
                if (MatchesAnyTptInheritanceLink(excludedTptLinks, nextEdge))
                {
                    continue;
                }

                if (
                    nextEdge.DeleteAction
                    is ForeignKeyDeleteAction.Restrict
                        or ForeignKeyDeleteAction.NoAction
                )
                {
                    var terminalHops = new List<CascadePathHop>(currentHops.Count + 1);
                    terminalHops.AddRange(currentHops);
                    terminalHops.Add(CreateHop(nextEdge));

                    results.Add(
                        new BlockingForeignKeyPath(
                            targetKey.Schema,
                            targetKey.Table,
                            nextEdge.DeleteAction,
                            terminalHops,
                            LeafMatchesAllRows: true,
                            LeafRetainedTphFilters: []
                        )
                    );
                }
                else if (nextEdge.DeleteAction == ForeignKeyDeleteAction.Cascade)
                {
                    WalkCascadePath(
                        targetKey,
                        nextEdge,
                        excludedTptLinks,
                        tableOwners,
                        incomingByParentRoot,
                        visited,
                        currentHops,
                        results
                    );
                }
            }
        }
        finally
        {
            currentHops.RemoveAt(currentHops.Count - 1);
            visited.Remove(childRoot);
        }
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

    private static CascadePathHop CreateHop(ForeignKeyEdge edge)
    {
        var isSelfRef =
            (edge.ChildRootSchema, edge.ChildRootTable)
            == (edge.ParentRootSchema, edge.ParentRootTable);

        return new CascadePathHop(
            edge.ChildSchema,
            edge.ChildTable,
            edge.ChildColumns,
            edge.ParentSchema,
            edge.ParentTable,
            edge.ParentColumns,
            isSelfRef
        );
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

    private static int CompareBlockingPaths(
        BlockingForeignKeyPath left,
        BlockingForeignKeyPath right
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

            cmp = CompareStringLists(leftHop.ParentColumns, rightHop.ParentColumns);
            if (cmp != 0)
            {
                return cmp;
            }
        }

        return left.TriggeringAction.CompareTo(right.TriggeringAction);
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

        public TphFilterMetadata[] GetPartialTphFilters()
        {
            var filters = new TphFilterMetadata[_partialTphFilters.Count];
            for (var i = 0; i < _partialTphFilters.Count; i++)
            {
                filters[i] = _partialTphFilters[i].Filter;
            }

            return filters;
        }
    }
}
