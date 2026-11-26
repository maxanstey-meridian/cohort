namespace Cohort.Modules.Registry.Domain;

internal enum DomainForeignKeyDeleteAction
{
    Cascade = 0,
    Restrict = 1,
    NoAction = 2,
    SetNull = 3,
    SetDefault = 4,
}

internal sealed record DomainTableRef(string Schema, string TableName);

internal sealed record DomainTptInheritanceLink(
    string ChildSchema,
    string ChildTable,
    IReadOnlyList<string> ChildPkColumns,
    string ParentSchema,
    string ParentTable,
    IReadOnlyList<string> ParentPkColumns
);

internal sealed record RetainedEntityGraphInput(
    Guid EntityId,
    string? Schema,
    string? TableName,
    IReadOnlyList<DomainTableRef> PhysicalTables,
    IReadOnlyList<DomainTableRef> OwnedTables,
    bool MatchesAllRowsInPhysicalTable,
    IReadOnlyList<DomainTptInheritanceLink> TptHierarchyLinks
);

internal sealed record RawForeignKeyEdge(
    uint ConstraintOid,
    string ConstraintName,
    string ChildSchema,
    string ChildTable,
    string ChildRootSchema,
    string ChildRootTable,
    IReadOnlyList<string> ChildColumns,
    string ParentSchema,
    string ParentTable,
    string ParentRootSchema,
    string ParentRootTable,
    IReadOnlyList<string> ParentColumns,
    DomainForeignKeyDeleteAction DeleteAction,
    bool IsDeferrable,
    bool InitiallyDeferred,
    IReadOnlyList<string>? SetNullColumns
);

internal sealed record PlannedCascadeHop(
    string ChildSchema,
    string ChildTable,
    IReadOnlyList<string> ChildColumns,
    string ParentSchema,
    string ParentTable,
    IReadOnlyList<string> ParentColumns,
    bool IsSelfReference
);

internal sealed record PlannedBlockingPath(
    string TargetSchema,
    string TargetTable,
    DomainForeignKeyDeleteAction TriggeringAction,
    IReadOnlyList<PlannedCascadeHop> Hops,
    bool LeafMatchesAllRows,
    IReadOnlyList<Guid> LeafPartialTphEntityIds
);

internal sealed record PlannedEntityForeignKeyPlan(
    Guid EntityId,
    IReadOnlyList<PlannedBlockingPath> BlockingPaths
);

internal sealed record PlannedForeignKeyGraph(
    IReadOnlyList<Guid> ChildFirstEntityOrder,
    IReadOnlyDictionary<Guid, PlannedEntityForeignKeyPlan> EntityPlans
);

internal static class ForeignKeyGraphPlanner
{
    internal static PlannedForeignKeyGraph Build(
        IReadOnlyList<RetainedEntityGraphInput> entities,
        IReadOnlyList<RawForeignKeyEdge> edges
    )
    {
        ArgumentNullException.ThrowIfNull(entities);
        ArgumentNullException.ThrowIfNull(edges);

        var tableOwners = BuildTableOwnershipMap(entities);
        var incomingByParentRoot = BuildIncomingEdgeIndex(edges);

        var entityPlans = new Dictionary<Guid, PlannedEntityForeignKeyPlan>(entities.Count);
        foreach (var entity in entities)
        {
            var blockingPaths = BuildBlockingPathsForEntity(
                entity,
                tableOwners,
                incomingByParentRoot
            );
            entityPlans[entity.EntityId] = new PlannedEntityForeignKeyPlan(
                entity.EntityId,
                blockingPaths
            );
        }

        var childFirstOrder = ComputeChildFirstOrder(entities, tableOwners, incomingByParentRoot);
        return new PlannedForeignKeyGraph(childFirstOrder, entityPlans);
    }

    private static Dictionary<TableKey, TableOwnership> BuildTableOwnershipMap(
        IReadOnlyList<RetainedEntityGraphInput> entities
    )
    {
        var map = new Dictionary<TableKey, TableOwnership>();
        foreach (var entity in entities)
        {
            foreach (var ownedTable in entity.OwnedTables)
            {
                var key = new TableKey(ownedTable.Schema, ownedTable.TableName);
                if (!map.TryGetValue(key, out var ownership))
                {
                    ownership = new TableOwnership();
                    map[key] = ownership;
                }

                ownership.Add(entity);
            }
        }

        foreach (var ownership in map.Values)
        {
            ownership.SortPartialTphIds();
        }

        return map;
    }

    private static Dictionary<TableKey, List<RetainedEntityGraphInput>> BuildTableUserMap(
        IReadOnlyList<RetainedEntityGraphInput> entities
    )
    {
        var map = new Dictionary<TableKey, List<RetainedEntityGraphInput>>();
        foreach (var entity in entities)
        {
            var seenForEntity = new HashSet<TableKey>();
            foreach (var physicalTable in entity.PhysicalTables)
            {
                var key = new TableKey(physicalTable.Schema, physicalTable.TableName);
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

    private static Dictionary<TableKey, List<RawForeignKeyEdge>> BuildIncomingEdgeIndex(
        IReadOnlyList<RawForeignKeyEdge> edges
    )
    {
        var index = new Dictionary<TableKey, List<RawForeignKeyEdge>>();
        foreach (var edge in edges)
        {
            var parentRoot = new TableKey(edge.ParentRootSchema, edge.ParentRootTable);
            if (!index.TryGetValue(parentRoot, out var list))
            {
                list = [];
                index[parentRoot] = list;
            }

            list.Add(edge);
        }

        foreach (var list in index.Values)
        {
            list.Sort(CompareRawEdges);
        }

        return index;
    }

    private static List<PlannedBlockingPath> BuildBlockingPathsForEntity(
        RetainedEntityGraphInput entity,
        Dictionary<TableKey, TableOwnership> tableOwners,
        Dictionary<TableKey, List<RawForeignKeyEdge>> incomingByParentRoot
    )
    {
        var results = new List<PlannedBlockingPath>();
        var seenTargets = new HashSet<TableKey>();

        foreach (var physicalTable in entity.PhysicalTables)
        {
            var targetKey = new TableKey(physicalTable.Schema, physicalTable.TableName);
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
                if (MatchesAnyTptInheritanceLink(entity.TptHierarchyLinks, edge))
                {
                    continue;
                }

                if (
                    edge.DeleteAction
                    is DomainForeignKeyDeleteAction.Restrict
                        or DomainForeignKeyDeleteAction.NoAction
                )
                {
                    results.Add(
                        new PlannedBlockingPath(
                            targetKey.Schema,
                            targetKey.Table,
                            edge.DeleteAction,
                            [CreateHop(edge)],
                            LeafMatchesAllRows: true,
                            LeafPartialTphEntityIds: []
                        )
                    );
                }
                else if (edge.DeleteAction == DomainForeignKeyDeleteAction.Cascade)
                {
                    var visited = new HashSet<TableKey>();
                    var currentHops = new List<PlannedCascadeHop>();
                    WalkCascadePath(
                        targetKey,
                        edge,
                        entity.TptHierarchyLinks,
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
        TableKey targetKey,
        RawForeignKeyEdge edge,
        IReadOnlyList<DomainTptInheritanceLink> excludedTptLinks,
        Dictionary<TableKey, TableOwnership> tableOwners,
        Dictionary<TableKey, List<RawForeignKeyEdge>> incomingByParentRoot,
        HashSet<TableKey> visited,
        List<PlannedCascadeHop> currentHops,
        List<PlannedBlockingPath> results
    )
    {
        var childRoot = new TableKey(edge.ChildRootSchema, edge.ChildRootTable);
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
                    new PlannedBlockingPath(
                        targetKey.Schema,
                        targetKey.Table,
                        DomainForeignKeyDeleteAction.Cascade,
                        [.. currentHops],
                        ownership.HasFullTableOwner,
                        ownership.HasFullTableOwner ? [] : [.. ownership.PartialTphEntityIds]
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
                    is DomainForeignKeyDeleteAction.Restrict
                        or DomainForeignKeyDeleteAction.NoAction
                )
                {
                    var terminalHops = new List<PlannedCascadeHop>(currentHops.Count + 1);
                    terminalHops.AddRange(currentHops);
                    terminalHops.Add(CreateHop(nextEdge));

                    results.Add(
                        new PlannedBlockingPath(
                            targetKey.Schema,
                            targetKey.Table,
                            nextEdge.DeleteAction,
                            terminalHops,
                            LeafMatchesAllRows: true,
                            LeafPartialTphEntityIds: []
                        )
                    );
                }
                else if (nextEdge.DeleteAction == DomainForeignKeyDeleteAction.Cascade)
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
        IReadOnlyList<RetainedEntityGraphInput> entities,
        Dictionary<TableKey, TableOwnership> tableOwners,
        Dictionary<TableKey, List<RawForeignKeyEdge>> incomingByParentRoot
    )
    {
        if (entities.Count == 0)
        {
            return [];
        }

        var tableUsers = BuildTableUserMap(entities);
        var entityById = new Dictionary<Guid, RetainedEntityGraphInput>(entities.Count);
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
            var visitedTables = new HashSet<TableKey>();
            var queue = new Queue<TableKey>();

            foreach (var physicalTable in parentEntity.PhysicalTables)
            {
                var startKey = new TableKey(physicalTable.Schema, physicalTable.TableName);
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
                    if (MatchesAnyTptInheritanceLink(parentEntity.TptHierarchyLinks, edge))
                    {
                        continue;
                    }

                    var childRoot = new TableKey(edge.ChildRootSchema, edge.ChildRootTable);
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
            RetainedEntityGraphInput? bestZero = null;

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

    private static RetainedEntityGraphInput SelectCycleBreakCandidate(
        HashSet<Guid> remaining,
        Dictionary<Guid, RetainedEntityGraphInput> entityById,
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

        RetainedEntityGraphInput? best = null;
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

    private static PlannedCascadeHop CreateHop(RawForeignKeyEdge edge)
    {
        var isSelfRef =
            string.Equals(edge.ChildRootSchema, edge.ParentRootSchema, StringComparison.Ordinal)
            && string.Equals(edge.ChildRootTable, edge.ParentRootTable, StringComparison.Ordinal);

        return new PlannedCascadeHop(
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
        IReadOnlyList<DomainTptInheritanceLink> links,
        RawForeignKeyEdge edge
    )
    {
        for (var i = 0; i < links.Count; i++)
        {
            var link = links[i];
            if (
                string.Equals(edge.ChildSchema, link.ChildSchema, StringComparison.Ordinal)
                && string.Equals(edge.ChildTable, link.ChildTable, StringComparison.Ordinal)
                && string.Equals(edge.ParentSchema, link.ParentSchema, StringComparison.Ordinal)
                && string.Equals(edge.ParentTable, link.ParentTable, StringComparison.Ordinal)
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

    private static int CompareEntityOrder(
        RetainedEntityGraphInput left,
        RetainedEntityGraphInput right
    )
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

    private static int CompareRawEdges(RawForeignKeyEdge left, RawForeignKeyEdge right)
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

    private static int CompareBlockingPaths(PlannedBlockingPath left, PlannedBlockingPath right)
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

    private readonly struct TableKey(string schema, string table) : IEquatable<TableKey>
    {
        public string Schema { get; } = schema;

        public string Table { get; } = table;

        public bool Equals(TableKey other) =>
            string.Equals(Schema, other.Schema, StringComparison.Ordinal)
            && string.Equals(Table, other.Table, StringComparison.Ordinal);

        public override bool Equals(object? obj) => obj is TableKey other && Equals(other);

        public override int GetHashCode()
        {
            var hash = new HashCode();
            hash.Add(Schema, StringComparer.Ordinal);
            hash.Add(Table, StringComparer.Ordinal);
            return hash.ToHashCode();
        }

        public static bool operator ==(TableKey left, TableKey right) => left.Equals(right);

        public static bool operator !=(TableKey left, TableKey right) => !left.Equals(right);
    }

    private sealed class TableOwnership
    {
        public List<RetainedEntityGraphInput> Entities { get; } = [];

        public bool HasFullTableOwner { get; private set; }

        public List<Guid> PartialTphEntityIds { get; } = [];

        public void Add(RetainedEntityGraphInput entity)
        {
            Entities.Add(entity);
            if (entity.MatchesAllRowsInPhysicalTable)
            {
                HasFullTableOwner = true;
            }
            else if (!PartialTphEntityIds.Contains(entity.EntityId))
            {
                PartialTphEntityIds.Add(entity.EntityId);
            }
        }

        public void SortPartialTphIds()
        {
            PartialTphEntityIds.Sort(
                static (a, b) => StringComparer.Ordinal.Compare(a.ToString("D"), b.ToString("D"))
            );
        }
    }
}
