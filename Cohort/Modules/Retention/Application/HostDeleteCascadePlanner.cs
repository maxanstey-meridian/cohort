using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application;

internal sealed record PlannedHostDeleteCascadePath(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<CascadePathHop> Hops,
    RetainedEntityMetadata DescendantEntity
);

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

    private static Dictionary<TableKey, List<RetainedEntityMetadata>> BuildOwnedTableMap(
        IReadOnlyList<RetainedEntityMetadata> entities
    )
    {
        var map = new Dictionary<TableKey, List<RetainedEntityMetadata>>();
        foreach (var entity in entities)
        {
            var seenForEntity = new HashSet<TableKey>();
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

    private static IEnumerable<TableKey> EnumerateOwnedTables(RetainedEntityMetadata entity)
    {
        if (entity.TptHierarchy is not null)
        {
            if (entity.Schema is not null && entity.TableName is not null)
            {
                yield return new TableKey(entity.Schema, entity.TableName);
            }

            foreach (var ownedDescendant in entity.TptHierarchy.OwnedDescendantTables)
            {
                yield return new TableKey(ownedDescendant.Schema, ownedDescendant.TableName);
            }

            yield break;
        }

        foreach (var physicalTable in entity.PhysicalTables)
        {
            yield return new TableKey(physicalTable.Schema, physicalTable.TableName);
        }
    }

    private static Dictionary<TableKey, List<ForeignKeyEdge>> BuildIncomingCascadeEdgeIndex(
        IReadOnlyList<ForeignKeyEdge> edges
    )
    {
        var index = new Dictionary<TableKey, List<ForeignKeyEdge>>();
        foreach (var edge in edges)
        {
            if (edge.DeleteAction != ForeignKeyDeleteAction.Cascade)
            {
                continue;
            }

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
            list.Sort(CompareEdges);
        }

        return index;
    }

    private static List<PlannedHostDeleteCascadePath> PlanForEntity(
        RetainedEntityMetadata targetEntity,
        Dictionary<TableKey, List<RetainedEntityMetadata>> ownedTableMap,
        Dictionary<TableKey, List<ForeignKeyEdge>> incomingCascadeByParentRoot
    )
    {
        var results = new List<PlannedHostDeleteCascadePath>();
        var seenStartTables = new HashSet<TableKey>();
        var selfOwnedTptTables = BuildSelfOwnedTptTableSet(targetEntity);
        var tptLinks = targetEntity.TptHierarchy?.InheritanceLinks ?? [];

        foreach (var physicalTable in targetEntity.PhysicalTables)
        {
            var startKey = new TableKey(physicalTable.Schema, physicalTable.TableName);
            if (!seenStartTables.Add(startKey))
            {
                continue;
            }

            if (!incomingCascadeByParentRoot.TryGetValue(startKey, out var directIncoming))
            {
                continue;
            }

            var visitedTables = new HashSet<TableKey>();
            var visitedSelfRefs = new HashSet<TableKey>();
            var currentHops = new List<CascadePathHop>();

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
                    visitedTables,
                    visitedSelfRefs,
                    currentHops,
                    results
                );
            }
        }

        results.Sort(ComparePlannedPaths);
        return results;
    }

    private static HashSet<TableKey> BuildSelfOwnedTptTableSet(RetainedEntityMetadata entity)
    {
        var set = new HashSet<TableKey>();
        if (entity.TptHierarchy is null)
        {
            return set;
        }

        if (entity.Schema is not null && entity.TableName is not null)
        {
            set.Add(new TableKey(entity.Schema, entity.TableName));
        }

        foreach (var ownedDescendant in entity.TptHierarchy.OwnedDescendantTables)
        {
            set.Add(new TableKey(ownedDescendant.Schema, ownedDescendant.TableName));
        }

        return set;
    }

    private static void WalkCascadePath(
        TableKey startKey,
        ForeignKeyEdge edge,
        IReadOnlyList<TptInheritanceLink> tptLinks,
        HashSet<TableKey> selfOwnedTptTables,
        Dictionary<TableKey, List<RetainedEntityMetadata>> ownedTableMap,
        Dictionary<TableKey, List<ForeignKeyEdge>> incomingCascadeByParentRoot,
        HashSet<TableKey> visitedTables,
        HashSet<TableKey> visitedSelfRefs,
        List<CascadePathHop> currentHops,
        List<PlannedHostDeleteCascadePath> results
    )
    {
        var childRoot = new TableKey(edge.ChildRootSchema, edge.ChildRootTable);
        var parentRoot = new TableKey(edge.ParentRootSchema, edge.ParentRootTable);
        var isSelfRef = childRoot == parentRoot;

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
        try
        {
            if (ownedTableMap.TryGetValue(childRoot, out var owners))
            {
                var hopSnapshot = currentHops.ToArray();
                foreach (var descendantEntity in owners)
                {
                    results.Add(
                        new PlannedHostDeleteCascadePath(
                            startKey.Schema,
                            startKey.Table,
                            hopSnapshot,
                            descendantEntity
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
                    visitedTables,
                    visitedSelfRefs,
                    currentHops,
                    results
                );
            }
        }
        finally
        {
            currentHops.RemoveAt(currentHops.Count - 1);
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
        HashSet<TableKey> selfOwnedTptTables,
        ForeignKeyEdge edge
    )
    {
        if (links.Count == 0 || selfOwnedTptTables.Count == 0)
        {
            return false;
        }

        var childRoot = new TableKey(edge.ChildRootSchema, edge.ChildRootTable);
        if (!selfOwnedTptTables.Contains(childRoot))
        {
            return false;
        }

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
}
