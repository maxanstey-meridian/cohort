namespace Cohort.Modules.Registry.Contracts;

internal enum ForeignKeyDeleteAction
{
    Cascade = 0,
    Restrict = 1,
    NoAction = 2,
    SetNull = 3,
    SetDefault = 4,
}

internal sealed record ForeignKeyEdge(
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
    ForeignKeyDeleteAction DeleteAction
)
{
    internal CascadePathHop ToCascadePathHop()
    {
        var isSelfRef = (ChildRootSchema, ChildRootTable) == (ParentRootSchema, ParentRootTable);

        return new CascadePathHop(
            ChildSchema,
            ChildTable,
            ChildColumns,
            ParentSchema,
            ParentTable,
            ParentColumns,
            isSelfRef
        );
    }

    internal static int Compare(ForeignKeyEdge left, ForeignKeyEdge right)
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

    internal static int CompareStringLists(IReadOnlyList<string> left, IReadOnlyList<string> right)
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
}

internal sealed record CascadePathHop(
    string ChildSchema,
    string ChildTable,
    IReadOnlyList<string> ChildColumns,
    string ParentSchema,
    string ParentTable,
    IReadOnlyList<string> ParentColumns,
    bool IsSelfReference
)
{
    public bool Equals(CascadePathHop? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null)
        {
            return false;
        }

        return IsSelfReference == other.IsSelfReference
            && StringComparer.Ordinal.Equals(ChildSchema, other.ChildSchema)
            && StringComparer.Ordinal.Equals(ChildTable, other.ChildTable)
            && StringComparer.Ordinal.Equals(ParentSchema, other.ParentSchema)
            && StringComparer.Ordinal.Equals(ParentTable, other.ParentTable)
            && ChildColumns.SequenceEqual(other.ChildColumns, StringComparer.Ordinal)
            && ParentColumns.SequenceEqual(other.ParentColumns, StringComparer.Ordinal);
    }

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(IsSelfReference);
        hash.Add(ChildSchema, StringComparer.Ordinal);
        hash.Add(ChildTable, StringComparer.Ordinal);
        hash.Add(ParentSchema, StringComparer.Ordinal);
        hash.Add(ParentTable, StringComparer.Ordinal);
        for (var i = 0; i < ChildColumns.Count; i++)
        {
            hash.Add(ChildColumns[i], StringComparer.Ordinal);
        }

        for (var i = 0; i < ParentColumns.Count; i++)
        {
            hash.Add(ParentColumns[i], StringComparer.Ordinal);
        }

        return hash.ToHashCode();
    }
}

internal sealed record CascadeGraphEdge(int FromNodeId, int ToNodeId, CascadePathHop Hop)
{
    internal static int Compare(CascadeGraphEdge left, CascadeGraphEdge right)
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

        return left.Hop.IsSelfReference.CompareTo(right.Hop.IsSelfReference);
    }
}

internal sealed record BlockingRetainedNode(
    int NodeId,
    bool MatchesAllRows,
    IReadOnlyList<TphFilterMetadata> RetainedTphFilters
);

internal sealed record BlockingRestrictEdge(
    int FromNodeId,
    ForeignKeyDeleteAction TriggeringAction,
    CascadePathHop Hop
);

internal sealed record BlockingForeignKeyGraph(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<(string Schema, string Table)> Nodes,
    int TargetNodeId,
    IReadOnlyList<CascadeGraphEdge> CascadeEdges,
    IReadOnlyList<BlockingRetainedNode> RetainedTerminals,
    IReadOnlyList<BlockingRestrictEdge> RestrictTerminals
)
{
    public bool HasCascadeIntermediates
    {
        get
        {
            for (var i = 0; i < CascadeEdges.Count; i++)
            {
                if (CascadeEdges[i].FromNodeId != TargetNodeId)
                {
                    return true;
                }
            }

            for (var i = 0; i < RestrictTerminals.Count; i++)
            {
                if (RestrictTerminals[i].FromNodeId != TargetNodeId)
                {
                    return true;
                }
            }

            return IsTargetCascadeIntermediate();
        }
    }

    internal bool IsTargetCascadeIntermediate()
    {
        for (var i = 0; i < RetainedTerminals.Count; i++)
        {
            if (RetainedTerminals[i].NodeId == TargetNodeId && RetainedTerminals[i].MatchesAllRows)
            {
                return false;
            }
        }

        var targetEnteredByCascade = false;
        var targetHasOutgoingEdge = false;
        for (var i = 0; i < CascadeEdges.Count; i++)
        {
            var edge = CascadeEdges[i];
            if (edge.ToNodeId == TargetNodeId)
            {
                targetEnteredByCascade = true;
            }

            if (edge.FromNodeId == TargetNodeId)
            {
                targetHasOutgoingEdge = true;
            }
        }

        if (!targetEnteredByCascade)
        {
            return false;
        }

        if (targetHasOutgoingEdge)
        {
            return true;
        }

        for (var i = 0; i < RestrictTerminals.Count; i++)
        {
            if (RestrictTerminals[i].FromNodeId == TargetNodeId)
            {
                return true;
            }
        }

        return false;
    }
}

internal sealed record EntityForeignKeyPlan(
    Guid EntityId,
    IReadOnlyList<BlockingForeignKeyGraph> BlockingGraphs
);

internal sealed record ForeignKeyGraph(
    IReadOnlyList<ForeignKeyEdge> Edges,
    IReadOnlyList<Guid> ChildFirstEntityOrder,
    IReadOnlyDictionary<Guid, EntityForeignKeyPlan> EntityPlans
);
