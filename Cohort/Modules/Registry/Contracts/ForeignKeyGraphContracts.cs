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
    ForeignKeyDeleteAction DeleteAction,
    bool IsDeferrable,
    bool InitiallyDeferred,
    IReadOnlyList<string>? SetNullColumns
);

internal sealed record CascadePathHop(
    string ChildSchema,
    string ChildTable,
    IReadOnlyList<string> ChildColumns,
    string ParentSchema,
    string ParentTable,
    IReadOnlyList<string> ParentColumns,
    bool IsSelfReference
);

internal sealed record BlockingForeignKeyPath(
    string TargetSchema,
    string TargetTable,
    ForeignKeyDeleteAction TriggeringAction,
    IReadOnlyList<CascadePathHop> Hops,
    bool LeafMatchesAllRows,
    IReadOnlyList<TphFilterMetadata> LeafRetainedTphFilters
);

internal sealed record EntityForeignKeyPlan(
    Guid EntityId,
    IReadOnlyList<BlockingForeignKeyPath> BlockingPaths
);

internal sealed record ForeignKeyGraph(
    IReadOnlyList<ForeignKeyEdge> Edges,
    IReadOnlyList<Guid> ChildFirstEntityOrder,
    IReadOnlyDictionary<Guid, EntityForeignKeyPlan> EntityPlans
);
