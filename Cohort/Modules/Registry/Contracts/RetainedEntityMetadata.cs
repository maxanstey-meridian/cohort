using Microsoft.EntityFrameworkCore.Storage.ValueConversion;

namespace Cohort.Modules.Registry.Contracts;

internal enum EntityMappingKind
{
    Plain = 0,
    Tph = 1,
    Tpt = 2,
    Tpc = 3,
    TableSplitting = 4,
}

internal sealed record ColumnMetadata(
    string ColumnName,
    Type ClrType,
    string StoreType,
    ValueConverter? ValueConverter
);

internal sealed record PhysicalTableTarget(
    string Schema,
    string TableName,
    IReadOnlyList<ColumnMetadata> PrimaryKeyColumns,
    ColumnMetadata? AnchorColumn,
    ColumnMetadata? TenantColumn
);

internal sealed record TphFilterMetadata(
    ColumnMetadata DiscriminatorColumn,
    bool MatchesAllRows,
    IReadOnlyList<object> IncludedDiscriminatorValues
);

internal sealed record TptInheritanceLink(
    string ChildSchema,
    string ChildTable,
    IReadOnlyList<string> ChildPkColumns,
    string ParentSchema,
    string ParentTable,
    IReadOnlyList<string> ParentPkColumns
);

internal sealed record TptHierarchyMetadata(
    IReadOnlyList<PhysicalTableTarget> AncestorTables,
    IReadOnlyList<PhysicalTableTarget> OwnedDescendantTables,
    IReadOnlyList<PhysicalTableTarget> ExcludedSubtypeTables,
    IReadOnlyList<TptInheritanceLink> InheritanceLinks,
    int AnchorTableIndex,
    int? TenantTableIndex
);

internal sealed record RetainedEntityMetadata(
    Type EntityType,
    Guid EntityId,
    string Category,
    string? TableName,
    string? Schema,
    IReadOnlyList<ColumnMetadata> PrimaryKeyColumns,
    ColumnMetadata AnchorColumn,
    bool IsAnchorNullable,
    ColumnMetadata? TenantColumn,
    bool IsTenantNullable,
    bool IsTenantless,
    EntityMappingKind MappingKind,
    IReadOnlyList<PhysicalTableTarget> PhysicalTables,
    TphFilterMetadata? TphFilter,
    TptHierarchyMetadata? TptHierarchy
);
