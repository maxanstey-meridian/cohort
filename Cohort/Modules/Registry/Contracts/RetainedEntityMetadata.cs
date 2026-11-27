using Cohort.Domain;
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

internal enum AnonymiseMemberKind
{
    BuiltIn = 0,
    Factory = 1,
}

internal sealed record ColumnMetadata(
    string ColumnName,
    Type ClrType,
    string StoreType,
    ValueConverter? ValueConverter
);

internal sealed record MappedPropertyMetadata(
    string PropertyName,
    ColumnMetadata Column,
    string? TableSchema,
    string? TableName
);

internal sealed record AnonymiseMemberMetadata(
    string PropertyName,
    ColumnMetadata Column,
    string? TableSchema,
    string? TableName,
    AnonymiseMemberKind Kind,
    AnonymiseMethod? Method,
    string? Literal,
    Type? FactoryType
);

internal sealed record ErasureSubjectColumnMetadata(
    string Kind,
    string PropertyName,
    ColumnMetadata Column,
    string? TableSchema,
    string? TableName
);

internal sealed record PhysicalTableTarget(
    string Schema,
    string TableName,
    IReadOnlyList<ColumnMetadata> PrimaryKeyColumns,
    ColumnMetadata? AnchorColumn,
    ColumnMetadata? TenantColumn,
    IReadOnlyDictionary<string, ColumnMetadata>? MappedProperties = null,
    Type? ConcreteClrType = null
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
    TptHierarchyMetadata? TptHierarchy,
    IReadOnlyDictionary<string, MappedPropertyMetadata> MappedProperties,
    IReadOnlyList<AnonymiseMemberMetadata> AnonymiseMembers,
    string? AnonymisedAtPropertyName,
    IReadOnlyList<ErasureSubjectColumnMetadata> ErasureSubjectColumns
);
