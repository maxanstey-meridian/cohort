using Cohort.Domain;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;

namespace Cohort.Modules.Registry.Contracts;

internal enum EntityMappingKind
{
    Plain = 0,
    Tph = 1,
    Tpt = 2,
    Tpc = 3,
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
)
{
    internal bool Matches(ForeignKeyEdge edge) =>
        (edge.ChildSchema, edge.ChildTable) == (ChildSchema, ChildTable)
        && (edge.ParentSchema, edge.ParentTable) == (ParentSchema, ParentTable)
        && edge.ChildColumns.SequenceEqual(ChildPkColumns, StringComparer.Ordinal)
        && edge.ParentColumns.SequenceEqual(ParentPkColumns, StringComparer.Ordinal);

    internal static bool MatchesAny(IReadOnlyList<TptInheritanceLink> links, ForeignKeyEdge edge)
    {
        for (var i = 0; i < links.Count; i++)
        {
            if (links[i].Matches(edge))
            {
                return true;
            }
        }

        return false;
    }
}

internal sealed record TptHierarchyMetadata(
    IReadOnlyList<PhysicalTableTarget> AncestorTables,
    IReadOnlyList<PhysicalTableTarget> OwnedDescendantTables,
    IReadOnlyList<PhysicalTableTarget> ExcludedSubtypeTables,
    IReadOnlyList<TptInheritanceLink> InheritanceLinks,
    int AnchorTableIndex,
    int? TenantTableIndex
);

internal sealed record ExemptTableTarget(string Schema, string TableName);

internal sealed record ExemptEntityMetadata(
    Type EntityType,
    string Reason,
    IReadOnlyList<ExemptTableTarget> Tables
);

internal sealed record RetainedEntityMetadata(
    Type EntityType,
    Guid EntityId,
    string Category,
    string? TableName,
    string? Schema,
    IReadOnlyList<ColumnMetadata> PrimaryKeyColumns,
    ColumnMetadata AnchorColumn,
    ColumnMetadata? TenantColumn,
    bool IsTenantless,
    EntityMappingKind MappingKind,
    IReadOnlyList<PhysicalTableTarget> PhysicalTables,
    TphFilterMetadata? TphFilter,
    TptHierarchyMetadata? TptHierarchy,
    IReadOnlyDictionary<string, MappedPropertyMetadata> MappedProperties,
    IReadOnlyList<AnonymiseMemberMetadata> AnonymiseMembers,
    string? AnonymisedAtPropertyName,
    IReadOnlyList<ErasureSubjectColumnMetadata> ErasureSubjectColumns,
    string AnchorMember = ""
)
{
    internal bool IsEmptyPartialTph =>
        MappingKind == EntityMappingKind.Tph
        && TphFilter is { MatchesAllRows: false } filter
        && filter.IncludedDiscriminatorValues.Count == 0;

    internal IEnumerable<(string Schema, string Table)> EnumerateOwnedTables()
    {
        if (TptHierarchy is not null)
        {
            if (Schema is not null && TableName is not null)
            {
                yield return (Schema, TableName);
            }

            foreach (var ownedDescendant in TptHierarchy.OwnedDescendantTables)
            {
                yield return (ownedDescendant.Schema, ownedDescendant.TableName);
            }

            yield break;
        }

        foreach (var physicalTable in PhysicalTables)
        {
            yield return (physicalTable.Schema, physicalTable.TableName);
        }
    }
}
