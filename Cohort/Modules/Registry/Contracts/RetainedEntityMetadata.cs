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
    EntityMappingKind MappingKind
);
