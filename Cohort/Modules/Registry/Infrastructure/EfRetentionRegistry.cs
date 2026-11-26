using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Application;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Registry.Infrastructure;

internal sealed class EfRetentionRegistry : IRetentionRegistry
{
    private static readonly HashSet<Type> _cohortInternalEntityTypes =
    [
        typeof(CohortTableSchema.CohortRetentionHoldRecord),
        typeof(CohortTableSchema.CohortRetentionRunRecord),
        typeof(CohortTableSchema.CohortRetentionRunEntitySummaryRecord),
        typeof(CohortTableSchema.CohortRetentionRunRowRecord),
    ];

    private readonly Dictionary<Guid, RetainedEntityMetadata> _byEntityId;

    private EfRetentionRegistry(string cohortSchema, IReadOnlyList<RetainedEntityMetadata> entities)
    {
        CohortSchema = cohortSchema;
        Entities = entities;
        _byEntityId = entities.ToDictionary(e => e.EntityId);
    }

    public string CohortSchema { get; }

    public IReadOnlyList<RetainedEntityMetadata> Entities { get; }

    public bool TryGetByEntityId(
        Guid entityId,
        [NotNullWhen(true)] out RetainedEntityMetadata? metadata
    ) => _byEntityId.TryGetValue(entityId, out metadata);

    internal static (bool IsNpgsql, string? DescribedProvider) InspectProvider(
        IDbContextOptions contextOptions
    )
    {
        ArgumentNullException.ThrowIfNull(contextOptions);

        var isNpgsql = contextOptions.Extensions.Any(e =>
            e.Info.IsDatabaseProvider
            && e.GetType().FullName?.Contains("Npgsql", StringComparison.OrdinalIgnoreCase) == true
        );
        if (isNpgsql)
        {
            return (true, CohortReadinessValidator.NpgsqlProviderName);
        }

        var providerExtension = contextOptions.Extensions.FirstOrDefault(e =>
            e.Info.IsDatabaseProvider
        );
        var described =
            providerExtension is null ? null
            : !string.IsNullOrWhiteSpace(providerExtension.Info.LogFragment)
                ? providerExtension.Info.LogFragment.Trim()
            : providerExtension.GetType().FullName;

        return (false, described);
    }

    internal static (bool IsNpgsql, string? DescribedProvider) InspectProvider(DbContext dbContext)
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        string? providerName = null;
        try
        {
            providerName = dbContext.Database.ProviderName;
        }
        catch (InvalidOperationException)
        {
            // Minimal provider probe extensions may not register IDatabaseProvider.
        }

        if (
            string.Equals(
                providerName,
                CohortReadinessValidator.NpgsqlProviderName,
                StringComparison.Ordinal
            )
        )
        {
            return (true, providerName);
        }

        var internalServices = ((IInfrastructure<IServiceProvider>)dbContext).Instance;
        var contextOptions = internalServices.GetService<IDbContextOptions>();
        if (contextOptions is not null)
        {
            var inspected = InspectProvider(contextOptions);
            if (inspected.IsNpgsql)
            {
                return inspected;
            }

            return (false, providerName ?? inspected.DescribedProvider);
        }

        return (false, providerName);
    }

    internal static ReadinessModelSnapshot BuildReadinessSnapshot(IModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        var schemaAnnotation =
            model.FindAnnotation(CohortTableSchema.SchemaAnnotationKey)?.Value as string;
        var defaultSchema = model.GetDefaultSchema() ?? CohortTableSchema.DefaultSchema;

        var mappedTables = new List<MappedTableSnapshot>();
        var entities = new List<EntityModelSnapshot>();

        foreach (var entityType in model.GetEntityTypes())
        {
            var tableName = entityType.GetTableName();
            var resolvedSchema = tableName is not null
                ? entityType.GetSchema() ?? defaultSchema
                : null;

            if (tableName is not null && resolvedSchema is not null)
            {
                var storeObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);
                var columns = entityType
                    .GetProperties()
                    .Select(p =>
                        storeObject is { } so
                            ? p.GetColumnName(so) ?? p.GetColumnName()
                            : p.GetColumnName()
                    )
                    .ToHashSet(StringComparer.Ordinal);
                mappedTables.Add(new MappedTableSnapshot(resolvedSchema, tableName, columns));
            }

            if (_cohortInternalEntityTypes.Contains(entityType.ClrType) || entityType.IsOwned())
            {
                continue;
            }

            var rootType = entityType.GetRootType();
            var pk = entityType.FindPrimaryKey();
            var mappedProperties = entityType
                .GetProperties()
                .ToDictionary(
                    p => p.Name,
                    p =>
                    {
                        var converter = p.GetValueConverter() ?? p.FindTypeMapping()?.Converter;
                        return new MappedPropertySnapshot(p.ClrType, converter?.ProviderClrType);
                    },
                    StringComparer.Ordinal
                );

            entities.Add(
                new EntityModelSnapshot(
                    ClrType: entityType.ClrType,
                    IsAbstract: entityType.ClrType.IsAbstract,
                    TableName: tableName,
                    Schema: resolvedSchema,
                    HasPrimaryKey: pk is not null && pk.Properties.Count > 0,
                    IsRetainedInHierarchy: IsRetainedInHierarchy(entityType),
                    RootClrType: rootType.ClrType,
                    RootHasDiscriminator: rootType.FindDiscriminatorProperty() is not null,
                    MappedProperties: mappedProperties
                )
            );
        }

        return new ReadinessModelSnapshot(schemaAnnotation, mappedTables, entities);
    }

    private static bool IsRetainedInHierarchy(IEntityType entityType)
    {
        for (var current = entityType; current is not null; current = current.BaseType)
        {
            if (current.ClrType.GetCustomAttribute<RetainAttribute>(inherit: false) is not null)
            {
                return true;
            }
        }

        return false;
    }

    internal static EfRetentionRegistry Build(IModel model, CohortOptions options)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(options);

        var cohortSchema =
            model.FindAnnotation(CohortTableSchema.SchemaAnnotationKey)?.Value as string
            ?? CohortTableSchema.DefaultSchema;
        var defaultSchema = model.GetDefaultSchema() ?? CohortTableSchema.DefaultSchema;

        var nonOwnedEntities = model
            .GetEntityTypes()
            .Where(et => !_cohortInternalEntityTypes.Contains(et.ClrType) && !et.IsOwned())
            .ToList();

        var entities = new List<RetainedEntityMetadata>();

        foreach (var entityType in nonOwnedEntities)
        {
            var clrType = entityType.ClrType;
            var retainAttr = clrType.GetCustomAttribute<RetainAttribute>(inherit: false);
            if (retainAttr is null)
            {
                continue;
            }

            var entityIdAttr = clrType.GetCustomAttribute<RetentionEntityIdAttribute>(
                inherit: false
            )!;
            var entityId = Guid.Parse(entityIdAttr.Id);
            var isTenantless =
                clrType.GetCustomAttribute<RetentionTenantlessAttribute>(inherit: false)
                is not null;

            var tableName = entityType.GetTableName();
            var resolvedSchema = tableName is not null
                ? entityType.GetSchema() ?? defaultSchema
                : null;
            var storeObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);

            var primaryKey = entityType.FindPrimaryKey()!;
            var pkColumns = primaryKey
                .Properties.Select(p => CreateColumnMetadata(p, storeObject))
                .ToList();

            var anchorProperty = entityType.FindProperty(retainAttr.AnchorMember)!;
            var anchorColumn = CreateColumnMetadata(anchorProperty, storeObject);

            var tenantProperty = ResolveTenantProperty(entityType, options, isTenantless);
            var tenantColumn = tenantProperty is not null
                ? CreateColumnMetadata(tenantProperty, storeObject)
                : null;

            var mappingKind = ClassifyMappingKind(
                entityType,
                tableName,
                resolvedSchema,
                defaultSchema,
                nonOwnedEntities
            );

            entities.Add(
                new RetainedEntityMetadata(
                    EntityType: clrType,
                    EntityId: entityId,
                    Category: retainAttr.Category,
                    TableName: tableName,
                    Schema: resolvedSchema,
                    PrimaryKeyColumns: pkColumns,
                    AnchorColumn: anchorColumn,
                    IsAnchorNullable: anchorProperty.IsNullable,
                    TenantColumn: tenantColumn,
                    IsTenantNullable: tenantProperty?.IsNullable ?? false,
                    IsTenantless: isTenantless,
                    MappingKind: mappingKind
                )
            );
        }

        return new EfRetentionRegistry(cohortSchema, entities);
    }

    private static ColumnMetadata CreateColumnMetadata(
        IProperty property,
        StoreObjectIdentifier? storeObject
    )
    {
        var columnName = storeObject is { } so
            ? property.GetColumnName(so) ?? property.GetColumnName()
            : property.GetColumnName();
        var storeType = storeObject is { } so2
            ? property.GetColumnType(so2) ?? property.GetColumnType()
            : property.GetColumnType();
        var converter = property.GetValueConverter() ?? property.FindTypeMapping()?.Converter;

        return new ColumnMetadata(columnName, property.ClrType, storeType, converter);
    }

    private static IProperty? ResolveTenantProperty(
        IEntityType entityType,
        CohortOptions options,
        bool isTenantless
    )
    {
        if (options.TenancyMode != TenancyMode.MultiTenant || isTenantless)
        {
            return null;
        }

        var annotatedProperty = CohortReadinessValidator
            .FindAnnotatedTenantProperties(entityType.ClrType)
            .FirstOrDefault();

        if (annotatedProperty is not null)
        {
            return entityType.FindProperty(annotatedProperty.Name);
        }

        return !string.IsNullOrWhiteSpace(options.TenantPropertyName)
            ? entityType.FindProperty(options.TenantPropertyName)
            : null;
    }

    private static EntityMappingKind ClassifyMappingKind(
        IEntityType entityType,
        string? tableName,
        string? resolvedSchema,
        string defaultSchema,
        List<IEntityType> nonOwnedEntities
    )
    {
        var mappingStrategy = entityType.GetMappingStrategy();
        if (
            string.Equals(
                mappingStrategy,
                RelationalAnnotationNames.TpcMappingStrategy,
                StringComparison.Ordinal
            )
        )
        {
            return EntityMappingKind.Tpc;
        }

        if (
            string.Equals(
                mappingStrategy,
                RelationalAnnotationNames.TptMappingStrategy,
                StringComparison.Ordinal
            )
        )
        {
            return EntityMappingKind.Tpt;
        }

        if (
            entityType.BaseType is not null
            || entityType.GetDerivedTypes().Any()
            || entityType.FindDiscriminatorProperty() is not null
        )
        {
            return EntityMappingKind.Tph;
        }

        if (tableName is not null && resolvedSchema is not null)
        {
            var sharesTableWithAnotherNonOwnedEntity = nonOwnedEntities.Any(other =>
                !ReferenceEquals(other, entityType)
                && string.Equals(other.GetTableName(), tableName, StringComparison.Ordinal)
                && string.Equals(
                    other.GetSchema() ?? defaultSchema,
                    resolvedSchema,
                    StringComparison.Ordinal
                )
            );

            if (sharesTableWithAnotherNonOwnedEntity)
            {
                return EntityMappingKind.TableSplitting;
            }
        }

        return EntityMappingKind.Plain;
    }
}
