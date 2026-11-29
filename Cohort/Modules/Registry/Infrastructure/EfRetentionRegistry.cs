using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Registry.Infrastructure;

/// <summary>
/// Projects EF Core's <see cref="IModel"/> into Cohort's immutable table, column, key, anchor,
/// tenant, discriminator, anonymise, and erasure-subject metadata consumed by SQL builders.
/// </summary>
// TODO(v1.1): Smell — this class walks EF Core's logical IEntityType inheritance trees (BaseType,
// GetDerivedTypes, GetMappingStrategy, and StoreObjectIdentifier.Table) by hand instead of reading
// EF Core's pre-computed relational model via IEntityType.GetTableMappings() and
// IModel.GetRelationalModel(). Leaving as-is for v1.0 because all 164 oracle and 507 Layer B cases
// are green; simplify onto GetTableMappings() / GetRelationalModel() in v1.1.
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

    internal static bool IsCohortInternalOrOwned(IEntityType entityType) =>
        _cohortInternalEntityTypes.Contains(entityType.ClrType) || entityType.IsOwned();

    internal static bool IsRetainedInHierarchy(IEntityType entityType) =>
        FindNearestRetainOwner(entityType) is not null;

    internal static bool HasRetainedTenantlessEntities(IModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        foreach (var entityType in model.GetEntityTypes())
        {
            if (IsCohortInternalOrOwned(entityType))
            {
                continue;
            }

            var clrType = entityType.ClrType;
            if (
                clrType.GetCustomAttribute<RetainAttribute>(inherit: false) is not null
                && clrType.GetCustomAttribute<RetentionTenantlessAttribute>(inherit: false)
                    is not null
            )
            {
                return true;
            }
        }

        return false;
    }

    private static IEntityType? FindNearestRetainOwner(IEntityType entityType)
    {
        for (var current = entityType; current is not null; current = current.BaseType)
        {
            if (current.ClrType.GetCustomAttribute<RetainAttribute>(inherit: false) is not null)
            {
                return current;
            }
        }

        return null;
    }

    private static int GetInheritanceDepth(IEntityType entityType)
    {
        var depth = 0;
        for (var current = entityType.BaseType; current is not null; current = current.BaseType)
        {
            depth++;
        }

        return depth;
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
            .Where(et => !IsCohortInternalOrOwned(et))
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

            if (!RetentionEntityIds.TryGetEntityId(clrType, out var entityId, out var idError))
            {
                throw new InvalidOperationException(idError);
            }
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
            var tenantProperty = ResolveTenantProperty(entityType, options, isTenantless);

            var mappingKind = ClassifyMappingKind(entityType);

            var anchorStoreObject =
                mappingKind == EntityMappingKind.Tpt
                && anchorProperty.DeclaringType is IEntityType anchorDeclaringEntity
                    ? StoreObjectIdentifier.Create(anchorDeclaringEntity, StoreObjectType.Table)
                    : storeObject;
            var anchorColumn = CreateColumnMetadata(anchorProperty, anchorStoreObject);

            var tenantStoreObject =
                mappingKind == EntityMappingKind.Tpt
                && tenantProperty?.DeclaringType is IEntityType tenantDeclaringEntity
                    ? StoreObjectIdentifier.Create(tenantDeclaringEntity, StoreObjectType.Table)
                    : storeObject;
            var tenantColumn = tenantProperty is not null
                ? CreateColumnMetadata(tenantProperty, tenantStoreObject)
                : null;

            IReadOnlyList<PhysicalTableTarget> physicalTables;
            TphFilterMetadata? tphFilter = null;
            TptHierarchyMetadata? tptHierarchy = null;

            switch (mappingKind)
            {
                case EntityMappingKind.Tph:
                    if (tableName is not null && resolvedSchema is not null)
                    {
                        physicalTables =
                        [
                            new PhysicalTableTarget(
                                resolvedSchema,
                                tableName,
                                pkColumns,
                                anchorColumn,
                                tenantColumn,
                                BuildTableMappedProperties(entityType, storeObject),
                                entityType.ClrType
                            ),
                        ];
                        tphFilter = BuildTphFilter(entityType, storeObject);
                    }
                    else
                    {
                        physicalTables = BuildOwnedConcreteTables(
                            entityType,
                            defaultSchema,
                            retainAttr.AnchorMember,
                            tenantProperty
                        );

                        if (physicalTables.Count == 1)
                        {
                            var singleTarget = physicalTables[0];
                            tableName = singleTarget.TableName;
                            resolvedSchema = singleTarget.Schema;
                            pkColumns = [.. singleTarget.PrimaryKeyColumns];
                            anchorColumn = singleTarget.AnchorColumn ?? anchorColumn;
                            tenantColumn = singleTarget.TenantColumn;
                            tphFilter = BuildTphFilter(
                                entityType,
                                StoreObjectIdentifier.Table(
                                    singleTarget.TableName,
                                    singleTarget.Schema
                                )
                            );
                        }
                        else
                        {
                            tphFilter = BuildTphFilter(entityType, storeObject);
                        }
                    }

                    break;

                case EntityMappingKind.Tpt:
                    (tptHierarchy, physicalTables) = BuildTptMetadata(
                        entityType,
                        tableName,
                        resolvedSchema,
                        defaultSchema,
                        pkColumns,
                        anchorProperty,
                        anchorColumn,
                        tenantProperty,
                        tenantColumn
                    );
                    break;

                case EntityMappingKind.Tpc:
                    physicalTables = BuildOwnedConcreteTables(
                        entityType,
                        defaultSchema,
                        retainAttr.AnchorMember,
                        tenantProperty
                    );
                    break;

                default:
                    physicalTables =
                        tableName is not null && resolvedSchema is not null
                            ?
                            [
                                new PhysicalTableTarget(
                                    resolvedSchema,
                                    tableName,
                                    pkColumns,
                                    anchorColumn,
                                    tenantColumn,
                                    BuildTableMappedProperties(entityType, storeObject),
                                    entityType.ClrType
                                ),
                            ]
                            : [];
                    break;
            }

            var mappedProperties = BuildEntityMappedProperties(
                entityType,
                mappingKind,
                tableName,
                resolvedSchema,
                defaultSchema,
                physicalTables
            );
            var (anonymiseMembers, anonymisedAtPropertyName) = BuildAnonymisationMetadata(
                entityType,
                mappedProperties
            );
            var erasureSubjectColumns = BuildErasureSubjectColumns(
                entityType,
                mappingKind,
                tableName,
                resolvedSchema,
                defaultSchema,
                physicalTables,
                mappedProperties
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
                    TenantColumn: tenantColumn,
                    IsTenantless: isTenantless,
                    MappingKind: mappingKind,
                    PhysicalTables: physicalTables,
                    TphFilter: tphFilter,
                    TptHierarchy: tptHierarchy,
                    MappedProperties: mappedProperties,
                    AnonymiseMembers: anonymiseMembers,
                    AnonymisedAtPropertyName: anonymisedAtPropertyName,
                    ErasureSubjectColumns: erasureSubjectColumns
                )
            );
        }

        return new EfRetentionRegistry(cohortSchema, entities);
    }

    private static TphFilterMetadata? BuildTphFilter(
        IEntityType entityType,
        StoreObjectIdentifier? storeObject
    )
    {
        var rootType = entityType.GetRootType();
        var discriminatorProperty = rootType.FindDiscriminatorProperty();
        if (discriminatorProperty is null)
        {
            return null;
        }

        var discriminatorColumn = CreateColumnMetadata(discriminatorProperty, storeObject);
        var anyDerivedHasRetain = entityType
            .GetDerivedTypes()
            .Any(dt => dt.ClrType.GetCustomAttribute<RetainAttribute>(inherit: false) is not null);
        var matchesAllRows = entityType.BaseType is null && !anyDerivedHasRetain;

        var hierarchyTypes = new List<IEntityType> { rootType };
        hierarchyTypes.AddRange(
            rootType
                .GetDerivedTypes()
                .OrderBy(GetInheritanceDepth)
                .ThenBy(et => et.Name, StringComparer.Ordinal)
        );

        var includedValues = new List<object>();
        var seen = new HashSet<object>();
        foreach (var candidate in hierarchyTypes)
        {
            if (candidate.ClrType.IsAbstract)
            {
                continue;
            }

            if (!ReferenceEquals(FindNearestRetainOwner(candidate), entityType))
            {
                continue;
            }

            var discriminatorValue = candidate.GetDiscriminatorValue();
            if (discriminatorValue is not null && seen.Add(discriminatorValue))
            {
                includedValues.Add(discriminatorValue);
            }
        }

        return new TphFilterMetadata(discriminatorColumn, matchesAllRows, includedValues);
    }

    private static (
        TptHierarchyMetadata Hierarchy,
        IReadOnlyList<PhysicalTableTarget> PhysicalTables
    ) BuildTptMetadata(
        IEntityType entityType,
        string? tableName,
        string? resolvedSchema,
        string defaultSchema,
        IReadOnlyList<ColumnMetadata> pkColumns,
        IProperty anchorProperty,
        ColumnMetadata anchorColumn,
        IProperty? tenantProperty,
        ColumnMetadata? tenantColumn
    )
    {
        var ancestorTypes = new List<IEntityType>();
        for (var ancestor = entityType.BaseType; ancestor is not null; ancestor = ancestor.BaseType)
        {
            if (ancestor.GetTableName() is not null)
            {
                ancestorTypes.Add(ancestor);
            }
        }

        var anchorTableIndex = ReferenceEquals(anchorProperty.DeclaringType, entityType)
            ? -1
            : ancestorTypes.FindIndex(a => ReferenceEquals(a, anchorProperty.DeclaringType));
        int? tenantTableIndex =
            tenantProperty is null ? null
            : ReferenceEquals(tenantProperty.DeclaringType, entityType) ? -1
            : ancestorTypes.FindIndex(a => ReferenceEquals(a, tenantProperty.DeclaringType));

        var ancestorTables = new List<PhysicalTableTarget>(ancestorTypes.Count);
        for (var i = 0; i < ancestorTypes.Count; i++)
        {
            var ancestor = ancestorTypes[i];
            ancestorTables.Add(
                BuildPhysicalTableTarget(
                    ancestor,
                    defaultSchema,
                    anchorColumn: i == anchorTableIndex ? anchorColumn : null,
                    tenantColumn: i == tenantTableIndex ? tenantColumn : null
                )
            );
        }

        var ownedDescendants = new List<(int Depth, PhysicalTableTarget Target)>();
        var excludedSubtypes = new List<PhysicalTableTarget>();
        foreach (var derived in entityType.GetDerivedTypes())
        {
            if (derived.GetTableName() is null)
            {
                continue;
            }

            if (ReferenceEquals(FindNearestRetainOwner(derived), entityType))
            {
                ownedDescendants.Add(
                    (
                        GetInheritanceDepth(derived),
                        BuildPhysicalTableTarget(
                            derived,
                            defaultSchema,
                            anchorColumn: null,
                            tenantColumn: null
                        )
                    )
                );
            }
            else if (
                derived.ClrType.GetCustomAttribute<RetainAttribute>(inherit: false) is not null
                && derived.BaseType is not null
                && ReferenceEquals(FindNearestRetainOwner(derived.BaseType), entityType)
            )
            {
                excludedSubtypes.Add(
                    BuildPhysicalTableTarget(
                        derived,
                        defaultSchema,
                        anchorColumn: null,
                        tenantColumn: null
                    )
                );
            }
        }

        var ownedDescendantTables = ownedDescendants
            .OrderByDescending(x => x.Depth)
            .ThenBy(x => x.Target.Schema, StringComparer.Ordinal)
            .ThenBy(x => x.Target.TableName, StringComparer.Ordinal)
            .Select(x => x.Target)
            .ToList();

        var excludedSubtypeTables = excludedSubtypes
            .OrderBy(t => t.Schema, StringComparer.Ordinal)
            .ThenBy(t => t.TableName, StringComparer.Ordinal)
            .ToList();

        var inheritanceLinks = new List<TptInheritanceLink>();
        var rootType = entityType.GetRootType();
        foreach (var derived in rootType.GetDerivedTypes())
        {
            var childTable = derived.GetTableName();
            var parent = derived.BaseType;
            var parentTable = parent?.GetTableName();
            if (childTable is null || parent is null || parentTable is null)
            {
                continue;
            }

            var childSchema = derived.GetSchema() ?? defaultSchema;
            var parentSchema = parent.GetSchema() ?? defaultSchema;
            var childStoreObject = StoreObjectIdentifier.Create(derived, StoreObjectType.Table);
            var parentStoreObject = StoreObjectIdentifier.Create(parent, StoreObjectType.Table);

            var childPkColumns = derived
                .FindPrimaryKey()!
                .Properties.Select(p => CreateColumnMetadata(p, childStoreObject).ColumnName)
                .ToList();
            var parentPkColumns = parent
                .FindPrimaryKey()!
                .Properties.Select(p => CreateColumnMetadata(p, parentStoreObject).ColumnName)
                .ToList();

            inheritanceLinks.Add(
                new TptInheritanceLink(
                    childSchema,
                    childTable,
                    childPkColumns,
                    parentSchema,
                    parentTable,
                    parentPkColumns
                )
            );
        }

        inheritanceLinks = inheritanceLinks
            .OrderBy(l => l.ChildSchema, StringComparer.Ordinal)
            .ThenBy(l => l.ChildTable, StringComparer.Ordinal)
            .ThenBy(l => l.ParentSchema, StringComparer.Ordinal)
            .ThenBy(l => l.ParentTable, StringComparer.Ordinal)
            .ToList();

        var distinctTables =
            new Dictionary<(string Schema, string TableName), PhysicalTableTarget>();
        if (tableName is not null && resolvedSchema is not null)
        {
            var owningStoreObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);
            var owningTarget = new PhysicalTableTarget(
                resolvedSchema,
                tableName,
                pkColumns,
                anchorTableIndex == -1 ? anchorColumn : null,
                tenantTableIndex == -1 ? tenantColumn : null,
                BuildTableMappedProperties(entityType, owningStoreObject),
                entityType.ClrType
            );
            distinctTables.TryAdd((owningTarget.Schema, owningTarget.TableName), owningTarget);
        }

        foreach (var ancestorTable in ancestorTables)
        {
            distinctTables.TryAdd((ancestorTable.Schema, ancestorTable.TableName), ancestorTable);
        }

        foreach (var descendantTable in ownedDescendantTables)
        {
            distinctTables.TryAdd(
                (descendantTable.Schema, descendantTable.TableName),
                descendantTable
            );
        }

        var physicalTables = distinctTables
            .Values.OrderBy(t => t.Schema, StringComparer.Ordinal)
            .ThenBy(t => t.TableName, StringComparer.Ordinal)
            .ToList();

        var hierarchy = new TptHierarchyMetadata(
            ancestorTables,
            ownedDescendantTables,
            excludedSubtypeTables,
            inheritanceLinks,
            anchorTableIndex,
            tenantTableIndex
        );

        return (hierarchy, physicalTables);
    }

    private static List<PhysicalTableTarget> BuildOwnedConcreteTables(
        IEntityType entityType,
        string defaultSchema,
        string anchorMemberName,
        IProperty? tenantProperty
    )
    {
        var candidates = new List<IEntityType> { entityType };
        candidates.AddRange(entityType.GetDerivedTypes());

        var distinctTargets =
            new Dictionary<(string Schema, string TableName), PhysicalTableTarget>();
        foreach (var candidate in candidates)
        {
            if (candidate.ClrType.IsAbstract)
            {
                continue;
            }

            var candidateTable = candidate.GetTableName();
            if (candidateTable is null)
            {
                continue;
            }

            if (!ReferenceEquals(FindNearestRetainOwner(candidate), entityType))
            {
                continue;
            }

            var candidateStoreObject = StoreObjectIdentifier.Create(
                candidate,
                StoreObjectType.Table
            );
            var candidateAnchorProp = candidate.FindProperty(anchorMemberName)!;
            var candidateAnchor = CreateColumnMetadata(candidateAnchorProp, candidateStoreObject);
            var candidateTenant =
                tenantProperty is not null
                && candidate.FindProperty(tenantProperty.Name) is { } concreteTenantProp
                    ? CreateColumnMetadata(concreteTenantProp, candidateStoreObject)
                    : null;

            var target = BuildPhysicalTableTarget(
                candidate,
                defaultSchema,
                candidateAnchor,
                candidateTenant
            );
            distinctTargets.TryAdd((target.Schema, target.TableName), target);
        }

        return distinctTargets
            .Values.OrderBy(t => t.Schema, StringComparer.Ordinal)
            .ThenBy(t => t.TableName, StringComparer.Ordinal)
            .ToList();
    }

    private static PhysicalTableTarget BuildPhysicalTableTarget(
        IEntityType entityType,
        string defaultSchema,
        ColumnMetadata? anchorColumn,
        ColumnMetadata? tenantColumn
    )
    {
        var tableLocation = TryGetTableLocation(entityType, defaultSchema)
            ?? throw new InvalidOperationException(
                $"Entity '{entityType.ClrType.Name}' is not mapped to a table."
            );
        var pkColumns = entityType
            .FindPrimaryKey()!
            .Properties.Select(p => CreateColumnMetadata(p, tableLocation.StoreObject))
            .ToList();
        var mappedProperties = BuildTableMappedProperties(entityType, tableLocation.StoreObject);

        return new PhysicalTableTarget(
            tableLocation.Schema,
            tableLocation.TableName,
            pkColumns,
            anchorColumn,
            tenantColumn,
            mappedProperties,
            entityType.ClrType
        );
    }

    private static (
        string Schema,
        string TableName,
        StoreObjectIdentifier? StoreObject
    )? TryGetTableLocation(IEntityType entityType, string defaultSchema)
    {
        var tableName = entityType.GetTableName();
        if (tableName is null)
        {
            return null;
        }

        var resolvedSchema = entityType.GetSchema() ?? defaultSchema;
        var storeObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);
        return (resolvedSchema, tableName, storeObject);
    }

    private static (
        string? Schema,
        string? TableName,
        ColumnMetadata Column
    ) ResolvePropertyTableAndColumn(
        IProperty property,
        IEntityType fallbackEntity,
        EntityMappingKind mappingKind,
        string? owningTableName,
        string? owningSchema,
        StoreObjectIdentifier? owningStoreObject,
        string defaultSchema,
        PhysicalTableTarget? matchingTableTarget,
        PhysicalTableTarget? firstConcreteTarget
    )
    {
        if (mappingKind == EntityMappingKind.Tpt)
        {
            var declaringEntity = property.DeclaringType as IEntityType ?? fallbackEntity;
            if (TryGetTableLocation(declaringEntity, defaultSchema) is { } declaringLocation)
            {
                return (
                    declaringLocation.Schema,
                    declaringLocation.TableName,
                    CreateColumnMetadata(property, declaringLocation.StoreObject)
                );
            }

            if (owningTableName is not null && owningSchema is not null)
            {
                return (
                    owningSchema,
                    owningTableName,
                    CreateColumnMetadata(property, owningStoreObject)
                );
            }

            return (null, null, CreateColumnMetadata(property, storeObject: null));
        }

        if (owningTableName is not null && owningSchema is not null)
        {
            if (
                matchingTableTarget?.MappedProperties is { } matchingMap
                && matchingMap.TryGetValue(property.Name, out var matchingColumn)
            )
            {
                return (owningSchema, owningTableName, matchingColumn);
            }

            var targetStoreObject = owningStoreObject
                ?? StoreObjectIdentifier.Create(fallbackEntity, StoreObjectType.Table);
            return (
                owningSchema,
                owningTableName,
                CreateColumnMetadata(property, targetStoreObject)
            );
        }

        if (firstConcreteTarget is not null)
        {
            var column =
                firstConcreteTarget.MappedProperties is { } firstMap
                && firstMap.TryGetValue(property.Name, out var firstColumn)
                    ? firstColumn
                    : CreateColumnMetadata(property, storeObject: null);
            return (firstConcreteTarget.Schema, firstConcreteTarget.TableName, column);
        }

        if (TryGetTableLocation(fallbackEntity, defaultSchema) is { } fallbackLocation)
        {
            return (
                fallbackLocation.Schema,
                fallbackLocation.TableName,
                CreateColumnMetadata(property, fallbackLocation.StoreObject)
            );
        }

        return (null, null, CreateColumnMetadata(property, storeObject: null));
    }

    private static Dictionary<string, ColumnMetadata> BuildTableMappedProperties(
        IEntityType entityType,
        StoreObjectIdentifier? storeObject
    )
    {
        var mapped = new Dictionary<string, ColumnMetadata>(StringComparer.Ordinal);
        foreach (var property in entityType.GetProperties())
        {
            if (storeObject is { } so && property.GetColumnName(so) is null)
            {
                continue;
            }

            mapped[property.Name] = CreateColumnMetadata(property, storeObject);
        }

        return mapped;
    }

    private static Dictionary<string, MappedPropertyMetadata> BuildEntityMappedProperties(
        IEntityType entityType,
        EntityMappingKind mappingKind,
        string? tableName,
        string? resolvedSchema,
        string defaultSchema,
        IReadOnlyList<PhysicalTableTarget> physicalTables
    )
    {
        var mapped = new Dictionary<string, MappedPropertyMetadata>(StringComparer.Ordinal);
        var firstConcreteTarget = physicalTables.Count > 0 ? physicalTables[0] : null;
        var entityStoreObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);
        var matchingTableTarget =
            tableName is not null && resolvedSchema is not null
                ? physicalTables.FirstOrDefault(t =>
                    string.Equals(t.TableName, tableName, StringComparison.Ordinal)
                    && string.Equals(t.Schema, resolvedSchema, StringComparison.Ordinal)
                )
                : null;

        foreach (var property in entityType.GetProperties())
        {
            var (propSchema, propTable, column) = ResolvePropertyTableAndColumn(
                property,
                entityType,
                mappingKind,
                tableName,
                resolvedSchema,
                entityStoreObject,
                defaultSchema,
                matchingTableTarget,
                firstConcreteTarget
            );

            mapped[property.Name] = new MappedPropertyMetadata(
                property.Name,
                column,
                propSchema,
                propTable
            );
        }

        return mapped;
    }

    private static (
        IReadOnlyList<AnonymiseMemberMetadata> Members,
        string? AnonymisedAtPropertyName
    ) BuildAnonymisationMetadata(
        IEntityType entityType,
        Dictionary<string, MappedPropertyMetadata> mappedProperties
    )
    {
        var members = new List<AnonymiseMemberMetadata>();
        string? anonymisedAtPropertyName = null;
        var clrType = entityType.ClrType;

        foreach (
            var property in entityType.GetProperties().OrderBy(p => p.Name, StringComparer.Ordinal)
        )
        {
            var mapped = mappedProperties[property.Name];

            var anonymiseAttr = FindPropertyAttribute<AnonymiseAttribute>(property, clrType);
            if (anonymiseAttr is not null)
            {
                members.Add(
                    new AnonymiseMemberMetadata(
                        property.Name,
                        mapped.Column,
                        mapped.TableSchema,
                        mapped.TableName,
                        AnonymiseMemberKind.BuiltIn,
                        anonymiseAttr.Method,
                        anonymiseAttr.Literal,
                        FactoryType: null
                    )
                );
            }

            var anonymiseWithAttr = FindPropertyAttribute<AnonymiseWithAttribute>(
                property,
                clrType
            );
            if (anonymiseWithAttr is not null)
            {
                members.Add(
                    new AnonymiseMemberMetadata(
                        property.Name,
                        mapped.Column,
                        mapped.TableSchema,
                        mapped.TableName,
                        AnonymiseMemberKind.Factory,
                        Method: null,
                        Literal: null,
                        FactoryType: anonymiseWithAttr.FactoryType
                    )
                );
            }

            if (
                anonymisedAtPropertyName is null
                && FindPropertyAttribute<RetentionAnonymisedAtAttribute>(property, clrType)
                    is not null
            )
            {
                anonymisedAtPropertyName = property.Name;
            }
        }

        return (members, anonymisedAtPropertyName);
    }

    private static List<ErasureSubjectColumnMetadata> BuildErasureSubjectColumns(
        IEntityType entityType,
        EntityMappingKind mappingKind,
        string? tableName,
        string? resolvedSchema,
        string defaultSchema,
        IReadOnlyList<PhysicalTableTarget> physicalTables,
        Dictionary<string, MappedPropertyMetadata> mappedProperties
    )
    {
        var columns = new List<ErasureSubjectColumnMetadata>();
        var targetsByTable =
            new Dictionary<(string Schema, string TableName), PhysicalTableTarget>();
        foreach (var target in physicalTables)
        {
            targetsByTable.TryAdd((target.Schema, target.TableName), target);
        }

        if (mappingKind == EntityMappingKind.Tpc)
        {
            var candidates = new List<IEntityType> { entityType };
            candidates.AddRange(entityType.GetDerivedTypes());

            foreach (var candidate in candidates)
            {
                if (candidate.ClrType.IsAbstract)
                {
                    continue;
                }

                if (TryGetTableLocation(candidate, defaultSchema) is not { } candidateLocation)
                {
                    continue;
                }

                if (!ReferenceEquals(FindNearestRetainOwner(candidate), entityType))
                {
                    continue;
                }

                targetsByTable.TryGetValue(
                    (candidateLocation.Schema, candidateLocation.TableName),
                    out var target
                );

                foreach (var property in candidate.GetProperties())
                {
                    var attr = FindPropertyAttribute<ErasureSubjectAttribute>(
                        property,
                        candidate.ClrType
                    );
                    if (attr is null)
                    {
                        continue;
                    }

                    if (
                        candidateLocation.StoreObject is { } so
                        && property.GetColumnName(so) is null
                    )
                    {
                        continue;
                    }

                    var column =
                        target?.MappedProperties is { } targetMap
                        && targetMap.TryGetValue(property.Name, out var targetColumn)
                            ? targetColumn
                            : CreateColumnMetadata(property, candidateLocation.StoreObject);

                    columns.Add(
                        new ErasureSubjectColumnMetadata(
                            attr.Kind,
                            property.Name,
                            column,
                            candidateLocation.Schema,
                            candidateLocation.TableName
                        )
                    );
                }
            }
        }
        else
        {
            var clrType = entityType.ClrType;
            foreach (var property in entityType.GetProperties())
            {
                var attr = FindPropertyAttribute<ErasureSubjectAttribute>(property, clrType);
                if (attr is null)
                {
                    continue;
                }

                var mapped = mappedProperties[property.Name];
                columns.Add(
                    new ErasureSubjectColumnMetadata(
                        attr.Kind,
                        property.Name,
                        mapped.Column,
                        mapped.TableSchema,
                        mapped.TableName
                    )
                );
            }

            var owningStoreObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);

            foreach (var derived in entityType.GetDerivedTypes())
            {
                if (!ReferenceEquals(FindNearestRetainOwner(derived), entityType))
                {
                    continue;
                }

                foreach (var property in derived.GetDeclaredProperties())
                {
                    var attr = FindPropertyAttribute<ErasureSubjectAttribute>(
                        property,
                        derived.ClrType
                    );
                    if (attr is null)
                    {
                        continue;
                    }

                    var (propSchema, propTable, column) = ResolvePropertyTableAndColumn(
                        property,
                        derived,
                        mappingKind,
                        tableName,
                        resolvedSchema,
                        owningStoreObject,
                        defaultSchema,
                        matchingTableTarget: null,
                        firstConcreteTarget: null
                    );

                    columns.Add(
                        new ErasureSubjectColumnMetadata(
                            attr.Kind,
                            property.Name,
                            column,
                            propSchema,
                            propTable
                        )
                    );
                }
            }
        }

        columns.Sort(
            static (left, right) =>
            {
                var cmp = StringComparer.Ordinal.Compare(left.PropertyName, right.PropertyName);
                if (cmp != 0)
                {
                    return cmp;
                }

                cmp = StringComparer.Ordinal.Compare(left.Kind, right.Kind);
                if (cmp != 0)
                {
                    return cmp;
                }

                cmp = StringComparer.Ordinal.Compare(left.TableSchema, right.TableSchema);
                if (cmp != 0)
                {
                    return cmp;
                }

                cmp = StringComparer.Ordinal.Compare(left.TableName, right.TableName);
                if (cmp != 0)
                {
                    return cmp;
                }

                return StringComparer.Ordinal.Compare(
                    left.Column.ColumnName,
                    right.Column.ColumnName
                );
            }
        );

        var seen =
            new HashSet<(string Kind, string? TableSchema, string? TableName, string ColumnName)>();
        var deduplicated = new List<ErasureSubjectColumnMetadata>(columns.Count);
        foreach (var entry in columns)
        {
            if (seen.Add((entry.Kind, entry.TableSchema, entry.TableName, entry.Column.ColumnName)))
            {
                deduplicated.Add(entry);
            }
        }

        return deduplicated;
    }

    private static TAttribute? FindPropertyAttribute<TAttribute>(
        IProperty property,
        Type entityClrType
    )
        where TAttribute : Attribute
    {
        var direct = property.PropertyInfo?.GetCustomAttribute<TAttribute>(inherit: false);
        if (direct is not null)
        {
            return direct;
        }

        for (
            var current = entityClrType;
            current is not null && current != typeof(object);
            current = current.BaseType
        )
        {
            var clrProperty = current
                .GetProperties(
                    BindingFlags.Public
                        | BindingFlags.NonPublic
                        | BindingFlags.Instance
                        | BindingFlags.DeclaredOnly
                )
                .FirstOrDefault(p =>
                    string.Equals(p.Name, property.Name, StringComparison.Ordinal)
                    && p.GetIndexParameters().Length == 0
                );
            var attr = clrProperty?.GetCustomAttribute<TAttribute>(inherit: false);
            if (attr is not null)
            {
                return attr;
            }
        }

        return null;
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
        var converter = property.FindTypeMapping()?.Converter ?? property.GetValueConverter();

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

    private static EntityMappingKind ClassifyMappingKind(IEntityType entityType)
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

        return EntityMappingKind.Plain;
    }
}
