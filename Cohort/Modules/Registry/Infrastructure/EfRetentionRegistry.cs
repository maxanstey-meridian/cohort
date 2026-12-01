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

    private EfRetentionRegistry(
        string cohortSchema,
        IReadOnlyList<RetainedEntityMetadata> entities,
        IReadOnlyList<ExemptEntityMetadata> exemptEntities
    )
    {
        CohortSchema = cohortSchema;
        Entities = entities;
        ExemptEntities = exemptEntities;
        _byEntityId = entities.ToDictionary(e => e.EntityId);
    }

    public string CohortSchema { get; }

    public IReadOnlyList<RetainedEntityMetadata> Entities { get; }

    public IReadOnlyList<ExemptEntityMetadata> ExemptEntities { get; }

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

        IServiceProvider internalServices;
        try
        {
            internalServices = ((IInfrastructure<IServiceProvider>)dbContext).Instance;
        }
        catch (InvalidOperationException)
        {
            return (false, providerName);
        }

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
        var exemptEntities = new List<ExemptEntityMetadata>();

        foreach (var entityType in nonOwnedEntities)
        {
            var clrType = entityType.ClrType;
            var retainAttr = clrType.GetCustomAttribute<RetainAttribute>(inherit: false);
            if (retainAttr is null)
            {
                var exemptAttr = clrType.GetCustomAttribute<ExemptFromRetentionAttribute>(
                    inherit: false
                );
                if (exemptAttr is not null)
                {
                    var exemptTableMapping = TryGetOwnTableMapping(entityType, defaultSchema);
                    IReadOnlyList<ExemptTableTarget> exemptTables = exemptTableMapping is not null
                        ?
                        [
                            new ExemptTableTarget(
                                exemptTableMapping.Table.Schema ?? defaultSchema,
                                exemptTableMapping.Table.Name
                            ),
                        ]
                        : [];

                    exemptEntities.Add(
                        new ExemptEntityMetadata(clrType, exemptAttr.Reason, exemptTables)
                    );
                }

                continue;
            }

            if (!RetentionEntityIds.TryGetEntityId(clrType, out var entityId, out var idError))
            {
                throw new InvalidOperationException(idError);
            }
            var isTenantless =
                clrType.GetCustomAttribute<RetentionTenantlessAttribute>(inherit: false)
                is not null;

            var ownTableMapping = TryGetOwnTableMapping(entityType, defaultSchema);
            var tableName = ownTableMapping?.Table.Name;
            var resolvedSchema = ownTableMapping is not null
                ? ownTableMapping.Table.Schema ?? defaultSchema
                : null;

            var primaryKey = entityType.FindPrimaryKey()!;
            var anchorProperty = entityType.FindProperty(retainAttr.AnchorMember)!;
            var tenantProperty = ResolveTenantProperty(entityType, options, isTenantless);
            var mappingKind = ClassifyMappingKind(entityType);

            var pkColumns = primaryKey
                .Properties.Select(p => GetColumnMetadata(ownTableMapping, p))
                .ToList();
            var anchorColumn = GetColumnMetadata(ownTableMapping, anchorProperty);
            var tenantColumn = tenantProperty is not null
                ? GetColumnMetadata(ownTableMapping, tenantProperty)
                : null;

            IReadOnlyList<PhysicalTableTarget> physicalTables;
            TphFilterMetadata? tphFilter = null;
            TptHierarchyMetadata? tptHierarchy = null;

            switch (mappingKind)
            {
                case EntityMappingKind.Tph:
                    if (ownTableMapping is not null)
                    {
                        physicalTables =
                        [
                            BuildPhysicalTableTarget(
                                ownTableMapping,
                                entityType,
                                defaultSchema,
                                anchorColumn,
                                tenantColumn
                            ),
                        ];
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
                        }
                    }

                    tphFilter = BuildTphFilter(
                        entityType,
                        resolvedSchema,
                        tableName,
                        defaultSchema
                    );
                    break;

                case EntityMappingKind.Tpt:
                    (tptHierarchy, physicalTables, anchorColumn, tenantColumn) = BuildTptMetadata(
                        entityType,
                        ownTableMapping,
                        defaultSchema,
                        anchorProperty,
                        tenantProperty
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
                    physicalTables = ownTableMapping is not null
                        ?
                        [
                            BuildPhysicalTableTarget(
                                ownTableMapping,
                                entityType,
                                defaultSchema,
                                anchorColumn,
                                tenantColumn
                            ),
                        ]
                        : [];
                    break;
            }

            var mappedProperties = BuildEntityMappedProperties(
                entityType,
                mappingKind,
                ownTableMapping,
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
                ownTableMapping,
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
                    ErasureSubjectColumns: erasureSubjectColumns,
                    AnchorMember: retainAttr.AnchorMember
                )
            );
        }

        return new EfRetentionRegistry(cohortSchema, entities, exemptEntities);
    }

    private static TphFilterMetadata? BuildTphFilter(
        IEntityType entityType,
        string? resolvedSchema,
        string? tableName,
        string defaultSchema
    )
    {
        var rootType = entityType.GetRootType();
        var discriminatorProperty = rootType.FindDiscriminatorProperty();
        if (discriminatorProperty is null)
        {
            return null;
        }

        var discriminatorColumn = ResolveDiscriminatorColumn(
            discriminatorProperty,
            resolvedSchema,
            tableName,
            defaultSchema
        );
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

    private static ColumnMetadata ResolveDiscriminatorColumn(
        IProperty discriminatorProperty,
        string? resolvedSchema,
        string? tableName,
        string defaultSchema
    )
    {
        if (resolvedSchema is not null && tableName is not null)
        {
            foreach (var mapping in discriminatorProperty.GetTableColumnMappings())
            {
                var table = mapping.TableMapping.Table;
                if (
                    string.Equals(table.Name, tableName, StringComparison.Ordinal)
                    && string.Equals(
                        table.Schema ?? defaultSchema,
                        resolvedSchema,
                        StringComparison.Ordinal
                    )
                )
                {
                    return CreateColumnMetadata(mapping);
                }
            }
        }

        return CreateUnmappedColumnMetadata(discriminatorProperty);
    }

    private static (
        TptHierarchyMetadata Hierarchy,
        IReadOnlyList<PhysicalTableTarget> PhysicalTables,
        ColumnMetadata AnchorColumn,
        ColumnMetadata? TenantColumn
    ) BuildTptMetadata(
        IEntityType entityType,
        ITableMapping? ownTableMapping,
        string defaultSchema,
        IProperty anchorProperty,
        IProperty? tenantProperty
    )
    {
        var ancestors = new List<(IEntityType EntityType, ITableMapping TableMapping)>();
        for (var ancestor = entityType.BaseType; ancestor is not null; ancestor = ancestor.BaseType)
        {
            if (TryGetOwnTableMapping(ancestor, defaultSchema) is { } ancestorMapping)
            {
                ancestors.Add((ancestor, ancestorMapping));
            }
        }

        (int TableIndex, ColumnMetadata Column) ResolveTptColumn(IProperty property)
        {
            var index = ReferenceEquals(property.DeclaringType, entityType)
                ? -1
                : ancestors.FindIndex(a => ReferenceEquals(a.EntityType, property.DeclaringType));
            var mapping = index == -1 ? ownTableMapping : ancestors[index].TableMapping;
            return (index, GetColumnMetadata(mapping, property));
        }

        var (anchorTableIndex, anchorColumn) = ResolveTptColumn(anchorProperty);
        int? tenantTableIndex = null;
        ColumnMetadata? tenantColumn = null;
        if (tenantProperty is not null)
        {
            (tenantTableIndex, tenantColumn) = ResolveTptColumn(tenantProperty);
        }

        var ancestorTables = new List<PhysicalTableTarget>(ancestors.Count);
        for (var i = 0; i < ancestors.Count; i++)
        {
            var (ancestor, ancestorMapping) = ancestors[i];
            ancestorTables.Add(
                BuildPhysicalTableTarget(
                    ancestorMapping,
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
            if (TryGetOwnTableMapping(derived, defaultSchema) is not { } derivedMapping)
            {
                continue;
            }

            if (ReferenceEquals(FindNearestRetainOwner(derived), entityType))
            {
                ownedDescendants.Add(
                    (
                        GetInheritanceDepth(derived),
                        BuildPhysicalTableTarget(
                            derivedMapping,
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
                        derivedMapping,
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
            var parent = derived.BaseType;
            if (
                parent is null
                || TryGetOwnTableMapping(derived, defaultSchema) is not { } childMapping
                || TryGetOwnTableMapping(parent, defaultSchema) is not { } parentMapping
            )
            {
                continue;
            }

            var childMapped = BuildTableMappedProperties(childMapping);
            var parentMapped = BuildTableMappedProperties(parentMapping);

            var childPkColumns = derived
                .FindPrimaryKey()!
                .Properties.Select(p => childMapped[p.Name].ColumnName)
                .ToList();
            var parentPkColumns = parent
                .FindPrimaryKey()!
                .Properties.Select(p => parentMapped[p.Name].ColumnName)
                .ToList();

            inheritanceLinks.Add(
                new TptInheritanceLink(
                    childMapping.Table.Schema ?? defaultSchema,
                    childMapping.Table.Name,
                    childPkColumns,
                    parentMapping.Table.Schema ?? defaultSchema,
                    parentMapping.Table.Name,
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
        if (ownTableMapping is not null)
        {
            var owningTarget = BuildPhysicalTableTarget(
                ownTableMapping,
                entityType,
                defaultSchema,
                anchorTableIndex == -1 ? anchorColumn : null,
                tenantTableIndex == -1 ? tenantColumn : null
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

        return (hierarchy, physicalTables, anchorColumn, tenantColumn);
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

            if (TryGetOwnTableMapping(candidate, defaultSchema) is not { } candidateMapping)
            {
                continue;
            }

            if (!ReferenceEquals(FindNearestRetainOwner(candidate), entityType))
            {
                continue;
            }

            var candidateAnchorProp = candidate.FindProperty(anchorMemberName)!;
            var candidateAnchor = GetColumnMetadata(candidateMapping, candidateAnchorProp);
            var candidateTenant =
                tenantProperty is not null
                && candidate.FindProperty(tenantProperty.Name) is { } concreteTenantProp
                    ? GetColumnMetadata(candidateMapping, concreteTenantProp)
                    : null;

            var target = BuildPhysicalTableTarget(
                candidateMapping,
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

    private static ITableMapping? TryGetOwnTableMapping(
        IEntityType entityType,
        string defaultSchema
    )
    {
        var tableName = entityType.GetTableName();
        if (tableName is null)
        {
            return null;
        }

        var schema = entityType.GetSchema() ?? defaultSchema;
        foreach (var tableMapping in entityType.GetTableMappings())
        {
            if (
                string.Equals(tableMapping.Table.Name, tableName, StringComparison.Ordinal)
                && string.Equals(
                    tableMapping.Table.Schema ?? defaultSchema,
                    schema,
                    StringComparison.Ordinal
                )
            )
            {
                return tableMapping;
            }
        }

        return null;
    }

    private static PhysicalTableTarget BuildPhysicalTableTarget(
        ITableMapping tableMapping,
        IEntityType targetEntityType,
        string defaultSchema,
        ColumnMetadata? anchorColumn,
        ColumnMetadata? tenantColumn
    )
    {
        var schema = tableMapping.Table.Schema ?? defaultSchema;
        var tableName = tableMapping.Table.Name;
        var mappedProperties = BuildTableMappedProperties(tableMapping);
        var pkColumns = targetEntityType
            .FindPrimaryKey()!
            .Properties.Select(p => mappedProperties[p.Name])
            .ToList();

        return new PhysicalTableTarget(
            schema,
            tableName,
            pkColumns,
            anchorColumn,
            tenantColumn,
            mappedProperties,
            targetEntityType.ClrType
        );
    }

    private static Dictionary<string, ColumnMetadata> BuildTableMappedProperties(
        ITableMapping tableMapping
    )
    {
        var mapped = new Dictionary<string, ColumnMetadata>(StringComparer.Ordinal);
        foreach (var columnMapping in tableMapping.ColumnMappings)
        {
            mapped[columnMapping.Property.Name] = CreateColumnMetadata(columnMapping);
        }

        return mapped;
    }

    private static Dictionary<string, MappedPropertyMetadata> BuildEntityMappedProperties(
        IEntityType entityType,
        EntityMappingKind mappingKind,
        ITableMapping? ownTableMapping,
        string defaultSchema,
        IReadOnlyList<PhysicalTableTarget> physicalTables
    )
    {
        var mapped = new Dictionary<string, MappedPropertyMetadata>(StringComparer.Ordinal);
        if (mappingKind == EntityMappingKind.Tpt)
        {
            foreach (var property in entityType.GetProperties())
            {
                var declaringEntity = property.DeclaringType as IEntityType ?? entityType;
                var effectiveMapping = TryGetOwnTableMapping(declaringEntity, defaultSchema)
                    ?? ownTableMapping;
                var propSchema = effectiveMapping is not null
                    ? effectiveMapping.Table.Schema ?? defaultSchema
                    : null;
                var propTable = effectiveMapping?.Table.Name;
                var column = GetColumnMetadata(effectiveMapping, property);

                mapped[property.Name] = new MappedPropertyMetadata(
                    property.Name,
                    column,
                    propSchema,
                    propTable
                );
            }

            return mapped;
        }

        PhysicalTableTarget? primaryTarget = null;
        if (ownTableMapping is not null)
        {
            var ownSchema = ownTableMapping.Table.Schema ?? defaultSchema;
            var ownTableName = ownTableMapping.Table.Name;
            primaryTarget = physicalTables.FirstOrDefault(t =>
                string.Equals(t.TableName, ownTableName, StringComparison.Ordinal)
                && string.Equals(t.Schema, ownSchema, StringComparison.Ordinal)
            );
        }

        primaryTarget ??= physicalTables.Count > 0 ? physicalTables[0] : null;

        foreach (var property in entityType.GetProperties())
        {
            if (primaryTarget is not null)
            {
                var column =
                    primaryTarget.MappedProperties is { } targetMap
                    && targetMap.TryGetValue(property.Name, out var targetColumn)
                        ? targetColumn
                        : GetColumnMetadata(ownTableMapping, property);
                mapped[property.Name] = new MappedPropertyMetadata(
                    property.Name,
                    column,
                    primaryTarget.Schema,
                    primaryTarget.TableName
                );
            }
            else
            {
                mapped[property.Name] = new MappedPropertyMetadata(
                    property.Name,
                    CreateUnmappedColumnMetadata(property),
                    TableSchema: null,
                    TableName: null
                );
            }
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
        ITableMapping? ownTableMapping,
        string defaultSchema,
        IReadOnlyList<PhysicalTableTarget> physicalTables,
        Dictionary<string, MappedPropertyMetadata> mappedProperties
    )
    {
        var columns = new List<ErasureSubjectColumnMetadata>();

        if (mappingKind == EntityMappingKind.Tpc)
        {
            var targetsByTable =
                new Dictionary<(string Schema, string TableName), PhysicalTableTarget>();
            foreach (var target in physicalTables)
            {
                targetsByTable.TryAdd((target.Schema, target.TableName), target);
            }

            var candidates = new List<IEntityType> { entityType };
            candidates.AddRange(entityType.GetDerivedTypes());

            foreach (var candidate in candidates)
            {
                if (
                    candidate.ClrType.IsAbstract
                    || !ReferenceEquals(FindNearestRetainOwner(candidate), entityType)
                    || TryGetOwnTableMapping(candidate, defaultSchema) is not { } candidateMapping
                )
                {
                    continue;
                }

                var candidateSchema = candidateMapping.Table.Schema ?? defaultSchema;
                var candidateTable = candidateMapping.Table.Name;
                if (
                    !targetsByTable.TryGetValue((candidateSchema, candidateTable), out var target)
                    || target.MappedProperties is null
                )
                {
                    continue;
                }

                foreach (var property in candidate.GetProperties())
                {
                    var attr = FindPropertyAttribute<ErasureSubjectAttribute>(
                        property,
                        candidate.ClrType
                    );
                    if (
                        attr is null
                        || !target.MappedProperties.TryGetValue(property.Name, out var column)
                    )
                    {
                        continue;
                    }

                    columns.Add(
                        new ErasureSubjectColumnMetadata(
                            attr.Kind,
                            property.Name,
                            column,
                            candidateSchema,
                            candidateTable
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

            foreach (var derived in entityType.GetDerivedTypes())
            {
                if (!ReferenceEquals(FindNearestRetainOwner(derived), entityType))
                {
                    continue;
                }

                var effectiveMapping = TryGetOwnTableMapping(derived, defaultSchema)
                    ?? ownTableMapping;
                var propSchema = effectiveMapping is not null
                    ? effectiveMapping.Table.Schema ?? defaultSchema
                    : null;
                var propTable = effectiveMapping?.Table.Name;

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

                    columns.Add(
                        new ErasureSubjectColumnMetadata(
                            attr.Kind,
                            property.Name,
                            GetColumnMetadata(effectiveMapping, property),
                            propSchema,
                            propTable
                        )
                    );
                }
            }
        }

        return columns
            .OrderBy(c => c.PropertyName, StringComparer.Ordinal)
            .ThenBy(c => c.Kind, StringComparer.Ordinal)
            .ThenBy(c => c.TableSchema, StringComparer.Ordinal)
            .ThenBy(c => c.TableName, StringComparer.Ordinal)
            .ThenBy(c => c.Column.ColumnName, StringComparer.Ordinal)
            .DistinctBy(c => (c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName))
            .ToList();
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

    private static ColumnMetadata GetColumnMetadata(ITableMapping? tableMapping, IProperty property)
    {
        if (tableMapping is not null)
        {
            foreach (var columnMapping in tableMapping.ColumnMappings)
            {
                if (ReferenceEquals(columnMapping.Property, property))
                {
                    return CreateColumnMetadata(columnMapping);
                }
            }
        }

        return CreateUnmappedColumnMetadata(property);
    }

    private static ColumnMetadata CreateColumnMetadata(IColumnMapping mapping)
    {
        var converter = mapping.TypeMapping.Converter
            ?? mapping.Property.FindTypeMapping()?.Converter
            ?? mapping.Property.GetValueConverter();

        return new ColumnMetadata(
            mapping.Column.Name,
            mapping.Property.ClrType,
            mapping.Column.StoreType,
            converter
        );
    }

    private static ColumnMetadata CreateUnmappedColumnMetadata(IProperty property)
    {
        var converter = property.FindTypeMapping()?.Converter ?? property.GetValueConverter();
        return new ColumnMetadata(
            property.GetColumnName(),
            property.ClrType,
            property.GetColumnType(),
            converter
        );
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
