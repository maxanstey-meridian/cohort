using System.Reflection;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;

namespace Cohort.Modules.Registry.Infrastructure;

/// <summary>
/// Validates Cohort options, provider configuration, EF Core entity mappings, and marker
/// attributes up front, collecting every startup refusal into a single
/// <see cref="CohortReadinessException"/> before any data is touched.
/// </summary>
internal static class CohortReadinessValidator
{
    internal const string NpgsqlProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";

    internal static IReadOnlyList<string>? ValidateNonPostgresProvider(
        bool isNpgsql,
        string? describedProvider,
        CohortOptions options
    )
    {
        ArgumentNullException.ThrowIfNull(options);

        if (isNpgsql)
        {
            return null;
        }

        var errors = new List<string>();
        ValidateOptions(options, errors);
        errors.Add(BuildProviderErrorMessage(describedProvider));
        return errors;
    }

    internal static IReadOnlyList<string> Validate(
        CohortOptions options,
        bool isNpgsql,
        string? describedProvider,
        IModel? model
    )
    {
        ArgumentNullException.ThrowIfNull(options);

        var errors = new List<string>();

        ValidateOptions(options, errors);

        if (!isNpgsql)
        {
            errors.Add(BuildProviderErrorMessage(describedProvider));
            return errors;
        }

        if (model is not null)
        {
            ValidateModel(model, options, errors);
        }

        return errors;
    }

    private static string BuildProviderErrorMessage(string? describedProvider) =>
        $"Cohort requires the PostgreSQL EF Core provider ('{NpgsqlProviderName}'), but found provider '{describedProvider ?? "none"}'.";

    private static void ValidateOptions(CohortOptions options, List<string> errors)
    {
        if (options.TenancyMode == TenancyMode.Unconfigured)
        {
            errors.Add(
                "Cohort tenancy mode is Unconfigured. Configure SingleTenant() or MultiTenant(propertyName) in AddCohort."
            );
        }
        else if (
            options.TenancyMode == TenancyMode.MultiTenant
            && string.IsNullOrWhiteSpace(options.TenantPropertyName)
        )
        {
            errors.Add("Cohort MultiTenant tenant property name must be non-empty.");
        }

        if (options.BatchSize <= 0)
        {
            errors.Add($"Cohort BatchSize must be greater than 0, but was {options.BatchSize}.");
        }

        if (options.LockTimeout < TimeSpan.Zero)
        {
            errors.Add($"Cohort LockTimeout must be non-negative, but was {options.LockTimeout}.");
        }

        if (options.Schedule is not null && string.IsNullOrWhiteSpace(options.Schedule))
        {
            errors.Add("Cohort Schedule cannot be empty or whitespace when configured.");
        }

        if (string.IsNullOrWhiteSpace(options.TimeZone))
        {
            errors.Add("Cohort TimeZone cannot be empty or whitespace.");
        }
        else if (!CohortTimeZone.TryResolve(options.TimeZone, out _))
        {
            errors.Add($"Cohort TimeZone '{options.TimeZone}' is not a valid system time zone.");
        }

        if (
            options.AnonymisedAtPropertyName is not null
            && string.IsNullOrWhiteSpace(options.AnonymisedAtPropertyName)
        )
        {
            errors.Add(
                "Cohort AnonymisedAt property name cannot be empty or whitespace when configured."
            );
        }
    }

    private static void ValidateModel(IModel model, CohortOptions options, List<string> errors)
    {
        var defaultSchema = model.GetDefaultSchema() ?? CohortTableSchema.DefaultSchema;
        ValidateCohortTables(model, defaultSchema, errors);

        var nonOwnedEntities = model
            .GetEntityTypes()
            .Where(et => !EfRetentionRegistry.IsCohortInternalOrOwned(et))
            .ToList();

        var modelEntityClrTypes = nonOwnedEntities.Select(e => e.ClrType).ToHashSet();
        var seenEntityIds = new Dictionary<Guid, string>();
        var retainedTableOwners =
            new Dictionary<(string Schema, string Table), List<IEntityType>>();

        foreach (var entityType in nonOwnedEntities)
        {
            var clrType = entityType.ClrType;
            var retainAttr = clrType.GetCustomAttribute<RetainAttribute>(inherit: false);
            var exemptAttr = clrType.GetCustomAttribute<ExemptFromRetentionAttribute>(
                inherit: false
            );

            if (retainAttr is not null && exemptAttr is not null)
            {
                errors.Add(
                    $"Entity '{clrType.Name}' cannot be decorated with both [Retain] and [ExemptFromRetention]."
                );
            }

            if (
                exemptAttr is not null
                && entityType.BaseType is { } baseType
                && EfRetentionRegistry.IsRetainedInHierarchy(baseType)
            )
            {
                errors.Add(
                    $"Entity '{clrType.Name}' cannot be decorated with [ExemptFromRetention] because an ancestor entity in its hierarchy is decorated with [Retain]."
                );
            }

            ValidatePropertyAttributes(
                clrType,
                EfRetentionRegistry.IsRetainedInHierarchy(entityType),
                modelEntityClrTypes,
                errors
            );

            if (retainAttr is null)
            {
                continue;
            }

            ValidateRetainedEntity(
                entityType,
                defaultSchema,
                retainAttr,
                options,
                seenEntityIds,
                retainedTableOwners,
                errors
            );
        }

        ValidateSharedTables(retainedTableOwners, errors);
    }

    private static void ValidateCohortTables(
        IModel model,
        string defaultSchema,
        List<string> errors
    )
    {
        var schemaAnnotation =
            model.FindAnnotation(CohortTableSchema.SchemaAnnotationKey)?.Value as string;
        if (string.IsNullOrWhiteSpace(schemaAnnotation))
        {
            errors.Add(
                "Cohort internal tables are not configured on the EF Core model. Call modelBuilder.ConfigureCohortTables() in OnModelCreating."
            );
            return;
        }

        var columnsByTable = new Dictionary<(string Schema, string TableName), HashSet<string>>();
        foreach (var entityType in model.GetEntityTypes())
        {
            var tableName = entityType.GetTableName();
            if (tableName is null)
            {
                continue;
            }

            var resolvedSchema = entityType.GetSchema() ?? defaultSchema;
            var key = (resolvedSchema, tableName);
            if (!columnsByTable.TryGetValue(key, out var union))
            {
                union = new HashSet<string>(StringComparer.Ordinal);
                columnsByTable[key] = union;
            }

            var storeObject = StoreObjectIdentifier.Create(entityType, StoreObjectType.Table);
            foreach (var property in entityType.GetProperties())
            {
                var columnName = storeObject is { } so
                    ? property.GetColumnName(so) ?? property.GetColumnName()
                    : property.GetColumnName();
                union.Add(columnName);
            }
        }

        foreach (var tableDef in CohortTableSchema.Tables)
        {
            if (
                !columnsByTable.TryGetValue(
                    (schemaAnnotation, tableDef.Name),
                    out var mappedColumns
                )
            )
            {
                errors.Add(
                    $"Cohort internal table '{schemaAnnotation}.{tableDef.Name}' is missing from the EF Core model. Call modelBuilder.ConfigureCohortTables()."
                );
                continue;
            }

            foreach (var expectedColumn in tableDef.Columns)
            {
                if (!mappedColumns.Contains(expectedColumn))
                {
                    errors.Add(
                        $"Cohort internal table '{schemaAnnotation}.{tableDef.Name}' is missing expected column '{expectedColumn}' in the EF Core model."
                    );
                }
            }
        }
    }

    private static void ValidatePropertyAttributes(
        Type clrType,
        bool isRetainedInHierarchy,
        HashSet<Type> modelEntityClrTypes,
        List<string> errors
    )
    {
        for (
            var current = clrType;
            current is not null && current != typeof(object);
            current = current.BaseType
        )
        {
            // Ancestor types that are themselves EF entities are validated in their own
            // ValidateModel iteration; keep walking only through plain non-EF base classes.
            if (current != clrType && modelEntityClrTypes.Contains(current))
            {
                break;
            }

            var properties = current.GetProperties(
                BindingFlags.Public
                    | BindingFlags.NonPublic
                    | BindingFlags.Instance
                    | BindingFlags.DeclaredOnly
            );

            foreach (var property in properties)
            {
                var erasureSubject = property.GetCustomAttribute<ErasureSubjectAttribute>(
                    inherit: false
                );
                if (erasureSubject is not null)
                {
                    if (!isRetainedInHierarchy)
                    {
                        errors.Add(
                            $"Entity '{clrType.Name}' declares [ErasureSubject] on property '{property.Name}' but is not marked with [Retain]."
                        );
                    }

                    if (string.IsNullOrWhiteSpace(erasureSubject.Kind))
                    {
                        errors.Add(
                            $"Entity '{clrType.Name}' declares [ErasureSubject] on property '{property.Name}' with an empty or whitespace subject kind."
                        );
                    }
                }

                var anonymise = property.GetCustomAttribute<AnonymiseAttribute>(inherit: false);
                if (
                    anonymise is not null
                    && anonymise.Method == AnonymiseMethod.FixedLiteral
                    && anonymise.Literal is null
                )
                {
                    errors.Add(
                        $"Entity '{clrType.Name}' property '{property.Name}' uses [Anonymise(AnonymiseMethod.FixedLiteral)] without a non-null literal value."
                    );
                }

                var anonymiseWith = property.GetCustomAttribute<AnonymiseWithAttribute>(
                    inherit: false
                );
                if (anonymiseWith is not null)
                {
                    var factoryType = anonymiseWith.FactoryType;
                    if (
                        factoryType is null
                        || factoryType.IsInterface
                        || factoryType.IsAbstract
                        || !typeof(IAnonymiseValueFactory).IsAssignableFrom(factoryType)
                    )
                    {
                        errors.Add(
                            $"Entity '{clrType.Name}' property '{property.Name}' uses [AnonymiseWith] with factory type '{factoryType?.Name ?? "<null>"}', which does not implement {nameof(IAnonymiseValueFactory)}."
                        );
                    }
                }
            }
        }
    }

    private static void ValidateRetainedEntity(
        IEntityType entityType,
        string defaultSchema,
        RetainAttribute retainAttr,
        CohortOptions options,
        Dictionary<Guid, string> seenEntityIds,
        Dictionary<(string Schema, string Table), List<IEntityType>> retainedTableOwners,
        List<string> errors
    )
    {
        var clrType = entityType.ClrType;

        if (string.IsNullOrWhiteSpace(retainAttr.Category))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has an empty or whitespace [Retain] category."
            );
        }

        ValidateEntityId(clrType, seenEntityIds, errors);

        var pk = entityType.FindPrimaryKey();
        if (pk is null || pk.Properties.Count == 0)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has no primary key; keyless entities cannot be retained."
            );
        }

        var tableName = entityType.GetTableName();
        if (tableName is null && !clrType.IsAbstract)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' is not mapped to a database table; tableless or view-mapped entities cannot be retained."
            );
        }

        ValidateAnchor(entityType, retainAttr, errors);
        ValidateTenancy(entityType, options, errors);

        if (tableName is not null)
        {
            var resolvedSchema = entityType.GetSchema() ?? defaultSchema;
            var key = (resolvedSchema, tableName);
            if (!retainedTableOwners.TryGetValue(key, out var owners))
            {
                owners = [];
                retainedTableOwners[key] = owners;
            }

            owners.Add(entityType);
        }
    }

    private static void ValidateEntityId(
        Type clrType,
        Dictionary<Guid, string> seenEntityIds,
        List<string> errors
    )
    {
        if (!RetentionEntityIds.TryGetEntityId(clrType, out var entityId, out var errorMessage))
        {
            errors.Add(errorMessage);
            return;
        }

        if (seenEntityIds.TryGetValue(entityId, out var existingEntityName))
        {
            errors.Add(
                $"Duplicate [{nameof(RetentionEntityIdAttribute)}] '{entityId:D}' is used by both '{existingEntityName}' and '{clrType.Name}'."
            );
        }
        else
        {
            seenEntityIds[entityId] = clrType.Name;
        }
    }

    private static void ValidateAnchor(
        IEntityType entityType,
        RetainAttribute retainAttr,
        List<string> errors
    )
    {
        var clrType = entityType.ClrType;
        if (string.IsNullOrWhiteSpace(retainAttr.AnchorMember))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has an empty or whitespace anchor member name."
            );
            return;
        }

        var anchorProperty = entityType.FindProperty(retainAttr.AnchorMember);
        if (anchorProperty is null)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' specifies anchor member '{retainAttr.AnchorMember}', which was not found on the entity."
            );
            return;
        }

        var converter = anchorProperty.FindTypeMapping()?.Converter
            ?? anchorProperty.GetValueConverter();
        var effectiveType = converter?.ProviderClrType ?? anchorProperty.ClrType;
        var underlyingType = Nullable.GetUnderlyingType(effectiveType) ?? effectiveType;
        if (
            underlyingType != typeof(DateTime)
            && underlyingType != typeof(DateTimeOffset)
            && underlyingType != typeof(DateOnly)
        )
        {
            errors.Add(
                converter is not null
                    ? $"Retained entity '{clrType.Name}' anchor member '{retainAttr.AnchorMember}' has unsupported type '{anchorProperty.ClrType.Name}' (provider type '{effectiveType.Name}'); expected DateTime, DateTimeOffset, or DateOnly."
                    : $"Retained entity '{clrType.Name}' anchor member '{retainAttr.AnchorMember}' has unsupported type '{anchorProperty.ClrType.Name}'; expected DateTime, DateTimeOffset, or DateOnly."
            );
        }
    }

    internal static List<PropertyInfo> FindAnnotatedTenantProperties(Type clrType)
    {
        var results = new List<PropertyInfo>();
        var seenNames = new HashSet<string>(StringComparer.Ordinal);

        for (
            var current = clrType;
            current is not null && current != typeof(object);
            current = current.BaseType
        )
        {
            var properties = current.GetProperties(
                BindingFlags.Public
                    | BindingFlags.NonPublic
                    | BindingFlags.Instance
                    | BindingFlags.DeclaredOnly
            );

            foreach (var property in properties)
            {
                if (
                    property.GetCustomAttribute<RetentionTenantAttribute>(inherit: false)
                        is not null
                    && seenNames.Add(property.Name)
                )
                {
                    results.Add(property);
                }
            }
        }

        return results;
    }

    private static void ValidateTenancy(
        IEntityType entityType,
        CohortOptions options,
        List<string> errors
    )
    {
        var clrType = entityType.ClrType;
        var isTenantless =
            clrType.GetCustomAttribute<RetentionTenantlessAttribute>(inherit: false) is not null;
        var annotatedTenantProperties = FindAnnotatedTenantProperties(clrType);

        if (isTenantless && annotatedTenantProperties.Count > 0)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' cannot be decorated with both [{nameof(RetentionTenantAttribute)}] and [{nameof(RetentionTenantlessAttribute)}]."
            );
            return;
        }

        if (options.TenancyMode != TenancyMode.MultiTenant || isTenantless)
        {
            return;
        }

        if (annotatedTenantProperties.Count > 1)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' declares more than one [{nameof(RetentionTenantAttribute)}] property."
            );
            return;
        }

        if (annotatedTenantProperties.Count == 1)
        {
            var tenantPropName = annotatedTenantProperties[0].Name;
            var mappedTenantProp = entityType.FindProperty(tenantPropName);
            if (mappedTenantProp is null)
            {
                errors.Add(
                    $"Retained entity '{clrType.Name}' marks '{tenantPropName}' with [{nameof(RetentionTenantAttribute)}], but it is not mapped in EF Core."
                );
                return;
            }

            ValidateTenantPropertyType(clrType, tenantPropName, mappedTenantProp, errors);
            return;
        }

        if (
            !string.IsNullOrWhiteSpace(options.TenantPropertyName)
            && entityType.FindProperty(options.TenantPropertyName) is { } conventionTenantProp
        )
        {
            ValidateTenantPropertyType(
                clrType,
                options.TenantPropertyName,
                conventionTenantProp,
                errors
            );
            return;
        }

        errors.Add(
            $"Retained entity '{clrType.Name}' in MultiTenant mode has no [{nameof(RetentionTenantAttribute)}] property, no '{options.TenantPropertyName}' property, and is not marked [{nameof(RetentionTenantlessAttribute)}]."
        );
    }

    private static void ValidateTenantPropertyType(
        Type clrType,
        string tenantPropName,
        IProperty property,
        List<string> errors
    )
    {
        var underlyingClrType = Nullable.GetUnderlyingType(property.ClrType) ?? property.ClrType;
        var converter = property.FindTypeMapping()?.Converter ?? property.GetValueConverter();
        var providerClrType = converter?.ProviderClrType;
        var underlyingProviderType = providerClrType is not null
            ? Nullable.GetUnderlyingType(providerClrType) ?? providerClrType
            : null;

        if (underlyingClrType != typeof(Guid) && underlyingProviderType != typeof(Guid))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' tenant property '{tenantPropName}' has unsupported type '{property.ClrType.Name}'; expected Guid, Guid?, or a ValueConverter with provider type Guid."
            );
        }
    }

    private static void ValidateSharedTables(
        Dictionary<(string Schema, string Table), List<IEntityType>> retainedTableOwners,
        List<string> errors
    )
    {
        foreach (var ((schema, table), owners) in retainedTableOwners)
        {
            if (owners.Count <= 1)
            {
                continue;
            }

            var rootType = owners[0].GetRootType();
            var isSameTphHierarchy =
                owners.All(o => o.GetRootType().ClrType == rootType.ClrType)
                && rootType.FindDiscriminatorProperty() is not null;

            if (!isSameTphHierarchy)
            {
                var entityNames = string.Join(", ", owners.Select(o => o.ClrType.Name));
                errors.Add(
                    $"Table '{schema}.{table}' is ambiguously shared by multiple retained entities ({entityNames}) without a TPH discriminator."
                );
            }
        }
    }
}
