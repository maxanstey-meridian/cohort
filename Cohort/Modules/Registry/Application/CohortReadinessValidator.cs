using System.Reflection;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;

namespace Cohort.Modules.Registry.Application;

internal sealed record MappedTableSnapshot(
    string Schema,
    string TableName,
    IReadOnlySet<string> Columns
);

internal sealed record MappedPropertySnapshot(Type ClrType, Type? ProviderClrType);

internal sealed record EntityModelSnapshot(
    Type ClrType,
    bool IsAbstract,
    string? TableName,
    string? Schema,
    bool HasPrimaryKey,
    bool IsRetainedInHierarchy,
    Type RootClrType,
    bool RootHasDiscriminator,
    IReadOnlyDictionary<string, MappedPropertySnapshot> MappedProperties
);

internal sealed record ReadinessModelSnapshot(
    string? CohortSchemaAnnotation,
    IReadOnlyList<MappedTableSnapshot> MappedTables,
    IReadOnlyList<EntityModelSnapshot> Entities
);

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
        ReadinessModelSnapshot? model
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
        else
        {
            try
            {
                _ = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);
            }
            catch (Exception ex) when (ex is TimeZoneNotFoundException or InvalidTimeZoneException)
            {
                errors.Add(
                    $"Cohort TimeZone '{options.TimeZone}' is not a valid system time zone."
                );
            }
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

    private static void ValidateModel(
        ReadinessModelSnapshot model,
        CohortOptions options,
        List<string> errors
    )
    {
        ValidateCohortTables(model, errors);

        var modelEntityClrTypes = model.Entities.Select(e => e.ClrType).ToHashSet();
        var seenEntityIds = new Dictionary<Guid, string>();
        var retainedTableOwners =
            new Dictionary<(string Schema, string Table), List<EntityModelSnapshot>>();

        foreach (var entity in model.Entities)
        {
            var clrType = entity.ClrType;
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

            ValidatePropertyAttributes(
                clrType,
                entity.IsRetainedInHierarchy,
                modelEntityClrTypes,
                errors
            );

            if (retainAttr is null)
            {
                continue;
            }

            ValidateRetainedEntity(
                entity,
                retainAttr,
                options,
                seenEntityIds,
                retainedTableOwners,
                errors
            );
        }

        ValidateSharedTables(retainedTableOwners, errors);
    }

    private static void ValidateCohortTables(ReadinessModelSnapshot model, List<string> errors)
    {
        var schemaAnnotation = model.CohortSchemaAnnotation;
        if (string.IsNullOrWhiteSpace(schemaAnnotation))
        {
            errors.Add(
                "Cohort internal tables are not configured on the EF Core model. Call modelBuilder.ConfigureCohortTables() in OnModelCreating."
            );
            return;
        }

        var columnsByTable = model
            .MappedTables.GroupBy(t => (t.Schema, t.TableName))
            .ToDictionary(
                g => g.Key,
                g =>
                {
                    var union = new HashSet<string>(StringComparer.Ordinal);
                    foreach (var snapshot in g)
                    {
                        union.UnionWith(snapshot.Columns);
                    }

                    return union;
                }
            );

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
        EntityModelSnapshot entity,
        RetainAttribute retainAttr,
        CohortOptions options,
        Dictionary<Guid, string> seenEntityIds,
        Dictionary<(string Schema, string Table), List<EntityModelSnapshot>> retainedTableOwners,
        List<string> errors
    )
    {
        var clrType = entity.ClrType;

        if (string.IsNullOrWhiteSpace(retainAttr.Category))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has an empty or whitespace [Retain] category."
            );
        }

        ValidateEntityId(clrType, seenEntityIds, errors);

        if (!entity.HasPrimaryKey)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has no primary key; keyless entities cannot be retained."
            );
        }

        if (entity.TableName is null && !entity.IsAbstract)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' is not mapped to a database table; tableless or view-mapped entities cannot be retained."
            );
        }

        ValidateAnchor(entity, retainAttr, errors);
        ValidateTenancy(entity, options, errors);

        if (entity.TableName is not null && entity.Schema is not null)
        {
            var key = (entity.Schema, entity.TableName);
            if (!retainedTableOwners.TryGetValue(key, out var owners))
            {
                owners = [];
                retainedTableOwners[key] = owners;
            }

            owners.Add(entity);
        }
    }

    private static void ValidateEntityId(
        Type clrType,
        Dictionary<Guid, string> seenEntityIds,
        List<string> errors
    )
    {
        var entityIdAttr = clrType.GetCustomAttribute<RetentionEntityIdAttribute>(inherit: false);
        if (entityIdAttr is null)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' is missing a [{nameof(RetentionEntityIdAttribute)}] attribute."
            );
            return;
        }

        if (string.IsNullOrWhiteSpace(entityIdAttr.Id))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has a blank [{nameof(RetentionEntityIdAttribute)}] value."
            );
            return;
        }

        if (!Guid.TryParse(entityIdAttr.Id, out var entityId) || entityId == Guid.Empty)
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has an invalid or empty [{nameof(RetentionEntityIdAttribute)}] value '{entityIdAttr.Id}'."
            );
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
        EntityModelSnapshot entity,
        RetainAttribute retainAttr,
        List<string> errors
    )
    {
        var clrType = entity.ClrType;
        if (string.IsNullOrWhiteSpace(retainAttr.AnchorMember))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' has an empty or whitespace anchor member name."
            );
            return;
        }

        if (!entity.MappedProperties.TryGetValue(retainAttr.AnchorMember, out var anchorProperty))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' specifies anchor member '{retainAttr.AnchorMember}', which was not found on the entity."
            );
            return;
        }

        var anchorClrType = anchorProperty.ClrType;
        var underlyingType = Nullable.GetUnderlyingType(anchorClrType) ?? anchorClrType;
        if (
            underlyingType != typeof(DateTime)
            && underlyingType != typeof(DateTimeOffset)
            && underlyingType != typeof(DateOnly)
        )
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' anchor member '{retainAttr.AnchorMember}' has unsupported type '{anchorClrType.Name}'; expected DateTime, DateTimeOffset, or DateOnly."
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
        EntityModelSnapshot entity,
        CohortOptions options,
        List<string> errors
    )
    {
        var clrType = entity.ClrType;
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
            if (!entity.MappedProperties.TryGetValue(tenantPropName, out var mappedTenantProp))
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
            && entity.MappedProperties.TryGetValue(
                options.TenantPropertyName,
                out var conventionTenantProp
            )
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
        MappedPropertySnapshot property,
        List<string> errors
    )
    {
        var underlyingClrType = Nullable.GetUnderlyingType(property.ClrType) ?? property.ClrType;
        var underlyingProviderType = property.ProviderClrType is not null
            ? Nullable.GetUnderlyingType(property.ProviderClrType) ?? property.ProviderClrType
            : null;

        if (underlyingClrType != typeof(Guid) && underlyingProviderType != typeof(Guid))
        {
            errors.Add(
                $"Retained entity '{clrType.Name}' tenant property '{tenantPropName}' has unsupported type '{property.ClrType.Name}'; expected Guid, Guid?, or a ValueConverter with provider type Guid."
            );
        }
    }

    private static void ValidateSharedTables(
        Dictionary<(string Schema, string Table), List<EntityModelSnapshot>> retainedTableOwners,
        List<string> errors
    )
    {
        foreach (var ((schema, table), owners) in retainedTableOwners)
        {
            if (owners.Count <= 1)
            {
                continue;
            }

            var rootClrType = owners[0].RootClrType;
            var isSameTphHierarchy =
                owners.All(o => o.RootClrType == rootClrType) && owners[0].RootHasDiscriminator;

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
