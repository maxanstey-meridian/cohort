using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Registry.Infrastructure;

/// <summary>
/// Projects Cohort's compiled EF Core retention model into a deterministic
/// <see cref="RetentionInventorySnapshot" /> with zero database I/O, caching validated snapshots
/// per <c>(IModel, CohortOptions)</c> in <see cref="CohortInventoryCache" />.
/// </summary>
internal sealed class EfRetentionInventory(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    CohortInventoryCache? cache = null
) : IRetentionInventory
{
    private readonly CohortInventoryCache _cache = cache ?? new CohortInventoryCache();

    public RetentionInventorySnapshot GetSnapshot()
    {
        // Step 1 (pre-DbContext, zero DB I/O): if IDbContextOptions is available, reject
        // non-PostgreSQL providers before constructing DbContext.
        var contextOptions = dbContextAccessor.GetDbContextOptions();
        if (contextOptions is not null)
        {
            var (isNpgsqlOptions, describedOptionsProvider) = EfRetentionRegistry.InspectProvider(
                contextOptions
            );
            var providerErrors = CohortReadinessValidator.ValidateNonPostgresProvider(
                isNpgsqlOptions,
                describedOptionsProvider,
                options
            );
            if (providerErrors is not null)
            {
                throw new CohortReadinessException(providerErrors);
            }
        }

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        var (isNpgsql, describedProvider) = EfRetentionRegistry.InspectProvider(dbContext);

        InventoryCacheKey? cacheKey = null;
        if (isNpgsql)
        {
            cacheKey = new InventoryCacheKey(dbContext.Model, options);
            if (_cache.TryGet(cacheKey.Value, out var cachedSnapshot))
            {
                return cachedSnapshot;
            }
        }

        var preSqlErrors = CohortReadinessValidator.Validate(
            options,
            isNpgsql,
            describedProvider,
            isNpgsql ? dbContext.Model : null
        );
        if (preSqlErrors.Count > 0)
        {
            throw new CohortReadinessException(preSqlErrors);
        }

        var registry = EfRetentionRegistry.Build(dbContext.Model, options);
        var snapshot = ProjectSnapshot(registry);

        if (cacheKey is { } resolvedKey)
        {
            _cache.Set(resolvedKey, snapshot);
        }

        return snapshot;
    }

    private static RetentionInventorySnapshot ProjectSnapshot(IRetentionRegistry registry)
    {
        var entities = registry
            .Entities.Select(entity => new RetainedEntityDescriptor(
                EntityId: entity.EntityId,
                ClrType: entity.EntityType,
                Category: entity.Category,
                AnchorMember: entity.AnchorMember,
                AnchorColumn: entity.AnchorColumn.ColumnName,
                Tables: entity
                    .PhysicalTables.Select(t => new RetainedTableDescriptor(t.Schema, t.TableName))
                    .OrderBy(t => t.Schema, StringComparer.Ordinal)
                    .ThenBy(t => t.TableName, StringComparer.Ordinal)
                    .ToArray(),
                Tenancy: entity.TenantColumn is not null
                    ? RetentionTenancyScope.TenantScoped
                    : RetentionTenancyScope.Tenantless,
                AnonymisedColumns: entity
                    .AnonymiseMembers.Select(m => m.Column.ColumnName)
                    .Distinct(StringComparer.Ordinal)
                    .Order(StringComparer.Ordinal)
                    .ToArray(),
                ErasureSubjectKinds: entity
                    .ErasureSubjectColumns.Select(s => s.Kind)
                    .Distinct(StringComparer.Ordinal)
                    .Order(StringComparer.Ordinal)
                    .ToArray()
            ))
            .OrderBy(e => e.ClrType.FullName ?? e.ClrType.Name, StringComparer.Ordinal)
            .ThenBy(e => e.EntityId)
            .ToArray();

        var categories = entities
            .GroupBy(e => e.Category, StringComparer.Ordinal)
            .OrderBy(g => g.Key, StringComparer.Ordinal)
            .Select(g =>
            {
                var categoryEntities = g.ToArray();
                var requiresTenant = categoryEntities.Any(e =>
                    e.Tenancy == RetentionTenancyScope.TenantScoped
                );
                return new RetentionCategoryInventory(g.Key, categoryEntities, requiresTenant);
            })
            .ToArray();

        var exemptEntities = registry
            .ExemptEntities.Select(exempt => new ExemptEntityDescriptor(
                ClrType: exempt.EntityType,
                Reason: exempt.Reason,
                Tables: exempt
                    .Tables.Select(t => new RetainedTableDescriptor(t.Schema, t.TableName))
                    .OrderBy(t => t.Schema, StringComparer.Ordinal)
                    .ThenBy(t => t.TableName, StringComparer.Ordinal)
                    .ToArray()
            ))
            .OrderBy(e => e.ClrType.FullName ?? e.ClrType.Name, StringComparer.Ordinal)
            .ToArray();

        return new RetentionInventorySnapshot(categories, entities, exemptEntities);
    }
}
