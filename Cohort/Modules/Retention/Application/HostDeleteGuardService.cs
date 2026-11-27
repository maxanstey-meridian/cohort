using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

internal sealed class HostDeleteGuardService(
    ICohortReadiness readiness,
    IForeignKeyGraphReader foreignKeyGraphReader,
    IHostDeleteGuardStore store,
    IRetentionExecutionScope executionScope,
    CohortOptions options,
    TimeProvider timeProvider,
    IRetentionRuleProvider? ruleProvider = null
) : IHostDeleteGuard
{
    public async Task<HostDeleteOutcome> ExecuteAsync(
        IReadOnlyCollection<RetainedRow> rows,
        Func<CancellationToken, Task> deleteAction,
        TenantContext? tenant = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(deleteAction);

        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);

        ValidateTenantArgument(tenant);

        if (ruleProvider is null)
        {
            throw new InvalidOperationException(
                "No IRetentionRuleProvider is registered in the service container."
            );
        }

        if (rows.Count == 0)
        {
            await deleteAction(cancellationToken).ConfigureAwait(false);
            return HostDeleteOutcome.Executed;
        }

        var (validatedRows, distinctTargetEntities, executionContext, effectiveTenantContext) =
            ValidateRowsAndResolveContext(rows, tenant, registry);

        var (fallbackSubtypesByEntityId, allPlanEntities) = DiscoverFallbackSubtypes(
            distinctTargetEntities,
            registry
        );

        var outcome = HostDeleteOutcome.Protected;

        await executionScope
            .RunAsync(
                executionContext,
                async () =>
                {
                    var asOf = timeProvider.GetUtcNow();
                    var asOfUtc = asOf.ToUniversalTime();
                    var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);

                    var fkGraph = await foreignKeyGraphReader
                        .ReadAsync(registry, cancellationToken)
                        .ConfigureAwait(false);

                    var cascadePlans = HostDeleteCascadePlanner.Plan(
                        allPlanEntities,
                        registry,
                        fkGraph.Edges
                    );

                    var involvedEntities = CollectInvolvedEntities(allPlanEntities, cascadePlans);
                    var ownedTableTenancy = BuildOwnedTableTenancyMap(registry.Entities);
                    var cutoffsByEntityId = new Dictionary<Guid, HostDeleteLegalMinCutoff?>(
                        involvedEntities.Count
                    );
                    var perTenantResolversByEntityId =
                        new Dictionary<
                            Guid,
                            Func<Guid, CancellationToken, Task<HostDeleteLegalMinCutoff?>>
                        >();
                    var perTenantCutoffCache =
                        new Dictionary<(Guid EntityId, Guid TenantId), HostDeleteLegalMinCutoff?>();

                    async Task<HostDeleteLegalMinCutoff?> ResolveTenantCutoffAsync(
                        RetainedEntityMetadata targetEntity,
                        Guid rowTenantId,
                        CancellationToken ct
                    )
                    {
                        var cacheKey = (targetEntity.EntityId, rowTenantId);
                        if (perTenantCutoffCache.TryGetValue(cacheKey, out var cached))
                        {
                            return cached;
                        }

                        var tenantContext =
                            effectiveTenantContext is not null
                            && rowTenantId == effectiveTenantContext.Id
                                ? effectiveTenantContext
                                : new TenantContext(rowTenantId);
                        var resolutionContext = new RetentionResolutionContext(
                            targetEntity.Category,
                            tenantContext,
                            asOf
                        );
                        var rule = await ruleProvider
                            .ResolveAsync(resolutionContext, ct)
                            .ConfigureAwait(false);

                        var computed = ComputeLegalMinCutoff(rule, asOf, timeZone);
                        perTenantCutoffCache[cacheKey] = computed;
                        return computed;
                    }

                    Func<
                        Guid,
                        CancellationToken,
                        Task<HostDeleteLegalMinCutoff?>
                    > GetPerTenantResolver(RetainedEntityMetadata targetEntity)
                    {
                        if (
                            !perTenantResolversByEntityId.TryGetValue(
                                targetEntity.EntityId,
                                out var resolver
                            )
                        )
                        {
                            var capturedEntity = targetEntity;
                            resolver = (rowTenantId, ct) =>
                                ResolveTenantCutoffAsync(capturedEntity, rowTenantId, ct);
                            perTenantResolversByEntityId[targetEntity.EntityId] = resolver;
                        }

                        return resolver;
                    }

                    var eagerEntityIds = CollectEagerResolutionEntityIds(
                        distinctTargetEntities,
                        fallbackSubtypesByEntityId,
                        cascadePlans,
                        ownedTableTenancy,
                        effectiveTenantContext
                    );

                    foreach (var entity in involvedEntities)
                    {
                        if (!eagerEntityIds.Contains(entity.EntityId))
                        {
                            continue;
                        }

                        var resolutionContext = new RetentionResolutionContext(
                            entity.Category,
                            entity.IsTenantless ? null : effectiveTenantContext,
                            asOf
                        );
                        var rule = await ruleProvider
                            .ResolveAsync(resolutionContext, cancellationToken)
                            .ConfigureAwait(false);

                        cutoffsByEntityId[entity.EntityId] = ComputeLegalMinCutoff(
                            rule,
                            asOf,
                            timeZone
                        );
                    }

                    var targets = new List<HostDeleteTargetRow>(validatedRows.Count);
                    foreach (var (entity, row) in validatedRows)
                    {
                        var cascadeTargets = BuildCascadeTargets(
                            entity,
                            forcePerTenantFromStart: entity.IsTenantless,
                            cascadePlans,
                            ownedTableTenancy,
                            effectiveTenantContext,
                            cutoffsByEntityId,
                            GetPerTenantResolver
                        );

                        IReadOnlyList<HostDeleteTargetRow>? fallbackTargets = null;
                        if (
                            fallbackSubtypesByEntityId.TryGetValue(
                                entity.EntityId,
                                out var derivedSubtypes
                            )
                            && derivedSubtypes.Count > 0
                        )
                        {
                            var subTargets = new List<HostDeleteTargetRow>(derivedSubtypes.Count);
                            foreach (var sub in derivedSubtypes)
                            {
                                var subTenantId =
                                    entity.IsTenantless || sub.IsTenantless ? null : row.TenantId;
                                var subNeedsPerTenant =
                                    options.TenancyMode == TenancyMode.MultiTenant
                                    && !sub.IsTenantless
                                    && (effectiveTenantContext is null || entity.IsTenantless);
                                var subRow = RetainedRow.ForKey(
                                    sub.EntityId,
                                    subTenantId,
                                    [.. row.KeyValues]
                                );
                                subTargets.Add(
                                    new HostDeleteTargetRow(
                                        sub,
                                        subRow,
                                        subNeedsPerTenant
                                            ? null
                                            : cutoffsByEntityId.GetValueOrDefault(sub.EntityId),
                                        BuildCascadeTargets(
                                            sub,
                                            forcePerTenantFromStart: entity.IsTenantless
                                                || sub.IsTenantless,
                                            cascadePlans,
                                            ownedTableTenancy,
                                            effectiveTenantContext,
                                            cutoffsByEntityId,
                                            GetPerTenantResolver
                                        ),
                                        FallbackSubtypeTargets: null,
                                        ResolveTenantLegalMinCutoff: subNeedsPerTenant
                                            ? GetPerTenantResolver(sub)
                                            : null
                                    )
                                );
                            }

                            fallbackTargets = subTargets;
                        }

                        targets.Add(
                            new HostDeleteTargetRow(
                                entity,
                                row,
                                cutoffsByEntityId.GetValueOrDefault(entity.EntityId),
                                cascadeTargets,
                                fallbackTargets,
                                ResolveTenantLegalMinCutoff: null
                            )
                        );
                    }

                    outcome = await store
                        .ExecuteAsync(
                            registry.CohortSchema,
                            asOfUtc,
                            targets,
                            deleteAction,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        return outcome;
    }

    private bool CascadeNeedsPerTenantLegalMin(
        PlannedHostDeleteCascadePath path,
        bool forcePerTenantFromStart,
        Dictionary<(string Schema, string Table), bool> ownedTableTenancy,
        TenantContext? effectiveTenantContext
    ) =>
        options.TenancyMode == TenancyMode.MultiTenant
        && !path.DescendantEntity.IsTenantless
        && (
            effectiveTenantContext is null
            || forcePerTenantFromStart
            || PathTouchesTenantlessTable(path, ownedTableTenancy)
        );

    private static bool PathTouchesTenantlessTable(
        PlannedHostDeleteCascadePath path,
        Dictionary<(string Schema, string Table), bool> ownedTableTenancy
    )
    {
        for (var i = 0; i < path.Hops.Count - 1; i++)
        {
            var childRoot =
                i < path.HopRoots.Count
                    ? (path.HopRoots[i].ChildRootSchema, path.HopRoots[i].ChildRootTable)
                    : (path.Hops[i].ChildSchema, path.Hops[i].ChildTable);
            if (!IsTableAlwaysTenanted(childRoot, ownedTableTenancy))
            {
                return true;
            }
        }

        for (var i = 0; i < path.CycleEdges.Count; i++)
        {
            var (parentRoot, childRoot) =
                i < path.CycleEdgeRoots.Count
                    ? (
                        (
                            path.CycleEdgeRoots[i].ParentRootSchema,
                            path.CycleEdgeRoots[i].ParentRootTable
                        ),
                        (
                            path.CycleEdgeRoots[i].ChildRootSchema,
                            path.CycleEdgeRoots[i].ChildRootTable
                        )
                    )
                    : (
                        (path.CycleEdges[i].ParentSchema, path.CycleEdges[i].ParentTable),
                        (path.CycleEdges[i].ChildSchema, path.CycleEdges[i].ChildTable)
                    );
            if (
                !IsTableAlwaysTenanted(parentRoot, ownedTableTenancy)
                || !IsTableAlwaysTenanted(childRoot, ownedTableTenancy)
            )
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsTableAlwaysTenanted(
        (string Schema, string Table) rootTable,
        Dictionary<(string Schema, string Table), bool> ownedTableTenancy
    ) => ownedTableTenancy.TryGetValue(rootTable, out var alwaysTenanted) && alwaysTenanted;

    private static Dictionary<(string Schema, string Table), bool> BuildOwnedTableTenancyMap(
        IReadOnlyList<RetainedEntityMetadata> entities
    )
    {
        var map = new Dictionary<(string Schema, string Table), bool>(SchemaTableComparer.Instance);
        foreach (var entity in entities)
        {
            var isTenanted = !entity.IsTenantless;
            if (entity.TptHierarchy is not null)
            {
                if (entity.Schema is not null && entity.TableName is not null)
                {
                    RecordTableTenancy(map, (entity.Schema, entity.TableName), isTenanted);
                }

                foreach (var ownedDescendant in entity.TptHierarchy.OwnedDescendantTables)
                {
                    RecordTableTenancy(
                        map,
                        (ownedDescendant.Schema, ownedDescendant.TableName),
                        isTenanted
                    );
                }

                continue;
            }

            foreach (var physicalTable in entity.PhysicalTables)
            {
                RecordTableTenancy(
                    map,
                    (physicalTable.Schema, physicalTable.TableName),
                    isTenanted
                );
            }
        }

        return map;
    }

    private static void RecordTableTenancy(
        Dictionary<(string Schema, string Table), bool> map,
        (string Schema, string Table) key,
        bool isTenanted
    )
    {
        if (map.TryGetValue(key, out var existing))
        {
            map[key] = existing && isTenanted;
        }
        else
        {
            map[key] = isTenanted;
        }
    }

    private HashSet<Guid> CollectEagerResolutionEntityIds(
        List<RetainedEntityMetadata> distinctTargetEntities,
        Dictionary<Guid, IReadOnlyList<RetainedEntityMetadata>> fallbackSubtypesByEntityId,
        IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadePath>> cascadePlans,
        Dictionary<(string Schema, string Table), bool> ownedTableTenancy,
        TenantContext? effectiveTenantContext
    )
    {
        var eagerIds = new HashSet<Guid>();

        void RecordCascadeEager(Guid startEntityId, bool forcePerTenantFromStart)
        {
            if (!cascadePlans.TryGetValue(startEntityId, out var paths))
            {
                return;
            }

            foreach (var path in paths)
            {
                if (
                    !CascadeNeedsPerTenantLegalMin(
                        path,
                        forcePerTenantFromStart,
                        ownedTableTenancy,
                        effectiveTenantContext
                    )
                )
                {
                    eagerIds.Add(path.DescendantEntity.EntityId);
                }
            }
        }

        foreach (var entity in distinctTargetEntities)
        {
            eagerIds.Add(entity.EntityId);
            RecordCascadeEager(entity.EntityId, forcePerTenantFromStart: entity.IsTenantless);

            if (
                fallbackSubtypesByEntityId.TryGetValue(entity.EntityId, out var derivedSubtypes)
                && derivedSubtypes.Count > 0
            )
            {
                foreach (var sub in derivedSubtypes)
                {
                    var subNeedsPerTenant =
                        options.TenancyMode == TenancyMode.MultiTenant
                        && !sub.IsTenantless
                        && (effectiveTenantContext is null || entity.IsTenantless);
                    if (!subNeedsPerTenant)
                    {
                        eagerIds.Add(sub.EntityId);
                    }

                    RecordCascadeEager(
                        sub.EntityId,
                        forcePerTenantFromStart: entity.IsTenantless || sub.IsTenantless
                    );
                }
            }
        }

        return eagerIds;
    }

    private static HostDeleteLegalMinCutoff? ComputeLegalMinCutoff(
        RetentionRule? rule,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone
    ) =>
        rule?.LegalMin is { } legalMin && legalMin != RetentionPeriod.Zero
            ? new HostDeleteLegalMinCutoff(
                CalendarCutoff.Compute(asOf, legalMin, timeZone),
                CalendarCutoff.ComputeDate(asOf, legalMin, timeZone)
            )
            : null;

    private List<HostDeleteCascadeTarget> BuildCascadeTargets(
        RetainedEntityMetadata startEntity,
        bool forcePerTenantFromStart,
        IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadePath>> cascadePlans,
        Dictionary<(string Schema, string Table), bool> ownedTableTenancy,
        TenantContext? effectiveTenantContext,
        Dictionary<Guid, HostDeleteLegalMinCutoff?> cutoffsByEntityId,
        Func<
            RetainedEntityMetadata,
            Func<Guid, CancellationToken, Task<HostDeleteLegalMinCutoff?>>
        > getPerTenantResolver
    )
    {
        var plannedPaths = cascadePlans.TryGetValue(startEntity.EntityId, out var paths)
            ? paths
            : [];
        var cascadeTargets = new List<HostDeleteCascadeTarget>(plannedPaths.Count);
        foreach (var path in plannedPaths)
        {
            var needsPerTenant = CascadeNeedsPerTenantLegalMin(
                path,
                forcePerTenantFromStart,
                ownedTableTenancy,
                effectiveTenantContext
            );
            cascadeTargets.Add(
                new HostDeleteCascadeTarget(
                    path.TargetSchema,
                    path.TargetTable,
                    path.Hops,
                    path.DescendantEntity,
                    needsPerTenant
                        ? null
                        : cutoffsByEntityId.GetValueOrDefault(path.DescendantEntity.EntityId),
                    needsPerTenant ? getPerTenantResolver(path.DescendantEntity) : null,
                    path.CycleEdges,
                    path.HopRoots,
                    path.CycleEdgeRoots
                )
            );
        }

        return cascadeTargets;
    }

    private static (
        Dictionary<Guid, IReadOnlyList<RetainedEntityMetadata>> FallbackSubtypesByEntityId,
        List<RetainedEntityMetadata> AllPlanEntities
    ) DiscoverFallbackSubtypes(
        List<RetainedEntityMetadata> distinctTargetEntities,
        IRetentionRegistry registry
    )
    {
        var fallbackByEntityId = new Dictionary<Guid, IReadOnlyList<RetainedEntityMetadata>>();
        var allPlanEntities = new List<RetainedEntityMetadata>(distinctTargetEntities);
        var seenPlanIds = new HashSet<Guid>(distinctTargetEntities.Select(e => e.EntityId));

        foreach (var entity in distinctTargetEntities)
        {
            if (!IsDualMarkedBase(entity))
            {
                continue;
            }

            var derived = new List<RetainedEntityMetadata>();
            foreach (var other in registry.Entities)
            {
                if (
                    other.EntityId != entity.EntityId
                    && other.MappingKind == entity.MappingKind
                    && entity.EntityType.IsAssignableFrom(other.EntityType)
                )
                {
                    derived.Add(other);
                }
            }

            if (derived.Count == 0)
            {
                continue;
            }

            derived.Sort(
                static (left, right) =>
                    StringComparer.Ordinal.Compare(
                        left.EntityId.ToString("D"),
                        right.EntityId.ToString("D")
                    )
            );
            fallbackByEntityId[entity.EntityId] = derived;

            foreach (var sub in derived)
            {
                if (seenPlanIds.Add(sub.EntityId))
                {
                    allPlanEntities.Add(sub);
                }
            }
        }

        return (fallbackByEntityId, allPlanEntities);
    }

    private static bool IsDualMarkedBase(RetainedEntityMetadata entity) =>
        (
            entity.MappingKind == EntityMappingKind.Tph
            && entity.TphFilter is { MatchesAllRows: false }
        )
        || (
            entity.MappingKind == EntityMappingKind.Tpt
            && entity.TptHierarchy is { ExcludedSubtypeTables.Count: > 0 }
        );

    private void ValidateTenantArgument(TenantContext? tenant)
    {
        if (options.TenancyMode == TenancyMode.SingleTenant)
        {
            if (tenant is not null)
            {
                throw new ArgumentException(
                    "TenantContext must be null when Cohort is configured for SingleTenant mode.",
                    nameof(tenant)
                );
            }

            return;
        }

        if (tenant is not null && tenant.Id == Guid.Empty)
        {
            throw new ArgumentException("Tenant.Id cannot be empty.", nameof(tenant));
        }
    }

    private (
        List<(RetainedEntityMetadata Entity, RetainedRow Row)> ValidatedRows,
        List<RetainedEntityMetadata> DistinctTargetEntities,
        RetentionExecutionContext ExecutionContext,
        TenantContext? EffectiveTenantContext
    ) ValidateRowsAndResolveContext(
        IReadOnlyCollection<RetainedRow> rows,
        TenantContext? tenant,
        IRetentionRegistry registry
    )
    {
        var validatedRows = new List<(RetainedEntityMetadata Entity, RetainedRow Row)>(rows.Count);
        var distinctTargetEntities = new List<RetainedEntityMetadata>();
        var seenEntityIds = new HashSet<Guid>();
        Guid? firstTenantedRowTenantId = null;

        foreach (var row in rows)
        {
            if (row is null)
            {
                throw new ArgumentException(
                    "Rows collection cannot contain null entries.",
                    nameof(rows)
                );
            }

            if (!registry.TryGetByEntityId(row.EntityId, out var entity))
            {
                throw new ArgumentException(
                    $"EntityId '{row.EntityId}' is not registered as a retained entity.",
                    nameof(rows)
                );
            }

            if (row.KeyValues is null || row.KeyValues.Count != entity.PrimaryKeyColumns.Count)
            {
                throw new ArgumentException(
                    $"Row for entity '{entity.EntityType.Name}' must provide {entity.PrimaryKeyColumns.Count} key value(s), but provided {row.KeyValues?.Count ?? 0}.",
                    nameof(rows)
                );
            }

            if (options.TenancyMode == TenancyMode.SingleTenant)
            {
                if (row.TenantId is not null)
                {
                    throw new ArgumentException(
                        $"Row TenantId must be null for entity '{entity.EntityType.Name}' when Cohort is configured for SingleTenant mode.",
                        nameof(rows)
                    );
                }
            }
            else if (entity.IsTenantless)
            {
                if (row.TenantId is not null)
                {
                    throw new ArgumentException(
                        $"Row TenantId must be null for tenantless entity '{entity.EntityType.Name}'.",
                        nameof(rows)
                    );
                }
            }
            else
            {
                if (row.TenantId is null || row.TenantId == Guid.Empty)
                {
                    throw new ArgumentException(
                        $"Row TenantId must be a non-empty Guid for multi-tenant entity '{entity.EntityType.Name}'.",
                        nameof(rows)
                    );
                }

                if (tenant is not null && row.TenantId.Value != tenant.Id)
                {
                    throw new ArgumentException(
                        $"Row TenantId '{row.TenantId.Value}' does not match supplied TenantContext.Id '{tenant.Id}'.",
                        nameof(rows)
                    );
                }

                if (firstTenantedRowTenantId is null)
                {
                    firstTenantedRowTenantId = row.TenantId.Value;
                }
                else if (row.TenantId.Value != firstTenantedRowTenantId.Value)
                {
                    throw new ArgumentException(
                        $"All tenanted rows in one ExecuteAsync call must share the same TenantId, but found '{firstTenantedRowTenantId.Value}' and '{row.TenantId.Value}'.",
                        nameof(rows)
                    );
                }
            }

            validatedRows.Add((entity, row));
            if (seenEntityIds.Add(entity.EntityId))
            {
                distinctTargetEntities.Add(entity);
            }
        }

        if (options.TenancyMode == TenancyMode.SingleTenant)
        {
            return (
                validatedRows,
                distinctTargetEntities,
                new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass),
                null
            );
        }

        var effectiveTenantId = tenant?.Id ?? firstTenantedRowTenantId;
        var effectiveTenantContext = tenant
            ?? (effectiveTenantId is { } tid ? new TenantContext(tid) : null);
        RetentionExecutionContext executionContext = effectiveTenantId is { } id
            ? new RetentionExecutionContext.Tenant(id)
            : new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass);

        return (validatedRows, distinctTargetEntities, executionContext, effectiveTenantContext);
    }

    private static List<RetainedEntityMetadata> CollectInvolvedEntities(
        List<RetainedEntityMetadata> distinctTargetEntities,
        IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadePath>> cascadePlans
    )
    {
        var byId = new Dictionary<Guid, RetainedEntityMetadata>();
        foreach (var entity in distinctTargetEntities)
        {
            byId[entity.EntityId] = entity;
        }

        foreach (var paths in cascadePlans.Values)
        {
            foreach (var path in paths)
            {
                byId[path.DescendantEntity.EntityId] = path.DescendantEntity;
            }
        }

        var ordered = byId.Values.ToList();
        ordered.Sort(
            static (left, right) =>
                StringComparer.Ordinal.Compare(
                    left.EntityId.ToString("D"),
                    right.EntityId.ToString("D")
                )
        );
        return ordered;
    }
}
