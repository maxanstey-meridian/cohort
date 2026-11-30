using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;

namespace Cohort.Modules.Retention.Application;

/// <summary>
/// Application service implementing <see cref="Cohort.Application.IHostDeleteGuard"/>: validates
/// target rows, resolves per-tenant <c>LegalMin</c> rules inside
/// <see cref="Cohort.Application.IRetentionExecutionScope"/>, and coordinates locking and
/// protection checks before permitting the host's delete action to execute.
/// </summary>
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

        var (validatedRows, distinctTargetEntities, executionContext, effectiveTenantContext) =
            ValidateRowsAndResolveContext(rows, tenant, registry);

        var outcome = HostDeleteOutcome.Protected;

        await executionScope
            .RunAsync(
                executionContext,
                async () =>
                {
                    var asOf = timeProvider.GetUtcNow();
                    var asOfUtc = asOf.ToUniversalTime();

                    if (validatedRows.Count == 0)
                    {
                        outcome = await store
                            .ExecuteAsync(
                                registry.CohortSchema,
                                asOfUtc,
                                [],
                                deleteAction,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        return;
                    }

                    var timeZone = CohortTimeZone.Resolve(options.TimeZone);
                    var (fallbackSubtypesByEntityId, allPlanEntities) = DiscoverFallbackSubtypes(
                        distinctTargetEntities,
                        registry
                    );

                    var edges = await foreignKeyGraphReader
                        .ReadEdgesAsync(cancellationToken)
                        .ConfigureAwait(false);

                    var cascadePlans = HostDeleteCascadePlanner.Plan(
                        allPlanEntities,
                        registry,
                        edges
                    );

                    var eagerEntities = CollectEagerResolutionEntities(
                        distinctTargetEntities,
                        fallbackSubtypesByEntityId,
                        cascadePlans,
                        effectiveTenantContext
                    );
                    var cutoffsByEntityId = new Dictionary<Guid, HostDeleteLegalMinCutoff?>(
                        eagerEntities.Count
                    );
                    foreach (var entity in eagerEntities)
                    {
                        var resolutionContext = new RetentionResolutionContext(
                            entity.Category,
                            entity.IsTenantless ? null : effectiveTenantContext,
                            asOf
                        );
                        var rule = RequireRule(
                            await ruleProvider
                                .ResolveAsync(resolutionContext, cancellationToken)
                                .ConfigureAwait(false),
                            entity
                        );

                        cutoffsByEntityId[entity.EntityId] = ComputeLegalMinCutoff(
                            rule,
                            asOf,
                            timeZone
                        );
                    }

                    var perTenantResolversByEntityId =
                        new Dictionary<
                            Guid,
                            Func<Guid?, CancellationToken, Task<HostDeleteLegalMinCutoff?>>
                        >();
                    var perTenantCutoffCache =
                        new Dictionary<
                            (Guid EntityId, Guid? TenantId),
                            HostDeleteLegalMinCutoff?
                        >();

                    async Task<HostDeleteLegalMinCutoff?> ResolveTenantCutoffAsync(
                        RetainedEntityMetadata targetEntity,
                        Guid? rowTenantId,
                        CancellationToken ct
                    )
                    {
                        var cacheKey = (targetEntity.EntityId, rowTenantId);
                        if (perTenantCutoffCache.TryGetValue(cacheKey, out var cached))
                        {
                            return cached;
                        }

                        var tenantContext =
                            rowTenantId is null ? null
                            : effectiveTenantContext is not null
                            && rowTenantId.Value == effectiveTenantContext.Id
                                ? effectiveTenantContext
                            : new TenantContext(rowTenantId.Value);
                        var resolutionContext = new RetentionResolutionContext(
                            targetEntity.Category,
                            tenantContext,
                            asOf
                        );
                        var rule = RequireRule(
                            await ruleProvider
                                .ResolveAsync(resolutionContext, ct)
                                .ConfigureAwait(false),
                            targetEntity
                        );

                        var computed = ComputeLegalMinCutoff(rule, asOf, timeZone);
                        perTenantCutoffCache[cacheKey] = computed;
                        return computed;
                    }

                    Func<
                        Guid?,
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

                    var targets = new List<HostDeleteTargetRow>(validatedRows.Count);
                    foreach (var (entity, row) in validatedRows)
                    {
                        var cascadeGraphs = BuildCascadeGraphs(
                            entity,
                            cascadePlans,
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
                                var subNeedsPerTenant = FallbackSubtypeNeedsPerTenant(
                                    entity,
                                    sub,
                                    effectiveTenantContext
                                );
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
                                        BuildCascadeGraphs(
                                            sub,
                                            cascadePlans,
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
                                cascadeGraphs,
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

    private bool DescendantUsesPerTenantLegalMin(RetainedEntityMetadata descendant) =>
        options.TenancyMode == TenancyMode.MultiTenant && !descendant.IsTenantless;

    private bool FallbackSubtypeNeedsPerTenant(
        RetainedEntityMetadata baseEntity,
        RetainedEntityMetadata subtype,
        TenantContext? effectiveTenantContext
    ) =>
        options.TenancyMode == TenancyMode.MultiTenant
        && !subtype.IsTenantless
        && (effectiveTenantContext is null || baseEntity.IsTenantless);

    private List<RetainedEntityMetadata> CollectEagerResolutionEntities(
        List<RetainedEntityMetadata> distinctTargetEntities,
        Dictionary<Guid, IReadOnlyList<RetainedEntityMetadata>> fallbackSubtypesByEntityId,
        IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadeGraph>> cascadePlans,
        TenantContext? effectiveTenantContext
    )
    {
        var byId = new Dictionary<Guid, RetainedEntityMetadata>();

        void RecordEagerDescendants(Guid startEntityId)
        {
            if (!cascadePlans.TryGetValue(startEntityId, out var graphs))
            {
                return;
            }

            foreach (var graph in graphs)
            {
                foreach (var descendant in graph.Descendants)
                {
                    if (!DescendantUsesPerTenantLegalMin(descendant.DescendantEntity))
                    {
                        byId[descendant.DescendantEntity.EntityId] = descendant.DescendantEntity;
                    }
                }
            }
        }

        foreach (var entity in distinctTargetEntities)
        {
            byId[entity.EntityId] = entity;
            RecordEagerDescendants(entity.EntityId);

            if (
                fallbackSubtypesByEntityId.TryGetValue(entity.EntityId, out var derivedSubtypes)
                && derivedSubtypes.Count > 0
            )
            {
                foreach (var sub in derivedSubtypes)
                {
                    if (!FallbackSubtypeNeedsPerTenant(entity, sub, effectiveTenantContext))
                    {
                        byId[sub.EntityId] = sub;
                    }

                    RecordEagerDescendants(sub.EntityId);
                }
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

    private static RetentionRule RequireRule(RetentionRule? rule, RetainedEntityMetadata entity) =>
        rule
        ?? throw new InvalidOperationException(
            $"No retention rule resolved for category '{entity.Category}' (entity '{entity.EntityType.Name}')."
        );

    private static HostDeleteLegalMinCutoff? ComputeLegalMinCutoff(
        RetentionRule rule,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone
    ) =>
        rule.LegalMin is { } legalMin && legalMin != RetentionPeriod.Zero
            ? new HostDeleteLegalMinCutoff(
                CalendarCutoff.Compute(asOf, legalMin, timeZone),
                CalendarCutoff.ComputeDate(asOf, legalMin, timeZone)
            )
            : null;

    private List<HostDeleteCascadeGraphTarget> BuildCascadeGraphs(
        RetainedEntityMetadata startEntity,
        IReadOnlyDictionary<Guid, IReadOnlyList<PlannedHostDeleteCascadeGraph>> cascadePlans,
        Dictionary<Guid, HostDeleteLegalMinCutoff?> cutoffsByEntityId,
        Func<
            RetainedEntityMetadata,
            Func<Guid?, CancellationToken, Task<HostDeleteLegalMinCutoff?>>
        > getPerTenantResolver
    )
    {
        var plannedGraphs = cascadePlans.TryGetValue(startEntity.EntityId, out var graphs)
            ? graphs
            : [];
        var targets = new List<HostDeleteCascadeGraphTarget>(plannedGraphs.Count);
        foreach (var graph in plannedGraphs)
        {
            var descendants = new List<HostDeleteCascadeDescendant>(graph.Descendants.Count);
            foreach (var descendant in graph.Descendants)
            {
                var perTenant = DescendantUsesPerTenantLegalMin(descendant.DescendantEntity);
                descendants.Add(
                    new HostDeleteCascadeDescendant(
                        descendant.NodeId,
                        descendant.DescendantEntity,
                        perTenant
                            ? null
                            : cutoffsByEntityId.GetValueOrDefault(
                                descendant.DescendantEntity.EntityId
                            ),
                        perTenant ? getPerTenantResolver(descendant.DescendantEntity) : null
                    )
                );
            }

            targets.Add(
                new HostDeleteCascadeGraphTarget(
                    graph.TargetSchema,
                    graph.TargetTable,
                    graph.Nodes,
                    graph.TargetNodeId,
                    graph.Edges,
                    descendants
                )
            );
        }

        return targets;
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
}
