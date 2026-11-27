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

        if (rows.Count == 0)
        {
            await deleteAction(cancellationToken).ConfigureAwait(false);
            return HostDeleteOutcome.Executed;
        }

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
                    var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);

                    var fkGraph = await foreignKeyGraphReader
                        .ReadAsync(registry, cancellationToken)
                        .ConfigureAwait(false);

                    var cascadePlans = HostDeleteCascadePlanner.Plan(
                        distinctTargetEntities,
                        registry,
                        fkGraph.Edges
                    );

                    var involvedEntities = CollectInvolvedEntities(
                        distinctTargetEntities,
                        cascadePlans
                    );
                    var cutoffsByEntityId = new Dictionary<Guid, HostDeleteLegalMinCutoff?>(
                        involvedEntities.Count
                    );

                    foreach (var entity in involvedEntities)
                    {
                        var resolutionContext = new RetentionResolutionContext(
                            entity.Category,
                            entity.IsTenantless ? null : effectiveTenantContext,
                            asOf
                        );
                        var rule = await ruleProvider
                            .ResolveAsync(resolutionContext, cancellationToken)
                            .ConfigureAwait(false);

                        if (rule?.LegalMin is { } legalMin && legalMin != RetentionPeriod.Zero)
                        {
                            cutoffsByEntityId[entity.EntityId] = new HostDeleteLegalMinCutoff(
                                CalendarCutoff.Compute(asOf, legalMin, timeZone),
                                CalendarCutoff.ComputeDate(asOf, legalMin, timeZone)
                            );
                        }
                        else
                        {
                            cutoffsByEntityId[entity.EntityId] = null;
                        }
                    }

                    var targets = new List<HostDeleteTargetRow>(validatedRows.Count);
                    foreach (var (entity, row) in validatedRows)
                    {
                        var plannedPaths = cascadePlans.TryGetValue(entity.EntityId, out var paths)
                            ? paths
                            : [];
                        var cascadeTargets = new List<HostDeleteCascadeTarget>(plannedPaths.Count);
                        foreach (var path in plannedPaths)
                        {
                            cascadeTargets.Add(
                                new HostDeleteCascadeTarget(
                                    path.TargetSchema,
                                    path.TargetTable,
                                    path.Hops,
                                    path.DescendantEntity,
                                    cutoffsByEntityId[path.DescendantEntity.EntityId]
                                )
                            );
                        }

                        targets.Add(
                            new HostDeleteTargetRow(
                                entity,
                                row,
                                cutoffsByEntityId[entity.EntityId],
                                cascadeTargets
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
