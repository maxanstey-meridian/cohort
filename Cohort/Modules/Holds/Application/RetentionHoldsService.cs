using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Holds.Application.Ports;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Holds.Application;

/// <summary>
/// Application service implementing <see cref="IRetentionHolds"/>: validates tenancy and hold
/// requests, ensures readiness, and delegates per-row hold placement, active hold listing, and
/// tenant-scoped removal to the hold store inside <see cref="IRetentionExecutionScope"/>.
/// </summary>
internal sealed class RetentionHoldsService(
    ICohortReadiness readiness,
    IHoldStore holdStore,
    CohortOptions options,
    TimeProvider timeProvider
) : IRetentionHolds
{
    public async Task<PlaceHoldOutcome> PlaceAsync(
        PlaceHoldRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Row);
        if (request.HoldId == Guid.Empty)
        {
            throw new ArgumentException("HoldId cannot be empty.", nameof(request));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(request.Reason);

        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);

        if (!registry.TryGetByEntityId(request.Row.EntityId, out var entity))
        {
            return PlaceHoldOutcome.RowNotFound;
        }

        ValidateTenantCompatibility(entity, request.Row.TenantId);

        if (
            entity.PhysicalTables.Count == 0
            || request.Row.KeyValues.Count != entity.PrimaryKeyColumns.Count
        )
        {
            return PlaceHoldOutcome.RowNotFound;
        }

        var createdAt = timeProvider.GetUtcNow();
        return await holdStore
            .PlaceAsync(registry.CohortSchema, entity, request, createdAt, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task RemoveAsync(
        Guid holdId,
        TenantContext? tenant = null,
        CancellationToken cancellationToken = default
    )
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
        }
        else if (tenant is not null && tenant.Id == Guid.Empty)
        {
            throw new ArgumentException("Tenant.Id cannot be empty.", nameof(tenant));
        }

        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);
        var removedAt = timeProvider.GetUtcNow();
        await holdStore
            .RemoveAsync(registry.CohortSchema, holdId, tenant?.Id, removedAt, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<RetentionHold>> ListActiveAsync(
        RetainedRow row,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(row);

        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);

        if (!registry.TryGetByEntityId(row.EntityId, out var entity))
        {
            return [];
        }

        ValidateTenantCompatibility(entity, row.TenantId);

        if (
            entity.PhysicalTables.Count == 0
            || row.KeyValues.Count != entity.PrimaryKeyColumns.Count
        )
        {
            return [];
        }

        var now = timeProvider.GetUtcNow();
        return await holdStore
            .ListActiveAsync(registry.CohortSchema, entity, row, now, cancellationToken)
            .ConfigureAwait(false);
    }

    private void ValidateTenantCompatibility(RetainedEntityMetadata entity, Guid? tenantId)
    {
        if (options.TenancyMode == TenancyMode.SingleTenant || entity.IsTenantless)
        {
            if (tenantId is not null)
            {
                throw new ArgumentException(
                    $"TenantId must be null for '{entity.EntityType.Name}' under single-tenant or tenantless configuration.",
                    nameof(tenantId)
                );
            }

            return;
        }

        if (tenantId is null || tenantId == Guid.Empty)
        {
            throw new ArgumentException(
                $"TenantId must be a non-empty Guid for multi-tenant entity '{entity.EntityType.Name}'.",
                nameof(tenantId)
            );
        }
    }
}
