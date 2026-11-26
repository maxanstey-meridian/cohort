using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Holds.Application.Ports;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Holds.Application;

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

        if (entity.MappingKind != EntityMappingKind.Plain)
        {
            throw new NotImplementedException("Not implemented: slice 'sweep-purge'");
        }

        if (
            entity.TableName is null
            || entity.Schema is null
            || request.Row.KeyValues.Count != entity.PrimaryKeyColumns.Count
        )
        {
            return PlaceHoldOutcome.RowNotFound;
        }

        ValidateTenantCompatibility(entity, request.Row.TenantId);

        var createdAt = timeProvider.GetUtcNow();
        return await holdStore
            .PlaceAsync(registry.CohortSchema, entity, request, createdAt, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task RemoveAsync(Guid holdId, CancellationToken cancellationToken = default)
    {
        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);
        var removedAt = timeProvider.GetUtcNow();
        await holdStore
            .RemoveAsync(registry.CohortSchema, holdId, removedAt, cancellationToken)
            .ConfigureAwait(false);
    }

    private void ValidateTenantCompatibility(RetainedEntityMetadata entity, Guid? tenantId)
    {
        if (options.TenancyMode == TenancyMode.SingleTenant || entity.IsTenantless)
        {
            if (tenantId is not null)
            {
                throw new ArgumentException(
                    $"TenantId must be null when placing a hold on '{entity.EntityType.Name}' under single-tenant or tenantless configuration.",
                    nameof(tenantId)
                );
            }

            return;
        }

        if (tenantId is null || tenantId == Guid.Empty)
        {
            throw new ArgumentException(
                $"TenantId must be a non-empty Guid when placing a hold on multi-tenant entity '{entity.EntityType.Name}'.",
                nameof(tenantId)
            );
        }
    }
}
