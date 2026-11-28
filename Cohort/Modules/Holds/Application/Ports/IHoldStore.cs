using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Holds.Application.Ports;

internal interface IHoldStore
{
    public Task<PlaceHoldOutcome> PlaceAsync(
        string cohortSchema,
        RetainedEntityMetadata entity,
        PlaceHoldRequest request,
        DateTimeOffset createdAt,
        CancellationToken cancellationToken = default
    );

    public Task RemoveAsync(
        string cohortSchema,
        Guid holdId,
        Guid? tenantId,
        DateTimeOffset removedAt,
        CancellationToken cancellationToken = default
    );
}
