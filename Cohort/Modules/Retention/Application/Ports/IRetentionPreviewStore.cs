using Cohort.Domain;

namespace Cohort.Modules.Retention.Application.Ports;

internal interface IRetentionPreviewStore
{
    public Task<EntityPreviewCount> PreviewEntityAsync(
        string cohortSchema,
        Guid? tenantId,
        DateTimeOffset asOf,
        RetentionWorkItem item,
        CancellationToken cancellationToken = default
    );

    public Task<ErasureBlockReason> FindFirstBlockerAsync(
        string cohortSchema,
        Guid? tenantId,
        DateTimeOffset asOf,
        RetentionWorkItem item,
        CancellationToken cancellationToken = default
    );
}
