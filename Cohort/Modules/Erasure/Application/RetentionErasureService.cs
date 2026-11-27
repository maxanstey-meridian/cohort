using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Retention.Contracts;

namespace Cohort.Modules.Erasure.Application;

internal sealed class RetentionErasureService(IRetentionErasurePipeline pipeline)
    : IRetentionErasure
{
    public async Task<ErasureResult> ExecuteAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Scope.Kind, nameof(request));

        if (!Enum.IsDefined(request.Transaction))
        {
            throw new ArgumentOutOfRangeException(
                nameof(request),
                request.Transaction,
                $"Unsupported erasure transaction mode '{request.Transaction}'."
            );
        }

        TenantContext? tenant;
        if (request is RetentionErasureRequest.TenantedRequest tenanted)
        {
            if (tenanted.Tenant.Id == Guid.Empty)
            {
                throw new ArgumentException("Tenant.Id cannot be empty.", nameof(request));
            }

            tenant = tenanted.Tenant;
        }
        else if (request is RetentionErasureRequest.UntenantedRequest)
        {
            tenant = null;
        }
        else
        {
            throw new ArgumentException(
                $"Unsupported erasure request type '{request.GetType().FullName}'.",
                nameof(request)
            );
        }

        var result = await pipeline
            .ExecuteAsync(
                new ErasurePipelineRequest(request.Scope, tenant, request.At, request.Transaction),
                cancellationToken
            )
            .ConfigureAwait(false);

        var complete =
            result.EntityFailures.Count == 0
            && result.Counts.All(count =>
                count.HeldCount == 0
                && count.BlockedCount == 0
                && count.SkippedCount == 0
                && count.DeferredCount == 0
                && count.RetainedCount == 0
            );

        return new ErasureResult(
            result.SweepId,
            result.StartedAt,
            result.CompletedAt,
            request.Scope,
            result.Counts,
            result.EntityFailures,
            complete
        );
    }
}
