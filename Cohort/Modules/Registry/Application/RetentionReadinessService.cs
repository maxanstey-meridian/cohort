using Cohort.Application;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Registry.Application;

/// <summary>
/// Public readiness adapter implementing <see cref="IRetentionReadiness"/> by delegating to the
/// internal <see cref="ICohortReadiness"/> service.
/// </summary>
internal sealed class RetentionReadinessService(ICohortReadiness readiness) : IRetentionReadiness
{
    public async Task EnsureReadyAsync(CancellationToken cancellationToken = default) =>
        await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);
}
