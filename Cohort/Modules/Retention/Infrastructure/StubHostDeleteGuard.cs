using Cohort.Application;
using Cohort.Domain;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class StubHostDeleteGuard : IHostDeleteGuard
{
    public Task<HostDeleteOutcome> ExecuteAsync(
        IReadOnlyCollection<RetainedRow> rows,
        Func<CancellationToken, Task> deleteAction,
        TenantContext? tenant = null,
        CancellationToken cancellationToken = default
    ) => throw new NotImplementedException("Not implemented: slice 'host-delete'");
}
