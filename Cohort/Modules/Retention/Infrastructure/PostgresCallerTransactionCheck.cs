using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresCallerTransactionCheck(ICohortDbContextAccessor dbContextAccessor)
    : ICallerTransactionCheck
{
    public async Task<bool> HasActiveCallerTransactionAsync(
        CancellationToken cancellationToken = default
    )
    {
        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);
        return await PostgresUnitOfWork
            .HasActiveCallerTransactionAsync(dbContext, lease, cancellationToken)
            .ConfigureAwait(false);
    }
}
