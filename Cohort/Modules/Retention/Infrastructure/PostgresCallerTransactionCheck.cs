using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

namespace Cohort.Modules.Retention.Infrastructure;

/// <summary>
/// Thin adapter that checks whether the host <c>DbContext</c> or connection currently has an
/// active PostgreSQL transaction, used to enforce
/// <see cref="Cohort.Application.ErasureTransaction"/> mode declarations.
/// </summary>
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
