using System.Data;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Cohort.Infrastructure.Postgres;

/// <summary>
/// Acquires an open <see cref="Npgsql.NpgsqlConnection"/> from the host <c>DbContext</c> and
/// enforces the connection-lifetime invariant: Cohort closes the connection on disposal if and only
/// if Cohort opened it, leaving caller-opened connections untouched.
/// </summary>
internal sealed class CohortConnectionLease : IAsyncDisposable
{
    private readonly DbContext _dbContext;
    private readonly bool _openedByCohort;
    private bool _disposed;

    private CohortConnectionLease(
        DbContext dbContext,
        NpgsqlConnection connection,
        bool openedByCohort
    )
    {
        _dbContext = dbContext;
        Connection = connection;
        _openedByCohort = openedByCohort;
    }

    public NpgsqlConnection Connection { get; }

    public bool OpenedByCohort => _openedByCohort;

    public static async Task<CohortConnectionLease> AcquireAsync(
        DbContext dbContext,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        var dbConnection = dbContext.Database.GetDbConnection();
        if (dbConnection is not NpgsqlConnection)
        {
            throw new InvalidOperationException(
                $"Cohort requires an NpgsqlConnection, but the DbContext provided '{dbConnection.GetType().FullName}'."
            );
        }

        var openedByCohort = dbConnection.State != ConnectionState.Open;
        if (openedByCohort)
        {
            await dbContext.Database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        }

        var activeConnection = (NpgsqlConnection)dbContext.Database.GetDbConnection();
        return new CohortConnectionLease(dbContext, activeConnection, openedByCohort);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        if (_openedByCohort)
        {
            await _dbContext.Database.CloseConnectionAsync().ConfigureAwait(false);
        }
    }
}
