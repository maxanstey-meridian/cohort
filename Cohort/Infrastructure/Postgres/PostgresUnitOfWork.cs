using System.Globalization;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using DataIsolationLevel = System.Data.IsolationLevel;

namespace Cohort.Infrastructure.Postgres;

/// <summary>
/// Manages one PostgreSQL transaction boundary for Cohort work: opens an owned
/// <c>READ COMMITTED</c> transaction when idle, or enlists inside an active caller transaction
/// (EF <c>BeginTransaction</c>, <c>UseTransaction</c>, <c>TransactionScope</c>, raw
/// <c>NpgsqlTransaction</c>, or raw SQL <c>BEGIN</c>) via savepoints while restoring
/// <c>lock_timeout</c> on exit.
/// </summary>
internal sealed class PostgresUnitOfWork : IAsyncDisposable
{
    private readonly NpgsqlTransaction? _ownedTransaction;
    private readonly string? _savepointName;
    private readonly string? _previousLockTimeout;
    private UnitOfWorkState _state = UnitOfWorkState.Active;

    private PostgresUnitOfWork(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        NpgsqlTransaction? ownedTransaction,
        bool hasCallerTransaction,
        string? savepointName,
        string? previousLockTimeout
    )
    {
        Connection = connection;
        Transaction = transaction;
        _ownedTransaction = ownedTransaction;
        HasCallerTransaction = hasCallerTransaction;
        _savepointName = savepointName;
        _previousLockTimeout = previousLockTimeout;
    }

    public NpgsqlConnection Connection { get; }

    public NpgsqlTransaction? Transaction { get; }

    public bool HasCallerTransaction { get; }

    public static async Task<bool> HasActiveCallerTransactionAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(lease);

        if (dbContext.Database.CurrentTransaction is not null)
        {
            return true;
        }

        if (System.Transactions.Transaction.Current is not null)
        {
            return true;
        }

        if (lease.OpenedByCohort)
        {
            return false;
        }

        try
        {
            await using var cmd = new NpgsqlCommand(
                "SAVEPOINT __cohort_tx_probe; RELEASE SAVEPOINT __cohort_tx_probe;",
                lease.Connection
            );
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (PostgresException ex)
            when (string.Equals(
                    ex.SqlState,
                    PostgresErrorCodes.NoActiveSqlTransaction,
                    StringComparison.Ordinal
                )
            )
        {
            return false;
        }
        catch (PostgresException ex)
            when (string.Equals(
                    ex.SqlState,
                    PostgresErrorCodes.InFailedSqlTransaction,
                    StringComparison.Ordinal
                )
            )
        {
            return true;
        }
    }

    public static async Task<PostgresUnitOfWork> BeginAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(lease);
        if (lockTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(lockTimeout),
                lockTimeout,
                "Lock timeout cannot be negative."
            );
        }

        var connection = lease.Connection;
        if (
            await HasActiveCallerTransactionAsync(dbContext, lease, cancellationToken)
                .ConfigureAwait(false)
        )
        {
            var efTransaction =
                dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;
            return await BeginInCallerTransactionAsync(
                    connection,
                    efTransaction,
                    lockTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        var ownedTransaction = await connection
            .BeginTransactionAsync(DataIsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            await ApplyLocalLockTimeoutAsync(
                    connection,
                    ownedTransaction,
                    lockTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            await ownedTransaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            await ownedTransaction.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        return new PostgresUnitOfWork(
            connection,
            ownedTransaction,
            ownedTransaction,
            hasCallerTransaction: false,
            savepointName: null,
            previousLockTimeout: null
        );
    }

    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_state == UnitOfWorkState.Disposed, this);

        if (_state != UnitOfWorkState.Active)
        {
            throw new InvalidOperationException(
                $"Cannot commit a unit of work in state '{_state}'."
            );
        }

        if (_ownedTransaction is not null)
        {
            await _ownedTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            _state = UnitOfWorkState.Committed;
            return;
        }

        if (_previousLockTimeout is not null)
        {
            await RestoreLockTimeoutAsync(
                    Connection,
                    Transaction,
                    _previousLockTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        if (_savepointName is not null)
        {
            await ExecuteNonQueryAsync(
                    Connection,
                    Transaction,
                    $"RELEASE SAVEPOINT {_savepointName};",
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        _state = UnitOfWorkState.Committed;
    }

    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        if (_state is UnitOfWorkState.RolledBack or UnitOfWorkState.Disposed)
        {
            return;
        }

        if (_state == UnitOfWorkState.Committed)
        {
            throw new InvalidOperationException(
                "Cannot roll back a unit of work that has already been committed."
            );
        }

        await RollbackCoreAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (_state == UnitOfWorkState.Disposed)
        {
            return;
        }

        var wasActive = _state == UnitOfWorkState.Active;
        _state = UnitOfWorkState.Disposed;

        try
        {
            if (wasActive)
            {
                await RollbackCoreAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            _state = UnitOfWorkState.Disposed;
            if (_ownedTransaction is not null)
            {
                await _ownedTransaction.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static async Task<PostgresUnitOfWork> BeginInCallerTransactionAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken
    )
    {
        var (isolationLevel, previousLockTimeout) = await ReadCallerTransactionSettingsAsync(
                connection,
                transaction,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (
            !string.Equals(isolationLevel, "read committed", StringComparison.OrdinalIgnoreCase)
            && !string.Equals(
                isolationLevel,
                "read uncommitted",
                StringComparison.OrdinalIgnoreCase
            )
        )
        {
            throw new InvalidOperationException(
                $"Cohort cannot enlist in a '{isolationLevel}' caller transaction because READ COMMITTED snapshot refresh is required to observe concurrent legal holds and foreign-key writes safely."
            );
        }

        var savepointName =
            $"cohort_uow_{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)}";

        await ExecuteNonQueryAsync(
                connection,
                transaction,
                $"SAVEPOINT {savepointName};",
                cancellationToken
            )
            .ConfigureAwait(false);

        try
        {
            await ApplyLocalLockTimeoutAsync(
                    connection,
                    transaction,
                    lockTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            await RollbackSavepointAsync(
                    connection,
                    transaction,
                    savepointName,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            throw;
        }

        return new PostgresUnitOfWork(
            connection,
            transaction,
            ownedTransaction: null,
            hasCallerTransaction: true,
            savepointName,
            previousLockTimeout
        );
    }

    private async Task RollbackCoreAsync(CancellationToken cancellationToken)
    {
        if (_ownedTransaction is not null)
        {
            await _ownedTransaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            _state = UnitOfWorkState.RolledBack;
            return;
        }

        if (_savepointName is not null)
        {
            await RollbackSavepointAsync(Connection, Transaction, _savepointName, cancellationToken)
                .ConfigureAwait(false);
        }

        _state = UnitOfWorkState.RolledBack;
    }

    private static async Task RollbackSavepointAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string savepointName,
        CancellationToken cancellationToken
    )
    {
        try
        {
            // ROLLBACK TO SAVEPOINT reverts SET LOCAL lock_timeout automatically.
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"ROLLBACK TO SAVEPOINT {savepointName}; RELEASE SAVEPOINT {savepointName};",
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (PostgresException ex)
            when (string.Equals(
                    ex.SqlState,
                    PostgresErrorCodes.InFailedSqlTransaction,
                    StringComparison.Ordinal
                )
            )
        {
            // An outer caller transaction already aborted (e.g. 40P01 or an earlier failed
            // command), so the savepoint cannot be rolled back independently.
        }
    }

    private static async Task ApplyLocalLockTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken
    )
    {
        var lockTimeoutMs =
            lockTimeout == TimeSpan.Zero ? 0L : (long)Math.Ceiling(lockTimeout.TotalMilliseconds);

        await ExecuteNonQueryAsync(
                connection,
                transaction,
                $"SET LOCAL lock_timeout = '{lockTimeoutMs.ToString(CultureInfo.InvariantCulture)}ms';",
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private static async Task<(
        string IsolationLevel,
        string LockTimeout
    )> ReadCallerTransactionSettingsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT current_setting('transaction_isolation'), current_setting('lock_timeout');",
            connection,
            transaction
        );
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return (string.Empty, "0");
        }

        var isolationLevel = reader.IsDBNull(0) ? string.Empty : reader.GetString(0);
        var lockTimeout = reader.IsDBNull(1) ? "0" : reader.GetString(1);
        return (isolationLevel, lockTimeout);
    }

    private static async Task RestoreLockTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string previousLockTimeout,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT set_config('lock_timeout', @previousLockTimeout, true);",
            connection,
            transaction
        );
        cmd.Parameters.AddWithValue("previousLockTimeout", previousLockTimeout);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task ExecuteNonQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private enum UnitOfWorkState
    {
        Active = 0,
        Committed = 1,
        RolledBack = 2,
        Disposed = 3,
    }
}
