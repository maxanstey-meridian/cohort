using Npgsql;

namespace Cohort.Tests.Support.Postgres;

public enum RowLockMode
{
    ForUpdate,
    ForNoKeyUpdate,
    ForShare,
    ForKeyShare,
}

public sealed class LockProbe : IAsyncDisposable
{
    private static readonly TimeSpan _defaultWaitTimeout = TimeSpan.FromSeconds(10);

    private readonly string _monitorConnectionString;
    private readonly NpgsqlConnection _connection;
    private readonly NpgsqlTransaction _transaction;
    private readonly TaskCompletionSource _acquired = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    private bool _released;

    private LockProbe(
        string monitorConnectionString,
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int backendPid
    )
    {
        _monitorConnectionString = monitorConnectionString;
        _connection = connection;
        _transaction = transaction;
        BackendPid = backendPid;
    }

    public int BackendPid { get; }

    public Task Acquired => _acquired.Task;

    public static async Task<LockProbe> AcquireAsync(
        string connectionString,
        string tableName,
        string wherePredicate,
        RowLockMode lockMode,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(tableName);
        ArgumentException.ThrowIfNullOrWhiteSpace(wherePredicate);

        var dedicatedBuilder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Pooling = false,
        };

        var connection = new NpgsqlConnection(dedicatedBuilder.ConnectionString);
        NpgsqlTransaction? transaction = null;

        try
        {
            await connection.OpenAsync(cancellationToken);
            transaction = await connection.BeginTransactionAsync(cancellationToken);

            int backendPid;
            await using (
                var pidCommand = new NpgsqlCommand(
                    "SELECT pg_backend_pid();",
                    connection,
                    transaction
                )
            )
            {
                var pidResult = await pidCommand.ExecuteScalarAsync(cancellationToken);
                backendPid = Convert.ToInt32(
                    pidResult,
                    System.Globalization.CultureInfo.InvariantCulture
                );
            }

            var lockClause = ToSqlClause(lockMode);
            var quotedTable = QuoteQualifiedTableName(tableName);
            var lockSql = $"SELECT 1 FROM {quotedTable} WHERE {wherePredicate} {lockClause};";

            var lockedRowCount = 0;
            await using (var lockCommand = new NpgsqlCommand(lockSql, connection, transaction))
            {
                if (parameters is not null)
                {
                    foreach (var (name, value) in parameters)
                    {
                        lockCommand.Parameters.AddWithValue(name, value ?? DBNull.Value);
                    }
                }

                await using var reader = await lockCommand.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    lockedRowCount++;
                }
            }

            if (lockedRowCount == 0)
            {
                throw new InvalidOperationException(
                    $"LockProbe matched zero rows in {tableName} for predicate '{wherePredicate}'; no row lock was acquired."
                );
            }

            bool lockVerified;
            await using (
                var verifyCommand = new NpgsqlCommand(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks
                        WHERE pid = @pid
                          AND relation = to_regclass(@tableName)
                          AND mode = 'RowShareLock'
                          AND granted = true
                    );
                    """,
                    connection,
                    transaction
                )
            )
            {
                verifyCommand.Parameters.AddWithValue("pid", backendPid);
                verifyCommand.Parameters.AddWithValue("tableName", quotedTable);
                lockVerified = (bool)(
                    await verifyCommand.ExecuteScalarAsync(cancellationToken) ?? false
                );
            }

            if (!lockVerified)
            {
                throw new InvalidOperationException(
                    $"LockProbe could not verify a granted RowShareLock on {tableName} for backend PID {backendPid}."
                );
            }

            var probe = new LockProbe(connectionString, connection, transaction, backendPid);
            probe._acquired.TrySetResult();
            return probe;
        }
        catch
        {
            if (transaction is not null)
            {
                await transaction.DisposeAsync();
            }

            await connection.DisposeAsync();
            throw;
        }
    }

    public async Task WaitForWaiterAsync(CancellationToken cancellationToken = default)
    {
        if (_released)
        {
            throw new InvalidOperationException(
                "LockProbe has already released its transaction; no waiter can block on it."
            );
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(_defaultWaitTimeout);

        await using var monitorConnection = new NpgsqlConnection(_monitorConnectionString);
        await monitorConnection.OpenAsync(timeoutCts.Token);

        while (true)
        {
            if (timeoutCts.IsCancellationRequested)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw new TimeoutException(
                    $"Timed out after {_defaultWaitTimeout} waiting for a PostgreSQL session to block on PID {BackendPid}."
                );
            }

            await using var command = new NpgsqlCommand(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks
                    WHERE granted = false
                      AND @pid = ANY(pg_blocking_pids(pid))
                );
                """,
                monitorConnection
            );
            command.Parameters.AddWithValue("pid", BackendPid);

            var hasWaiter = (bool)(await command.ExecuteScalarAsync(timeoutCts.Token) ?? false);
            if (hasWaiter)
            {
                return;
            }

            try
            {
                await Task.Delay(10, timeoutCts.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"Timed out after {_defaultWaitTimeout} waiting for a PostgreSQL session to block on PID {BackendPid}."
                );
            }
        }
    }

    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        if (_released)
        {
            return;
        }

        _released = true;
        await _transaction.CommitAsync(cancellationToken);
    }

    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        if (_released)
        {
            return;
        }

        _released = true;
        await _transaction.RollbackAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (!_released)
        {
            _released = true;
            try
            {
                await _transaction.RollbackAsync();
            }
            catch (NpgsqlException)
            {
                // Ignore rollback failures during cleanup if the connection is already broken.
            }
        }

        await _transaction.DisposeAsync();
        await _connection.DisposeAsync();
    }

    private static string ToSqlClause(RowLockMode lockMode) =>
        lockMode switch
        {
            RowLockMode.ForUpdate => "FOR UPDATE",
            RowLockMode.ForNoKeyUpdate => "FOR NO KEY UPDATE",
            RowLockMode.ForShare => "FOR SHARE",
            RowLockMode.ForKeyShare => "FOR KEY SHARE",
            _ => throw new ArgumentOutOfRangeException(nameof(lockMode), lockMode, null),
        };

    private static string QuoteQualifiedTableName(string tableName)
    {
        var parts = tableName.Split('.', StringSplitOptions.TrimEntries);
        return string.Join(
            '.',
            parts.Select(part => PostgresContainerFixture.QuoteIdentifier(part.Trim('"')))
        );
    }
}
