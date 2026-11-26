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
    private readonly NpgsqlConnection _connection;
    private readonly NpgsqlTransaction _transaction;

    private bool _released;

    private LockProbe(NpgsqlConnection connection, NpgsqlTransaction transaction)
    {
        _connection = connection;
        _transaction = transaction;
    }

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

            return new LockProbe(connection, transaction);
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

    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        if (_released)
        {
            return;
        }

        _released = true;
        await _transaction.CommitAsync(cancellationToken);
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
