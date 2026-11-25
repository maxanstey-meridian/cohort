using System.Transactions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using DataIsolationLevel = System.Data.IsolationLevel;
using TxIsolationLevel = System.Transactions.IsolationLevel;

namespace Cohort.Tests.Support.Postgres;

public enum CallerTransactionMode
{
    BeginTransactionAsync,
    UseTransactionAsync,
    TransactionScope,
    RawConnection,
}

public sealed record CallerTransactionProbeResult(
    CallerTransactionMode Mode,
    DataIsolationLevel IsolationLevel,
    string LockTimeoutBefore,
    string LockTimeoutAfter
);

public static class CallerTransactionProbe
{
    public static IReadOnlyList<CallerTransactionMode> AllModes { get; } =
    [
        CallerTransactionMode.BeginTransactionAsync,
        CallerTransactionMode.UseTransactionAsync,
        CallerTransactionMode.TransactionScope,
        CallerTransactionMode.RawConnection,
    ];

    public static IReadOnlyList<DataIsolationLevel> AllIsolationLevels { get; } =
    [
        DataIsolationLevel.ReadCommitted,
        DataIsolationLevel.RepeatableRead,
        DataIsolationLevel.Serializable,
    ];
}

public sealed class CallerTransactionProbe<TContext>
    where TContext : DbContext
{
    private readonly string _connectionString;
    private readonly Func<DbContextOptions<TContext>, TContext> _createContext;

    public CallerTransactionProbe(
        string connectionString,
        Func<DbContextOptions<TContext>, TContext> createContext
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(createContext);

        _connectionString = connectionString;
        _createContext = createContext;
    }

    public async Task<IReadOnlyList<CallerTransactionProbeResult>> RunAllAsync(
        Func<TContext, NpgsqlConnection, CancellationToken, Task> action,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(action);

        var results = new List<CallerTransactionProbeResult>(
            CallerTransactionProbe.AllModes.Count * CallerTransactionProbe.AllIsolationLevels.Count
        );

        foreach (var mode in CallerTransactionProbe.AllModes)
        {
            foreach (var isolationLevel in CallerTransactionProbe.AllIsolationLevels)
            {
                var result = await RunAsync(mode, isolationLevel, action, cancellationToken);
                results.Add(result);
            }
        }

        return results;
    }

    public async Task<CallerTransactionProbeResult> RunAsync(
        CallerTransactionMode mode,
        DataIsolationLevel isolationLevel,
        Func<TContext, NpgsqlConnection, CancellationToken, Task> action,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(action);

        return mode switch
        {
            CallerTransactionMode.BeginTransactionAsync => await RunBeginTransactionAsync(
                isolationLevel,
                action,
                cancellationToken
            ),
            CallerTransactionMode.UseTransactionAsync => await RunUseTransactionAsync(
                isolationLevel,
                action,
                cancellationToken
            ),
            CallerTransactionMode.TransactionScope => await RunTransactionScopeAsync(
                isolationLevel,
                action,
                cancellationToken
            ),
            CallerTransactionMode.RawConnection => await RunRawConnectionAsync(
                isolationLevel,
                action,
                cancellationToken
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, null),
        };
    }

    private async Task<CallerTransactionProbeResult> RunBeginTransactionAsync(
        DataIsolationLevel isolationLevel,
        Func<TContext, NpgsqlConnection, CancellationToken, Task> action,
        CancellationToken cancellationToken
    )
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var db = CreateContext(connection);
        await using var efTransaction = await db.Database.BeginTransactionAsync(
            isolationLevel,
            cancellationToken
        );
        var npgsqlTransaction = (NpgsqlTransaction)efTransaction.GetDbTransaction();

        var before = await ReadLockTimeoutAsync(connection, npgsqlTransaction, cancellationToken);
        await action(db, connection, cancellationToken);

        if (db.Database.CurrentTransaction is null)
        {
            throw new InvalidOperationException(
                $"Caller transaction was unexpectedly cleared in mode {CallerTransactionMode.BeginTransactionAsync} ({isolationLevel})."
            );
        }

        await VerifyTransactionUsableAsync(connection, npgsqlTransaction, cancellationToken);
        var after = await ReadLockTimeoutAsync(connection, npgsqlTransaction, cancellationToken);
        AssertLockTimeoutUnchanged(
            CallerTransactionMode.BeginTransactionAsync,
            isolationLevel,
            before,
            after
        );

        await efTransaction.CommitAsync(cancellationToken);
        return new CallerTransactionProbeResult(
            CallerTransactionMode.BeginTransactionAsync,
            isolationLevel,
            before,
            after
        );
    }

    private async Task<CallerTransactionProbeResult> RunUseTransactionAsync(
        DataIsolationLevel isolationLevel,
        Func<TContext, NpgsqlConnection, CancellationToken, Task> action,
        CancellationToken cancellationToken
    )
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var rawTransaction = await connection.BeginTransactionAsync(
            isolationLevel,
            cancellationToken
        );
        await using var db = CreateContext(connection);
        await db.Database.UseTransactionAsync(rawTransaction, cancellationToken);

        var before = await ReadLockTimeoutAsync(connection, rawTransaction, cancellationToken);
        await action(db, connection, cancellationToken);

        if (db.Database.CurrentTransaction is null)
        {
            throw new InvalidOperationException(
                $"Caller transaction was unexpectedly cleared in mode {CallerTransactionMode.UseTransactionAsync} ({isolationLevel})."
            );
        }

        await VerifyTransactionUsableAsync(connection, rawTransaction, cancellationToken);
        var after = await ReadLockTimeoutAsync(connection, rawTransaction, cancellationToken);
        AssertLockTimeoutUnchanged(
            CallerTransactionMode.UseTransactionAsync,
            isolationLevel,
            before,
            after
        );

        await rawTransaction.CommitAsync(cancellationToken);
        return new CallerTransactionProbeResult(
            CallerTransactionMode.UseTransactionAsync,
            isolationLevel,
            before,
            after
        );
    }

    private async Task<CallerTransactionProbeResult> RunTransactionScopeAsync(
        DataIsolationLevel isolationLevel,
        Func<TContext, NpgsqlConnection, CancellationToken, Task> action,
        CancellationToken cancellationToken
    )
    {
        var scopeOptions = new TransactionOptions
        {
            IsolationLevel = MapIsolationLevel(isolationLevel),
        };

        using var scope = new TransactionScope(
            TransactionScopeOption.Required,
            scopeOptions,
            TransactionScopeAsyncFlowOption.Enabled
        );

        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var db = CreateContext(connection);

        var before = await ReadLockTimeoutAsync(connection, transaction: null, cancellationToken);
        await action(db, connection, cancellationToken);

        if (Transaction.Current?.TransactionInformation.Status != TransactionStatus.Active)
        {
            throw new InvalidOperationException(
                $"Ambient TransactionScope is no longer active in mode {CallerTransactionMode.TransactionScope} ({isolationLevel})."
            );
        }

        await VerifyTransactionUsableAsync(connection, transaction: null, cancellationToken);
        var after = await ReadLockTimeoutAsync(connection, transaction: null, cancellationToken);
        AssertLockTimeoutUnchanged(
            CallerTransactionMode.TransactionScope,
            isolationLevel,
            before,
            after
        );

        scope.Complete();
        return new CallerTransactionProbeResult(
            CallerTransactionMode.TransactionScope,
            isolationLevel,
            before,
            after
        );
    }

    private async Task<CallerTransactionProbeResult> RunRawConnectionAsync(
        DataIsolationLevel isolationLevel,
        Func<TContext, NpgsqlConnection, CancellationToken, Task> action,
        CancellationToken cancellationToken
    )
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var rawTransaction = await connection.BeginTransactionAsync(
            isolationLevel,
            cancellationToken
        );
        await using var db = CreateContext(connection);

        var before = await ReadLockTimeoutAsync(connection, rawTransaction, cancellationToken);
        await action(db, connection, cancellationToken);

        if (db.Database.CurrentTransaction is not null)
        {
            throw new InvalidOperationException(
                $"Expected DbContext.Database.CurrentTransaction to remain null in mode {CallerTransactionMode.RawConnection} ({isolationLevel})."
            );
        }

        await VerifyTransactionUsableAsync(connection, rawTransaction, cancellationToken);
        var after = await ReadLockTimeoutAsync(connection, rawTransaction, cancellationToken);
        AssertLockTimeoutUnchanged(
            CallerTransactionMode.RawConnection,
            isolationLevel,
            before,
            after
        );

        await rawTransaction.CommitAsync(cancellationToken);
        return new CallerTransactionProbeResult(
            CallerTransactionMode.RawConnection,
            isolationLevel,
            before,
            after
        );
    }

    private TContext CreateContext(NpgsqlConnection connection)
    {
        var options = new DbContextOptionsBuilder<TContext>().UseNpgsql(connection).Options;
        return _createContext(options);
    }

    private static async Task VerifyTransactionUsableAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken
    )
    {
        await using var command = new NpgsqlCommand("SELECT 1;", connection, transaction);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        if (result is not 1)
        {
            throw new InvalidOperationException(
                "Caller transaction health query 'SELECT 1' did not return 1."
            );
        }
    }

    private static async Task<string> ReadLockTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken
    )
    {
        await using var command = new NpgsqlCommand("SHOW lock_timeout;", connection, transaction);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result?.ToString()
            ?? throw new InvalidOperationException("SHOW lock_timeout returned null.");
    }

    private static void AssertLockTimeoutUnchanged(
        CallerTransactionMode mode,
        DataIsolationLevel isolationLevel,
        string before,
        string after
    )
    {
        if (!string.Equals(before, after, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Caller transaction lock_timeout changed from '{before}' to '{after}' in mode {mode} ({isolationLevel})."
            );
        }
    }

    private static TxIsolationLevel MapIsolationLevel(DataIsolationLevel isolationLevel) =>
        isolationLevel switch
        {
            DataIsolationLevel.ReadCommitted => TxIsolationLevel.ReadCommitted,
            DataIsolationLevel.RepeatableRead => TxIsolationLevel.RepeatableRead,
            DataIsolationLevel.Serializable => TxIsolationLevel.Serializable,
            _ => throw new ArgumentOutOfRangeException(
                nameof(isolationLevel),
                isolationLevel,
                "Unsupported isolation level for CallerTransactionProbe."
            ),
        };
}
