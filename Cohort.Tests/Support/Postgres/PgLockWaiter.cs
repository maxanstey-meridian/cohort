using System.Globalization;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Tests.Support.Postgres;

public static class PgLockWaiter
{
    public static async Task WaitForBlockedBackendAsync(
        string connectionString,
        TimeSpan? timeout = null,
        string? querySubstring = null,
        CancellationToken cancellationToken = default
    )
    {
        var waitTimeout = timeout ?? TimeSpan.FromSeconds(10);
        var deadline = DateTimeOffset.UtcNow + waitTimeout;

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);

        while (DateTimeOffset.UtcNow < deadline)
        {
            await using var cmd = new NpgsqlCommand(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database()
                      AND NOT l.granted
                      AND (@querySubstring IS NULL OR a.query LIKE '%' || @querySubstring || '%')
                );
                """,
                conn
            );
            cmd.Parameters.Add(
                new NpgsqlParameter("querySubstring", NpgsqlDbType.Text)
                {
                    Value = (object?)querySubstring ?? DBNull.Value,
                }
            );

            if ((bool)(await cmd.ExecuteScalarAsync(cancellationToken))!)
            {
                return;
            }

            await Task.Delay(10, cancellationToken);
        }

        throw new TimeoutException(
            $"Timed out after {waitTimeout} waiting for a PostgreSQL backend to block on a lock."
        );
    }

    public static async Task WaitForAdvisoryLockWaiterAsync(
        string connectionString,
        long advisoryLockKey,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default
    )
    {
        var waitTimeout = timeout ?? TimeSpan.FromSeconds(10);
        var deadline = DateTimeOffset.UtcNow + waitTimeout;
        var keyLiteral = advisoryLockKey.ToString(CultureInfo.InvariantCulture);
        var classId = unchecked((uint)((ulong)advisoryLockKey >> 32));
        var objId = unchecked((uint)advisoryLockKey);

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);

        while (DateTimeOffset.UtcNow < deadline)
        {
            await using var cmd = new NpgsqlCommand(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database()
                      AND l.locktype = 'advisory'
                      AND l.classid = @classId
                      AND l.objid = @objId
                      AND l.objsubid = 1
                      AND NOT l.granted
                );
                """,
                conn
            );
            cmd.Parameters.Add(
                new NpgsqlParameter("classId", NpgsqlDbType.Oid) { Value = classId }
            );
            cmd.Parameters.Add(new NpgsqlParameter("objId", NpgsqlDbType.Oid) { Value = objId });

            if ((bool)(await cmd.ExecuteScalarAsync(cancellationToken))!)
            {
                return;
            }

            await Task.Delay(10, cancellationToken);
        }

        throw new TimeoutException(
            $"Timed out after {waitTimeout} waiting for a PostgreSQL backend to block on advisory lock {keyLiteral}."
        );
    }

    public static async Task<string> WaitForBlockedQueryAsync(
        string connectionString,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default
    )
    {
        var waitTimeout = timeout ?? TimeSpan.FromSeconds(10);
        var deadline = DateTimeOffset.UtcNow + waitTimeout;

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);

        while (DateTimeOffset.UtcNow < deadline)
        {
            await using var cmd = new NpgsqlCommand(
                """
                SELECT a.query
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE a.datname = current_database()
                  AND NOT l.granted
                LIMIT 1;
                """,
                conn
            );

            var query = await cmd.ExecuteScalarAsync(cancellationToken) as string;
            if (!string.IsNullOrEmpty(query))
            {
                return query;
            }

            await Task.Delay(10, cancellationToken);
        }

        throw new TimeoutException(
            $"Timed out after {waitTimeout} waiting for a PostgreSQL backend to block on a lock."
        );
    }
}
