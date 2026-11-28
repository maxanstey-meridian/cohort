using System.Collections.Concurrent;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Cohort.Tests.Support.Postgres;

public sealed class PgbouncerContainerFixture : IAsyncLifetime, IDisposable
{
    public const string DefaultImage = "edoburu/pgbouncer:v1.24.1-p1";
    public const string AdminUser = "postgres";
    public const string AdminPassword = "postgres";
    public const string PostgresNetworkAlias = "cohort-runtime-oracle-pg";
    public const string PgbouncerNetworkAlias = "cohort-runtime-oracle-pgbouncer";

    private readonly SemaphoreSlim _startGate = new(1, 1);
    private readonly ConcurrentDictionary<string, byte> _createdDatabases = new(
        StringComparer.Ordinal
    );

    private INetwork? _network;
    private PostgreSqlContainer? _postgres;
    private IContainer? _pgbouncer;
    private bool _started;

    public string PgBouncerImage { get; private set; } = DefaultImage;

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        if (_postgres is not null)
        {
            foreach (var databaseName in _createdDatabases.Keys.ToArray())
            {
                await DropDatabaseAsync(databaseName);
            }
        }

        if (_pgbouncer is not null)
        {
            await _pgbouncer.DisposeAsync();
        }

        if (_postgres is not null)
        {
            await _postgres.DisposeAsync();
        }

        if (_network is not null)
        {
            await _network.DisposeAsync();
        }

        _startGate.Dispose();
    }

    public void Dispose()
    {
        _startGate.Dispose();
    }

    // Only one runtime oracle row runs through the proxy, so the container pair starts
    // lazily instead of paying two container starts for the other runtime tests.
    public async Task EnsureStartedAsync(CancellationToken cancellationToken = default)
    {
        if (_started)
        {
            return;
        }

        await _startGate.WaitAsync(cancellationToken);
        try
        {
            if (_started)
            {
                return;
            }

            var envImage = Environment.GetEnvironmentVariable("COHORT_PGBOUNCER_IMAGE");
            PgBouncerImage = string.IsNullOrWhiteSpace(envImage) ? DefaultImage : envImage.Trim();

            var pgEnvImage = Environment.GetEnvironmentVariable("COHORT_PG_IMAGE");
            var postgresImage = string.IsNullOrWhiteSpace(pgEnvImage)
                ? PostgresContainerFixture.DefaultImage
                : pgEnvImage.Trim();

            _network = new NetworkBuilder().Build();

            _postgres = new PostgreSqlBuilder(postgresImage)
                .WithUsername(AdminUser)
                .WithPassword(AdminPassword)
                .WithNetwork(_network)
                .WithNetworkAliases(PostgresNetworkAlias)
                .Build();
            await _postgres.StartAsync(cancellationToken);

            // AUTH_TYPE scram-sha-256 keeps the plain password in the generated userlist so
            // PgBouncer can authenticate upstream to a SCRAM-requiring PostgreSQL 17 server.
            _pgbouncer = new ContainerBuilder(PgBouncerImage)
                .WithNetwork(_network)
                .WithNetworkAliases(PgbouncerNetworkAlias)
                .WithPortBinding(5432, true)
                .WithEnvironment(
                    new Dictionary<string, string>
                    {
                        ["DB_HOST"] = PostgresNetworkAlias,
                        ["DB_PORT"] = "5432",
                        ["DB_USER"] = AdminUser,
                        ["DB_PASSWORD"] = AdminPassword,
                        ["AUTH_TYPE"] = "scram-sha-256",
                        ["POOL_MODE"] = "transaction",
                        ["MAX_PREPARED_STATEMENTS"] = "200",
                    }
                )
                .Build();
            await _pgbouncer.StartAsync(cancellationToken);

            await WaitForReadyAsync(BuildAdminConnectionString("postgres"), cancellationToken);
            await WaitForReadyAsync(BuildPgBouncerConnectionString("postgres"), cancellationToken);

            _started = true;
        }
        finally
        {
            _startGate.Release();
        }
    }

    public async Task<string> CreateDatabaseAsync(CancellationToken cancellationToken = default)
    {
        await EnsureStartedAsync(cancellationToken);

        var databaseName = $"cohort_runtime_oracle_{Guid.NewGuid():N}";
        await using var connection = await OpenConnectionWithRetryAsync(
            BuildAdminConnectionString("postgres"),
            cancellationToken
        );
        await using var command = new NpgsqlCommand(
            $"CREATE DATABASE {PostgresContainerFixture.QuoteIdentifier(databaseName)};",
            connection
        );
        await command.ExecuteNonQueryAsync(cancellationToken);

        _createdDatabases.TryAdd(databaseName, 0);
        return databaseName;
    }

    public async Task DropDatabaseAsync(
        string databaseName,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);

        _createdDatabases.TryRemove(databaseName, out _);

        if (_postgres is null)
        {
            return;
        }

        await using var connection = await OpenConnectionWithRetryAsync(
            BuildAdminConnectionString("postgres"),
            cancellationToken
        );
        await using var command = new NpgsqlCommand(
            $"DROP DATABASE IF EXISTS {PostgresContainerFixture.QuoteIdentifier(databaseName)} WITH (FORCE);",
            connection
        );
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public string BuildAdminConnectionString(string databaseName) =>
        BuildConnectionString(
            _postgres!.Hostname,
            _postgres.GetMappedPublicPort("5432/tcp"),
            databaseName
        );

    public string BuildPgBouncerConnectionString(string databaseName) =>
        BuildConnectionString(
            _pgbouncer!.Hostname,
            _pgbouncer.GetMappedPublicPort("5432/tcp"),
            databaseName,
            noResetOnClose: true
        );

    public async Task ExecuteSqlAsync(
        string databaseName,
        string sql,
        CancellationToken cancellationToken = default
    )
    {
        await using var connection = await OpenConnectionWithRetryAsync(
            BuildAdminConnectionString(databaseName),
            cancellationToken
        );
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static string BuildConnectionString(
        string host,
        int port,
        string databaseName,
        bool noResetOnClose = false
    )
    {
        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = host,
            Port = port,
            Database = databaseName,
            Username = AdminUser,
            Password = AdminPassword,
            Pooling = false,
        };

        if (noResetOnClose)
        {
            builder.NoResetOnClose = true;
        }

        return builder.ConnectionString;
    }

    private static async Task<NpgsqlConnection> OpenConnectionWithRetryAsync(
        string connectionString,
        CancellationToken cancellationToken
    )
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(10);
        while (true)
        {
            var connection = new NpgsqlConnection(connectionString);
            try
            {
                await connection.OpenAsync(cancellationToken);
                return connection;
            }
            catch (NpgsqlException) when (DateTimeOffset.UtcNow < deadline)
            {
                await connection.DisposeAsync();
                await Task.Delay(250, cancellationToken);
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }
        }
    }

    private static async Task WaitForReadyAsync(
        string connectionString,
        CancellationToken cancellationToken
    )
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(30);
        while (true)
        {
            try
            {
                await using var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(cancellationToken);
                await using var command = new NpgsqlCommand("SELECT 1;", connection);
                await command.ExecuteScalarAsync(cancellationToken);
                return;
            }
            catch (NpgsqlException)
            {
                if (DateTimeOffset.UtcNow >= deadline)
                {
                    throw;
                }

                await Task.Delay(250, cancellationToken);
            }
        }
    }
}
