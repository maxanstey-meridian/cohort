using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Cohort.Tests.Support.Postgres;

public sealed class PostgresContainerFixture : IAsyncLifetime, IDisposable
{
    public const string DefaultImage = "postgres:17-alpine";
    public const string MigratorRole = "cohort_migrator";
    public const string TenantRole = "cohort_app_tenant";
    public const string SystemRole = "cohort_app_system";

    private readonly string _rolePassword = $"cohort_{Guid.NewGuid():N}";
    private readonly SemaphoreSlim _templateCloneGate = new(1, 1);

    private PostgreSqlContainer? _container;
    private string? _adminUser;

    public string Image { get; private set; } = DefaultImage;

    public string AdminConnectionString =>
        _container?.GetConnectionString()
        ?? throw new InvalidOperationException("PostgreSQL container has not been initialized.");

    public async Task InitializeAsync()
    {
        var envImage = Environment.GetEnvironmentVariable("COHORT_PG_IMAGE");
        Image = string.IsNullOrWhiteSpace(envImage) ? DefaultImage : envImage.Trim();

        _container = new PostgreSqlBuilder(Image)
            .WithCommand("-c", "log_statement=all", "-c", "log_line_prefix=%a | ")
            .Build();

        await _container.StartAsync();

        var adminBuilder = new NpgsqlConnectionStringBuilder(_container.GetConnectionString());
        _adminUser = adminBuilder.Username ?? "postgres";

        await ProvisionRolesAsync();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }

        _templateCloneGate.Dispose();
    }

    public void Dispose()
    {
        _templateCloneGate.Dispose();
    }

    public string BuildConnectionString(
        string databaseName,
        string? username = null,
        string? password = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);

        var builder = new NpgsqlConnectionStringBuilder(AdminConnectionString)
        {
            Database = databaseName,
        };

        if (username is not null)
        {
            builder.Username = username;
            builder.Password = password ?? _rolePassword;
        }

        return builder.ConnectionString;
    }

    public async Task<string> CreateTemplateDatabaseAsync(
        Func<NpgsqlConnection, Task> initializeAsync,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(initializeAsync);

        var templateName = $"cohort_tpl_{Guid.NewGuid():N}";
        await CreateRawDatabaseAsync(templateName, templateDatabaseName: null, cancellationToken);
        await ConfigureDatabaseGrantsAsync(templateName, cancellationToken);

        var migratorConnectionString = BuildConnectionString(templateName, MigratorRole);
        await using (var connection = new NpgsqlConnection(migratorConnectionString))
        {
            await connection.OpenAsync(cancellationToken);
            await initializeAsync(connection);
            await connection.CloseAsync();
            NpgsqlConnection.ClearPool(connection);
        }

        await TerminateDatabaseConnectionsAsync(templateName, cancellationToken);

        return templateName;
    }

    public async Task<TestPostgresDatabase> CreateDatabaseAsync(
        string? templateDatabaseName = null,
        CancellationToken cancellationToken = default
    )
    {
        var databaseName = $"cohort_test_{Guid.NewGuid():N}";

        if (templateDatabaseName is not null)
        {
            // PostgreSQL rejects concurrent CREATE DATABASE ... TEMPLATE calls against the same
            // template database.
            await _templateCloneGate.WaitAsync(cancellationToken);
            try
            {
                await TerminateDatabaseConnectionsAsync(templateDatabaseName, cancellationToken);
                await CreateRawDatabaseAsync(databaseName, templateDatabaseName, cancellationToken);
            }
            finally
            {
                _templateCloneGate.Release();
            }
        }
        else
        {
            await CreateRawDatabaseAsync(
                databaseName,
                templateDatabaseName: null,
                cancellationToken
            );
            await ConfigureDatabaseGrantsAsync(databaseName, cancellationToken);
        }

        return new TestPostgresDatabase(
            this,
            databaseName,
            BuildConnectionString(databaseName),
            BuildConnectionString(databaseName, MigratorRole),
            BuildConnectionString(databaseName, TenantRole),
            BuildConnectionString(databaseName, SystemRole)
        );
    }

    public async Task<string> GetContainerStderrLogsAsync(
        DateTime sinceUtc = default,
        CancellationToken cancellationToken = default
    )
    {
        if (_container is null)
        {
            throw new InvalidOperationException("PostgreSQL container has not been initialized.");
        }

        var (_, stderr) = await _container.GetLogsAsync(
            since: sinceUtc,
            timestampsEnabled: false,
            ct: cancellationToken
        );

        return stderr;
    }

    public async Task GrantSchemaPrivilegesAsync(
        string databaseName,
        string schema,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);

        var dbAdminConnectionString = BuildConnectionString(databaseName);
        await using var connection = new NpgsqlConnection(dbAdminConnectionString);
        await connection.OpenAsync(cancellationToken);

        var quotedSchema = QuoteIdentifier(schema);
        var quotedMigrator = QuoteIdentifier(MigratorRole);
        var quotedTenant = QuoteIdentifier(TenantRole);
        var quotedSystem = QuoteIdentifier(SystemRole);
        var quotedAdmin = QuoteIdentifier(_adminUser ?? "postgres");

        var sql = BuildSchemaPrivilegeSql(
            quotedSchema,
            quotedMigrator,
            quotedTenant,
            quotedSystem,
            quotedAdmin
        );

        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(cancellationToken);

        await connection.CloseAsync();
        NpgsqlConnection.ClearPool(connection);
    }

    internal async Task DropDatabaseAsync(
        string databaseName,
        CancellationToken cancellationToken = default
    )
    {
        await using var adminConnection = new NpgsqlConnection(AdminConnectionString);
        await adminConnection.OpenAsync(cancellationToken);

        var quotedName = QuoteIdentifier(databaseName);
        await using var command = new NpgsqlCommand(
            $"DROP DATABASE IF EXISTS {quotedName} WITH (FORCE);",
            adminConnection
        );
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task ProvisionRolesAsync()
    {
        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync();

        var escapedPassword = _rolePassword.Replace("'", "''", StringComparison.Ordinal);
        string[] roles = [MigratorRole, TenantRole, SystemRole];

        foreach (var role in roles)
        {
            var sql = $"""
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                        CREATE ROLE {QuoteIdentifier(role)} LOGIN PASSWORD '{escapedPassword}'
                            NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    END IF;
                END
                $$;
                """;

            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }
    }

    private async Task CreateRawDatabaseAsync(
        string databaseName,
        string? templateDatabaseName,
        CancellationToken cancellationToken
    )
    {
        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync(cancellationToken);

        var quotedDatabase = QuoteIdentifier(databaseName);
        var quotedOwner = QuoteIdentifier(MigratorRole);
        var templateClause = templateDatabaseName is null
            ? string.Empty
            : $" TEMPLATE {QuoteIdentifier(templateDatabaseName)}";

        await using var command = new NpgsqlCommand(
            $"CREATE DATABASE {quotedDatabase} OWNER {quotedOwner}{templateClause};",
            connection
        );
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task ConfigureDatabaseGrantsAsync(
        string databaseName,
        CancellationToken cancellationToken
    )
    {
        var dbAdminConnectionString = BuildConnectionString(databaseName);
        await using var connection = new NpgsqlConnection(dbAdminConnectionString);
        await connection.OpenAsync(cancellationToken);

        var quotedDatabase = QuoteIdentifier(databaseName);
        var quotedMigrator = QuoteIdentifier(MigratorRole);
        var quotedTenant = QuoteIdentifier(TenantRole);
        var quotedSystem = QuoteIdentifier(SystemRole);
        var quotedAdmin = QuoteIdentifier(_adminUser ?? "postgres");

        var sql = $"""
            ALTER SCHEMA public OWNER TO {quotedMigrator};
            GRANT CONNECT ON DATABASE {quotedDatabase} TO {quotedMigrator}, {quotedTenant}, {quotedSystem};
            {BuildSchemaPrivilegeSql(
                "public",
                quotedMigrator,
                quotedTenant,
                quotedSystem,
                quotedAdmin
            )}
            """;

        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(cancellationToken);

        await connection.CloseAsync();
        NpgsqlConnection.ClearPool(connection);
    }

    private static string BuildSchemaPrivilegeSql(
        string quotedSchema,
        string quotedMigrator,
        string quotedTenant,
        string quotedSystem,
        string quotedAdmin
    ) => $"""
        REVOKE CREATE ON SCHEMA {quotedSchema} FROM PUBLIC;
        REVOKE CREATE ON SCHEMA {quotedSchema} FROM {quotedTenant};
        REVOKE CREATE ON SCHEMA {quotedSchema} FROM {quotedSystem};

        GRANT USAGE ON SCHEMA {quotedSchema} TO {quotedTenant}, {quotedSystem};

        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {quotedSchema} TO {quotedTenant};
        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {quotedSchema} TO {quotedTenant};
        GRANT SELECT ON ALL TABLES IN SCHEMA {quotedSchema} TO {quotedSystem};

        ALTER DEFAULT PRIVILEGES FOR ROLE {quotedMigrator} IN SCHEMA {quotedSchema}
            GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {quotedTenant};
        ALTER DEFAULT PRIVILEGES FOR ROLE {quotedMigrator} IN SCHEMA {quotedSchema}
            GRANT USAGE, SELECT ON SEQUENCES TO {quotedTenant};
        ALTER DEFAULT PRIVILEGES FOR ROLE {quotedMigrator} IN SCHEMA {quotedSchema}
            GRANT SELECT ON TABLES TO {quotedSystem};

        ALTER DEFAULT PRIVILEGES FOR ROLE {quotedAdmin} IN SCHEMA {quotedSchema}
            GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {quotedTenant};
        ALTER DEFAULT PRIVILEGES FOR ROLE {quotedAdmin} IN SCHEMA {quotedSchema}
            GRANT USAGE, SELECT ON SEQUENCES TO {quotedTenant};
        ALTER DEFAULT PRIVILEGES FOR ROLE {quotedAdmin} IN SCHEMA {quotedSchema}
            GRANT SELECT ON TABLES TO {quotedSystem};
        """;

    private async Task TerminateDatabaseConnectionsAsync(
        string databaseName,
        CancellationToken cancellationToken
    )
    {
        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync(cancellationToken);

        await using var command = new NpgsqlCommand(
            """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = @databaseName
              AND pid <> pg_backend_pid();
            """,
            connection
        );
        command.Parameters.AddWithValue("databaseName", databaseName);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static string QuoteIdentifier(string identifier)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(identifier);
        return $"\"{identifier.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
    }
}
