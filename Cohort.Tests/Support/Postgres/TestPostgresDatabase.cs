using Npgsql;
using Respawn;

namespace Cohort.Tests.Support.Postgres;

public sealed class TestPostgresDatabase : IAsyncDisposable
{
    private readonly PostgresContainerFixture _fixture;
    private bool _disposed;

    internal TestPostgresDatabase(
        PostgresContainerFixture fixture,
        string databaseName,
        string adminConnectionString,
        string migratorConnectionString,
        string tenantRoleConnectionString,
        string systemRoleConnectionString
    )
    {
        _fixture = fixture;
        DatabaseName = databaseName;
        AdminConnectionString = adminConnectionString;
        MigratorConnectionString = migratorConnectionString;
        TenantRoleConnectionString = tenantRoleConnectionString;
        SystemRoleConnectionString = systemRoleConnectionString;
    }

    public string DatabaseName { get; }

    public string AdminConnectionString { get; }

    public string MigratorConnectionString { get; }

    public string TenantRoleConnectionString { get; }

    public string SystemRoleConnectionString { get; }

    public async Task<Respawner> CreateRespawnerAsync(
        string[]? schemasToInclude = null,
        CancellationToken cancellationToken = default
    )
    {
        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync(cancellationToken);

        return await Respawner.CreateAsync(
            connection,
            new RespawnerOptions
            {
                DbAdapter = DbAdapter.Postgres,
                SchemasToInclude = schemasToInclude ?? ["public"],
            }
        );
    }

    public async Task ResetAsync(Respawner respawner, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(respawner);

        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync(cancellationToken);

        await respawner.ResetAsync(connection);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        ClearPool(AdminConnectionString);
        ClearPool(MigratorConnectionString);
        ClearPool(TenantRoleConnectionString);
        ClearPool(SystemRoleConnectionString);

        await _fixture.DropDatabaseAsync(DatabaseName);
    }

    private static void ClearPool(string connectionString)
    {
        using var connection = new NpgsqlConnection(connectionString);
        NpgsqlConnection.ClearPool(connection);
    }
}
