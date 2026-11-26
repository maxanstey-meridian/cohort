using Npgsql;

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

    public Task GrantSchemaPrivilegesAsync(
        string schema,
        CancellationToken cancellationToken = default
    ) => _fixture.GrantSchemaPrivilegesAsync(DatabaseName, schema, cancellationToken);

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
