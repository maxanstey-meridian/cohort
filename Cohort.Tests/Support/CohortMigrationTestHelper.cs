using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Cohort.Tests.Support;

public static class CohortMigrationTestHelper
{
    public const string NpgsqlProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";

    public static async Task ApplyMigrationOperationsAsync(
        TestPostgresDatabase database,
        IReadOnlyList<MigrationOperation> operations,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(database);
        ArgumentNullException.ThrowIfNull(operations);

        operations.Should().NotBeEmpty("the migration extension must append migration operations");

        var services = new ServiceCollection();
        services.AddDbContext<SqlGenerationDbContext>(options =>
            options.UseNpgsql(database.AdminConnectionString)
        );
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<SqlGenerationDbContext>();
        var commands = context.GetService<IMigrationsSqlGenerator>().Generate(operations);

        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync(cancellationToken);
        foreach (var command in commands)
        {
            await using var dbCommand = connection.CreateCommand();
            dbCommand.CommandText = command.CommandText;
            await dbCommand.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private sealed class SqlGenerationDbContext(DbContextOptions<SqlGenerationDbContext> options)
        : DbContext(options);
}
