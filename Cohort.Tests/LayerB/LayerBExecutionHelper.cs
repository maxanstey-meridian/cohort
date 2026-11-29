using Cohort.Application;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;

namespace Cohort.Tests.LayerB;

public abstract class LayerBTemplateFixture(PostgresContainerFixture postgres) : IAsyncLifetime
{
    public string TemplateName { get; private set; } = string.Empty;

    protected abstract string TemplateDdl { get; }

    protected virtual string SchemaName => "public";

    protected abstract IReadOnlyList<(string TableName, Guid EntityId)> GuardedTables { get; }

    public async Task InitializeAsync()
    {
        TemplateName = await LayerBExecutionHelper.CreateTemplateDatabaseAsync(
            postgres,
            TemplateDdl,
            GuardedTables,
            SchemaName
        );
    }

    public Task<TestPostgresDatabase> CreateDatabaseAsync(
        CancellationToken cancellationToken = default
    ) => postgres.CreateDatabaseAsync(TemplateName, cancellationToken);

    public Task DisposeAsync() => Task.CompletedTask;
}

public static class LayerBExecutionHelper
{
    public static Task<string> CreateTemplateDatabaseAsync(
        PostgresContainerFixture postgres,
        string ddl,
        IReadOnlyList<(string TableName, Guid EntityId)> guardedTables,
        string schema = "public",
        CancellationToken cancellationToken = default
    ) =>
        postgres.CreateTemplateDatabaseAsync(
            async connection =>
            {
                await using var command = new NpgsqlCommand(ddl, connection);
                await command.ExecuteNonQueryAsync(cancellationToken);

                var migrationBuilder = new MigrationBuilder(
                    CohortMigrationTestHelper.NpgsqlProviderName
                );
                migrationBuilder.CreateCohortHoldGuard(schema);
                foreach (var (tableName, entityId) in guardedTables)
                {
                    migrationBuilder.GuardHeldRows(
                        tableName,
                        entityId,
                        schema: schema,
                        cohortSchema: schema
                    );
                }

                await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
                    connection,
                    migrationBuilder.Operations,
                    cancellationToken
                );
            },
            cancellationToken
        );

    public static ServiceProvider BuildServiceProvider<TDbContext>(
        string connectionString,
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureCohort,
        DateTimeOffset? fakeNow = null,
        Action<IServiceCollection>? configureServices = null
    )
        where TDbContext : DbContext
    {
        var services = new ServiceCollection();
        if (fakeNow is { } now)
        {
            services.AddSingleton<TimeProvider>(new FakeTimeProvider(now));
        }

        services.AddSingleton(ruleProvider);
        configureServices?.Invoke(services);
        services.AddDbContext<TDbContext>(options => options.UseNpgsql(connectionString));
        services.AddCohort<TDbContext>(configureCohort);
        return services.BuildServiceProvider();
    }

    public static async Task RunScenarioAsync<TDbContext>(
        LayerBTemplateFixture fixture,
        Func<TestPostgresDatabase, ServiceProvider> buildServiceProvider,
        Action<TDbContext> seed,
        Func<TestPostgresDatabase, IServiceProvider, Task> actAndJudgeAsync,
        CancellationToken cancellationToken = default
    )
        where TDbContext : DbContext
    {
        await using var db = await fixture.CreateDatabaseAsync(cancellationToken);
        await using var provider = buildServiceProvider(db);

        await using (var seedScope = provider.CreateAsyncScope())
        {
            var seedDb = seedScope.ServiceProvider.GetRequiredService<TDbContext>();
            seed(seedDb);
            await seedDb.SaveChangesAsync(cancellationToken);
        }

        await using var actScope = provider.CreateAsyncScope();
        await actAndJudgeAsync(db, actScope.ServiceProvider);
    }

    public static async Task RunScenarioAsync<TDbContext, TState>(
        LayerBTemplateFixture fixture,
        Func<TestPostgresDatabase, ServiceProvider> buildServiceProvider,
        Func<TDbContext, Task<TState>> seedAsync,
        Func<TestPostgresDatabase, IServiceProvider, TState, Task> actAndJudgeAsync,
        CancellationToken cancellationToken = default
    )
        where TDbContext : DbContext
    {
        await using var db = await fixture.CreateDatabaseAsync(cancellationToken);
        await using var provider = buildServiceProvider(db);

        TState state;
        await using (var seedScope = provider.CreateAsyncScope())
        {
            var seedDb = seedScope.ServiceProvider.GetRequiredService<TDbContext>();
            state = await seedAsync(seedDb);
        }

        await using var actScope = provider.CreateAsyncScope();
        await actAndJudgeAsync(db, actScope.ServiceProvider, state);
    }

    public static void EnsureNoEntityFailures(IReadOnlyList<string> entityFailures, string context)
    {
        if (entityFailures.Count > 0)
        {
            throw new InvalidOperationException(
                $"{context}: unexpected entity failures: {string.Join("; ", entityFailures)}"
            );
        }
    }

    public static void EnsureJudgeMatch(JudgeResult result, string context)
    {
        if (!result.IsMatch)
        {
            throw new InvalidOperationException($"{context}: {result.FormatDiagnostics()}");
        }
    }
}
