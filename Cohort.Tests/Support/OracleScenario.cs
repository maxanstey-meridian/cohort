using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Tests.Support;

public static class OracleScenario
{
    public static async Task<OracleScenario<TContext>> CreateAsync<TContext>(
        PostgresContainerFixture fixture,
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Func<TContext, Task>? seedAsync = null,
        Func<TestPostgresDatabase, Task>? prepareDatabaseAsync = null,
        Func<TestPostgresDatabase, Task>? adjustSchemaAsync = null,
        Action<IServiceCollection>? extraRegistrations = null,
        Func<string, string>? connectionStringTransform = null,
        CancellationToken cancellationToken = default
    )
        where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(fixture);
        ArgumentNullException.ThrowIfNull(ruleProvider);
        ArgumentNullException.ThrowIfNull(configureOptions);

        var database = await fixture.CreateDatabaseAsync(cancellationToken: cancellationToken);
        ServiceProvider? provider = null;
        AsyncServiceScope? scope = null;
        try
        {
            if (prepareDatabaseAsync is not null)
            {
                await prepareDatabaseAsync(database);
            }

            var services = new ServiceCollection();
            var connectionString = connectionStringTransform?.Invoke(
                database.MigratorConnectionString
            ) ?? database.MigratorConnectionString;

            services.AddDbContext<TContext>(options => options.UseNpgsql(connectionString));
            services.AddCohort<TContext>(configureOptions);
            services.AddSingleton(ruleProvider);
            extraRegistrations?.Invoke(services);

            provider = services.BuildServiceProvider();
            scope = provider.CreateAsyncScope();
            var context = scope.Value.ServiceProvider.GetRequiredService<TContext>();
            await context.Database.EnsureCreatedAsync(cancellationToken);

            if (adjustSchemaAsync is not null)
            {
                await adjustSchemaAsync(database);
            }

            if (seedAsync is not null)
            {
                await seedAsync(context);
            }

            return new OracleScenario<TContext>(database, provider, scope.Value, context);
        }
        catch
        {
            if (scope is { } createdScope)
            {
                await createdScope.DisposeAsync();
            }

            if (provider is not null)
            {
                await provider.DisposeAsync();
            }

            await database.DisposeAsync();
            throw;
        }
    }
}

public sealed class OracleScenario<TContext> : IAsyncDisposable
    where TContext : DbContext
{
    private readonly ServiceProvider _provider;

    public OracleScenario(
        TestPostgresDatabase database,
        ServiceProvider provider,
        AsyncServiceScope scope,
        TContext context
    )
    {
        ArgumentNullException.ThrowIfNull(database);
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(context);

        Database = database;
        _provider = provider;
        Scope = scope;
        Context = context;
        Judge = new TablePostStateJudge(database.AdminConnectionString);
        LedgerJudge = new LedgerJudge(database.AdminConnectionString);
        HoldJudge = new HoldAndSqlStateJudge(database.AdminConnectionString);
    }

    public TestPostgresDatabase Database { get; }

    public AsyncServiceScope Scope { get; }

    public TContext Context { get; }

    public TablePostStateJudge Judge { get; }

    public LedgerJudge LedgerJudge { get; }

    public HoldAndSqlStateJudge HoldJudge { get; }

    public IRetentionSweep Sweep => Scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

    public IRetentionHolds Holds => Scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

    public IRetentionErasure Erasure =>
        Scope.ServiceProvider.GetRequiredService<IRetentionErasure>();

    public IHostDeleteGuard Guard => Scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>();

    public Task<RetentionSweepResult> SweepAsync(
        RetentionSweepRequest request,
        CancellationToken cancellationToken = default
    ) => Sweep.ExecuteAsync(request, cancellationToken);

    public Task<PlaceHoldOutcome> PlaceHoldAsync(
        RetainedRow row,
        string reason,
        Guid? holdId = null,
        DateTimeOffset? expiresAt = null,
        CancellationToken cancellationToken = default
    ) =>
        Holds.PlaceAsync(
            new PlaceHoldRequest(holdId ?? Guid.NewGuid(), row, reason, expiresAt),
            cancellationToken
        );

    public async ValueTask DisposeAsync()
    {
        await Scope.DisposeAsync();
        await _provider.DisposeAsync();
        await Database.DisposeAsync();
    }
}
