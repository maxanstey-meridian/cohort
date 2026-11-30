using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Hosting;

[Collection(PostgresCollection.Name)]
public sealed class CohortRetentionWorkerPostgresTests(PostgresContainerFixture fixture)
{
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(15);
    private static readonly DateTimeOffset _startUtc = new(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = new(2026, 5, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _notDueAnchor = new(2026, 6, 10, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Concurrent_workers_retire_due_rows_exactly_once_via_skip_locked_without_distributed_lock_or_errors()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await using (var seedProvider = BuildSeedProvider(database.MigratorConnectionString))
        await using (var seedScope = seedProvider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<WorkerConcurrentDbContext>();
            await db.Database.EnsureCreatedAsync();

            for (var id = 1; id <= 6; id++)
            {
                db.Rows.Add(new WorkerConcurrentRow { Id = id, Anchor = _dueAnchor });
            }

            db.Rows.Add(new WorkerConcurrentRow { Id = 7, Anchor = _notDueAnchor });
            await db.SaveChangesAsync();
        }

        var barrier = new TwoPodStepBarrier();
        var clock1 = new ObservableFakeTimeProvider(_startUtc);
        var clock2 = new ObservableFakeTimeProvider(_startUtc);
        var logger1 = new CapturingLogger<CohortRetentionWorker>();
        var logger2 = new CapturingLogger<CohortRetentionWorker>();

        await using var provider1 = BuildWorkerProvider(
            database.MigratorConnectionString,
            clock1,
            logger1,
            batchSize: 2,
            stepSlot: new PodStepBarrierSlot(barrier, podId: 1)
        );
        await using var provider2 = BuildWorkerProvider(
            database.MigratorConnectionString,
            clock2,
            logger2,
            batchSize: 2,
            stepSlot: new PodStepBarrierSlot(barrier, podId: 2)
        );

        var worker1 = provider1.GetServices<IHostedService>().Single();
        var worker2 = provider2.GetServices<IHostedService>().Single();

        await worker1.StartAsync(CancellationToken.None);
        await worker2.StartAsync(CancellationToken.None);
        try
        {
            await Task.WhenAll(
                clock1.WaitForTimerRegistrationAsync(1, _timeout),
                clock2.WaitForTimerRegistrationAsync(1, _timeout)
            );

            // Tick 1: both pods wake at 03:00 UTC and overlap inside PostgreSQL transactions.
            clock1.Advance(TimeSpan.FromMinutes(6));
            clock2.Advance(TimeSpan.FromMinutes(6));

            await Task.WhenAll(
                clock1.WaitForTimerRegistrationAsync(2, _timeout),
                clock2.WaitForTimerRegistrationAsync(2, _timeout)
            );

            // Tick 2: idempotent rerun finds zero remaining due rows and produces zero errors.
            clock1.Advance(TimeSpan.FromHours(24));
            clock2.Advance(TimeSpan.FromHours(24));

            await Task.WhenAll(
                clock1.WaitForTimerRegistrationAsync(3, _timeout),
                clock2.WaitForTimerRegistrationAsync(3, _timeout)
            );
        }
        finally
        {
            barrier.Release();
            await worker1.StopAsync(CancellationToken.None);
            await worker2.StopAsync(CancellationToken.None);
        }

        logger1.Entries.Should().BeEmpty();
        logger2.Entries.Should().BeEmpty();

        await using var conn = new NpgsqlConnection(database.AdminConnectionString);
        await conn.OpenAsync();

        var remainingIds = await ReadRemainingIdsAsync(conn);
        remainingIds.Should().Equal(7);

        // Every due row (Ids 1..6) was retired exactly once across both concurrent workers.
        var totalRunRows = await ExecuteScalarInt64Async(
            conn,
            "SELECT COUNT(*) FROM public.retention_run_rows;"
        );
        var distinctRunRows = await ExecuteScalarInt64Async(
            conn,
            "SELECT COUNT(DISTINCT record_key) FROM public.retention_run_rows;"
        );
        totalRunRows.Should().Be(6);
        distinctRunRows.Should().Be(6);

        var runs = await ReadRunsAsync(conn);
        runs.Should().HaveCount(4);
        runs.Should().OnlyContain(r => r.Status == "completed" && r.CompletedAt != null);

        var affectedByRun = await ReadAffectedByRunAsync(conn);
        affectedByRun.Should().HaveCount(4);
        affectedByRun.Values.Sum().Should().Be(6);
        affectedByRun.Values.Count(a => a >= 2).Should().Be(2);
    }

    [Fact]
    public async Task Preexisting_abandoned_running_row_in_retention_runs_does_not_block_next_worker_tick_or_get_recovered()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await using (var seedProvider = BuildSeedProvider(database.MigratorConnectionString))
        await using (var seedScope = seedProvider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<WorkerConcurrentDbContext>();
            await db.Database.EnsureCreatedAsync();

            db.Rows.AddRange([
                new WorkerConcurrentRow { Id = 1, Anchor = _dueAnchor },
                new WorkerConcurrentRow { Id = 2, Anchor = _dueAnchor },
                new WorkerConcurrentRow { Id = 3, Anchor = _notDueAnchor },
            ]);
            await db.SaveChangesAsync();
        }

        var abandonedRunId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        var abandonedStartedAt = _startUtc.AddDays(-1);
        await using (var setupConn = new NpgsqlConnection(database.AdminConnectionString))
        {
            await setupConn.OpenAsync();
            await using var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO public.retention_runs
                    (run_id, tenant_id, run_kind, status, started_at, completed_at)
                VALUES
                    (@runId, NULL, 'sweep', 'running', @startedAt, NULL);
                """,
                setupConn
            );
            insertCmd.Parameters.AddWithValue("runId", abandonedRunId);
            insertCmd.Parameters.AddWithValue("startedAt", abandonedStartedAt.ToUniversalTime());
            await insertCmd.ExecuteNonQueryAsync();
        }

        var clock = new ObservableFakeTimeProvider(_startUtc);
        var logger = new CapturingLogger<CohortRetentionWorker>();

        await using var provider = BuildWorkerProvider(
            database.MigratorConnectionString,
            clock,
            logger,
            batchSize: 500,
            stepSlot: null
        );

        var worker = provider.GetServices<IHostedService>().Single();
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await clock.WaitForTimerRegistrationAsync(1, _timeout);
            clock.Advance(TimeSpan.FromMinutes(6));
            await clock.WaitForTimerRegistrationAsync(2, _timeout);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        logger.Entries.Should().BeEmpty();

        await using var conn = new NpgsqlConnection(database.AdminConnectionString);
        await conn.OpenAsync();

        var remainingIds = await ReadRemainingIdsAsync(conn);
        remainingIds.Should().Equal(3);

        var runs = await ReadRunsAsync(conn);
        runs.Should().HaveCount(2);

        var abandoned = runs.Should().ContainSingle(r => r.RunId == abandonedRunId).Subject;
        abandoned.Status.Should().Be("running");
        abandoned.CompletedAt.Should().BeNull();

        var completed = runs.Should().ContainSingle(r => r.RunId != abandonedRunId).Subject;
        completed.Status.Should().Be("completed");
        completed.CompletedAt.Should().NotBeNull();

        var affectedByRun = await ReadAffectedByRunAsync(conn);
        affectedByRun.Should().ContainKey(completed.RunId).WhoseValue.Should().Be(2);
        affectedByRun.Should().NotContainKey(abandonedRunId);

        var runRowsForCompleted = await ExecuteScalarInt64Async(
            conn,
            "SELECT COUNT(*) FROM public.retention_run_rows WHERE run_id = @runId;",
            ("runId", completed.RunId)
        );
        runRowsForCompleted.Should().Be(2);
    }

    private static ServiceProvider BuildSeedProvider(string connectionString)
    {
        var services = new ServiceCollection();
        services.AddDbContext<WorkerConcurrentDbContext>(b => b.UseNpgsql(connectionString));
        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildWorkerProvider(
        string connectionString,
        ObservableFakeTimeProvider clock,
        CapturingLogger<CohortRetentionWorker> logger,
        int batchSize,
        PodStepBarrierSlot? stepSlot
    )
    {
        var services = new ServiceCollection();
        services.AddDbContext<WorkerConcurrentDbContext>(b => b.UseNpgsql(connectionString));
        services.AddCohort<WorkerConcurrentDbContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC").BatchSize(batchSize)
        );
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddSingleton<IRetentionRuleProvider>(
            new StaticRuleProvider(
                (
                    "worker-concurrent",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            )
        );

        if (stepSlot is not null)
        {
            services.AddSingleton(stepSlot);
            services.AddRetirementStep<WorkerConcurrentRow, BarrierPurgeStep>();
        }

        services.AddCohortWorker();
        return services.BuildServiceProvider();
    }

    private static async Task<List<int>> ReadRemainingIdsAsync(NpgsqlConnection conn)
    {
        var ids = new List<int>();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT "Id"
            FROM public.it_worker_concurrent_rows
            ORDER BY "Id";
            """,
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }

    private static async Task<
        List<(Guid RunId, string Status, DateTimeOffset? CompletedAt)>
    > ReadRunsAsync(NpgsqlConnection conn)
    {
        var runs = new List<(Guid, string, DateTimeOffset?)>();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, status, completed_at
            FROM public.retention_runs
            ORDER BY started_at, run_id;
            """,
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var runId = reader.GetGuid(0);
            var status = reader.GetString(1);
            DateTimeOffset? completedAt = reader.IsDBNull(2)
                ? null
                : reader.GetFieldValue<DateTimeOffset>(2);
            runs.Add((runId, status, completedAt));
        }

        return runs;
    }

    private static async Task<Dictionary<Guid, long>> ReadAffectedByRunAsync(NpgsqlConnection conn)
    {
        var result = new Dictionary<Guid, long>();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, affected
            FROM public.retention_run_entity_summaries;
            """,
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            result[reader.GetGuid(0)] = reader.GetInt64(1);
        }

        return result;
    }

    private static async Task<long> ExecuteScalarInt64Async(
        NpgsqlConnection conn,
        string sql,
        params (string Name, object Value)[] parameters
    )
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var (name, value) in parameters)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        var result = await cmd.ExecuteScalarAsync();
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private sealed class TwoPodStepBarrier
    {
        private readonly TaskCompletionSource _pod1Entered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _pod2Entered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public async Task RendezvousAsync(int podId, CancellationToken cancellationToken)
        {
            if (podId == 1)
            {
                _pod1Entered.TrySetResult();
                await _pod2Entered.Task.WaitAsync(_timeout, cancellationToken);
            }
            else
            {
                _pod2Entered.TrySetResult();
                await _pod1Entered.Task.WaitAsync(_timeout, cancellationToken);
            }
        }

        public void Release()
        {
            _pod1Entered.TrySetResult();
            _pod2Entered.TrySetResult();
        }
    }

    private sealed class PodStepBarrierSlot(TwoPodStepBarrier barrier, int podId)
    {
        private int _entered;

        public Task MaybeRendezvousAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.CompareExchange(ref _entered, 1, 0) != 0)
            {
                return Task.CompletedTask;
            }

            return barrier.RendezvousAsync(podId, cancellationToken);
        }
    }

    private sealed class BarrierPurgeStep(PodStepBarrierSlot slot)
        : IRetentionStep<WorkerConcurrentRow>
    {
        public Task ExecuteAsync(
            WorkerConcurrentRow row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => slot.MaybeRendezvousAsync(cancellationToken);
    }

    private sealed record LogEntry(LogLevel Level, Exception? Exception, string Message);

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        private readonly object _gate = new();
        private readonly List<LogEntry> _entries = [];

        public IReadOnlyList<LogEntry> Entries
        {
            get
            {
                lock (_gate)
                {
                    return [.. _entries];
                }
            }
        }

        public IDisposable BeginScope<TState>(TState state)
            where TState : notnull => NullDisposable.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            lock (_gate)
            {
                _entries.Add(new LogEntry(logLevel, exception, formatter(state, exception)));
            }
        }

        private sealed class NullDisposable : IDisposable
        {
            public static readonly NullDisposable Instance = new();

            public void Dispose() { }
        }
    }

    [Retain("worker-concurrent", "Anchor")]
    [RetentionEntityId("d7000000-0000-0000-0000-000000000001")]
    private sealed class WorkerConcurrentRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class WorkerConcurrentDbContext(
        DbContextOptions<WorkerConcurrentDbContext> options
    ) : DbContext(options)
    {
        public DbSet<WorkerConcurrentRow> Rows => Set<WorkerConcurrentRow>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<WorkerConcurrentRow>(e =>
            {
                e.ToTable("it_worker_concurrent_rows", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
        }
    }
}
