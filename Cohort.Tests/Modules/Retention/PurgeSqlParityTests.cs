using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Retention.Domain;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class PurgeSqlParityTests(PostgresContainerFixture fixture)
{
    private static readonly Guid _timestampEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _dateOnlyEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _tenantedEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000004"
    );

    [Fact]
    public async Task Purge_sql_matches_RetirementDecision_Evaluate_across_london_dst_legal_min_holds_and_batches()
    {
        // 2025-03-31T23:30:00Z is 2025-04-01T00:30:00+01:00 (BST) in Europe/London.
        // Period = 1 month -> 2025-03-01T00:30:00Z (GMT).
        // LegalMin = 35 days -> 2025-02-25T00:30:00Z (GMT), which governs as effective cutoff.
        var asOf = new DateTimeOffset(2025, 3, 31, 23, 30, 0, TimeSpan.Zero);
        var london = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        var rule = new RetentionRule(
            RetentionPeriod.FromMonths(1),
            RetentionStrategy.Purge,
            RetentionPeriod.FromDays(35)
        );
        var clock = new FixedTimeProvider(asOf);

        var rows = new (int Id, DateTimeOffset? Anchor, HoldKind Hold)[]
        {
            // Place two consecutive held rows first to verify keyset pagination advances past an
            // all-held batch (BatchSize = 2) without looping or double-counting.
            (
                1,
                new DateTimeOffset(2025, 1, 10, 0, 0, 0, TimeSpan.Zero),
                HoldKind.ActiveIndefinite
            ),
            (2, new DateTimeOffset(2025, 1, 15, 0, 0, 0, TimeSpan.Zero), HoldKind.ActiveFuture),
            (3, new DateTimeOffset(2025, 2, 1, 0, 0, 0, TimeSpan.Zero), HoldKind.None),
            // Exact effective cutoff boundary (inclusive -> Retire).
            (4, new DateTimeOffset(2025, 2, 25, 0, 30, 0, TimeSpan.Zero), HoldKind.None),
            // 1 second after LegalMin cutoff, still before 1-month period cutoff -> WithinLegalMin.
            (5, new DateTimeOffset(2025, 2, 25, 0, 30, 1, TimeSpan.Zero), HoldKind.None),
            // After period cutoff -> NotDue.
            (6, new DateTimeOffset(2025, 3, 1, 0, 30, 1, TimeSpan.Zero), HoldKind.None),
            // NULL anchor -> NullAnchor.
            (7, null, HoldKind.None),
            // Expired hold (expires_at <= asOf and in the past) -> Retire.
            (8, new DateTimeOffset(2025, 1, 20, 0, 0, 0, TimeSpan.Zero), HoldKind.Expired),
            // Removed hold -> Retire.
            (9, new DateTimeOffset(2025, 1, 25, 0, 0, 0, TimeSpan.Zero), HoldKind.Removed),
        };

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", null),
                ("parity-uns", null)
            ),
            options => options.SingleTenant().TimeZone("Europe/London").BatchSize(2),
            clock: clock
        );

        host.Context.Set<TimestampParityRow>()
            .AddRange(rows.Select(r => new TimestampParityRow { Id = r.Id, Anchor = r.Anchor }));
        await host.Context.SaveChangesAsync();

        await PlaceHoldsForRowsAsync(host.Holds, _timestampEntityId, rows, asOf);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var expectedById = rows.ToDictionary(
            r => r.Id,
            r => RetirementDecision.Evaluate(r.Anchor, asOf, rule, IsHoldActive(r.Hold), london)
        );

        var remainingIds = await ReadRemainingIdsAsync(
            host.Database.AdminConnectionString,
            "public",
            "parity_timestamp_rows"
        );

        var expectedRetiredIds = expectedById
            .Where(kv => kv.Value == RetirementOutcome.Retire)
            .Select(kv => kv.Key)
            .Order()
            .ToList();
        var expectedRemainingIds = expectedById
            .Where(kv => kv.Value != RetirementOutcome.Retire)
            .Select(kv => kv.Key)
            .Order()
            .ToList();

        remainingIds.Should().Equal(expectedRemainingIds);

        var expectedAffected = expectedById.Values.Count(o => o == RetirementOutcome.Retire);
        var expectedHeld = expectedById.Values.Count(o => o == RetirementOutcome.Held);
        var expectedNullAnchor = expectedById.Values.Count(o => o == RetirementOutcome.NullAnchor);
        var expectedRetained = expectedById.Values.Count(o =>
            o is RetirementOutcome.NotDue or RetirementOutcome.WithinLegalMin
        );

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TimestampParityRow))
            .Subject;
        count.Affected.Should().Be(expectedAffected);
        count.HeldCount.Should().Be(expectedHeld);
        count.NullAnchorCount.Should().Be(expectedNullAnchor);
        count.RetainedCount.Should().Be(expectedRetained);
        count.SkippedCount.Should().Be(0);
        count.DeferredCount.Should().Be(0);
        count.BlockedCount.Should().Be(0);

        // Two entities had null rules.
        result.EntityFailures.Should().HaveCount(2);

        var ledgerJudge = new LedgerJudge(host.Database.AdminConnectionString);
        var judgement = await ledgerJudge.VerifyRunAsync(
            "public",
            new ExpectedRetentionRun(
                result.SweepId,
                TenantId: null,
                "sweep",
                "completed",
                RequireCompletedAt: true,
                [
                    new ExpectedEntitySummary(
                        _timestampEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-ts",
                        "purge",
                        Affected: expectedAffected,
                        Held: expectedHeld,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: expectedNullAnchor,
                        ExpectedRecordKeys: expectedRetiredIds
                            .Select(id => id.ToString(CultureInfo.InvariantCulture))
                            .ToList()
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    [Fact]
    public async Task Purge_sql_matches_RetirementDecision_EvaluateDate_for_DateOnly_anchors()
    {
        var asOf = new DateTimeOffset(2025, 3, 31, 23, 30, 0, TimeSpan.Zero);
        var london = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        // In Europe/London, asOf is 2025-04-01. Period = 1m -> 2025-03-01.
        // LegalMin = 40d -> 2025-02-20.
        var rule = new RetentionRule(
            RetentionPeriod.FromMonths(1),
            RetentionStrategy.Purge,
            RetentionPeriod.FromDays(40)
        );

        var rows = new (int Id, DateOnly? Anchor, HoldKind Hold)[]
        {
            (1, new DateOnly(2025, 1, 15), HoldKind.None),
            (2, new DateOnly(2025, 2, 20), HoldKind.None), // exact inclusive effective cutoff date
            (3, new DateOnly(2025, 2, 21), HoldKind.None), // WithinLegalMin
            (4, new DateOnly(2025, 3, 2), HoldKind.None), // NotDue
            (5, null, HoldKind.None), // NullAnchor
            (6, new DateOnly(2025, 1, 10), HoldKind.ActiveIndefinite), // Held
            (7, new DateOnly(2025, 1, 11), HoldKind.Expired), // Retire
            (8, new DateOnly(2025, 1, 12), HoldKind.Removed), // Retire
        };

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", null),
                ("parity-date", rule),
                ("parity-uns", null)
            ),
            options => options.SingleTenant().TimeZone("Europe/London").BatchSize(3)
        );

        host.Context.Set<DateOnlyParityRow>()
            .AddRange(rows.Select(r => new DateOnlyParityRow { Id = r.Id, Anchor = r.Anchor }));
        await host.Context.SaveChangesAsync();

        await PlaceHoldsForRowsAsync(host.Holds, _dateOnlyEntityId, rows, asOf);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var expectedById = rows.ToDictionary(
            r => r.Id,
            r => RetirementDecision.EvaluateDate(r.Anchor, asOf, rule, IsHoldActive(r.Hold), london)
        );

        var remainingIds = await ReadRemainingIdsAsync(
            host.Database.AdminConnectionString,
            "public",
            "parity_dateonly_rows"
        );
        remainingIds
            .Should()
            .Equal(
                expectedById
                    .Where(kv => kv.Value != RetirementOutcome.Retire)
                    .Select(kv => kv.Key)
                    .Order()
            );

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(DateOnlyParityRow))
            .Subject;
        count.Affected.Should().Be(expectedById.Values.Count(o => o == RetirementOutcome.Retire));
        count.HeldCount.Should().Be(expectedById.Values.Count(o => o == RetirementOutcome.Held));
        count
            .NullAnchorCount.Should()
            .Be(expectedById.Values.Count(o => o == RetirementOutcome.NullAnchor));
        count
            .RetainedCount.Should()
            .Be(
                expectedById.Values.Count(o =>
                    o is RetirementOutcome.NotDue or RetirementOutcome.WithinLegalMin
                )
            );
    }

    [Fact]
    public async Task Purge_handles_timestamp_without_time_zone_DateTime_anchors()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 12, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", null),
                ("parity-date", null),
                ("parity-uns", rule)
            ),
            options => options.SingleTenant()
        );

        host.Context.Set<UnspecifiedTimestampParityRow>()
            .AddRange([
                new UnspecifiedTimestampParityRow
                {
                    Id = 1,
                    Anchor = new DateTime(2025, 6, 20, 12, 0, 0, DateTimeKind.Unspecified),
                },
                new UnspecifiedTimestampParityRow
                {
                    Id = 2,
                    Anchor = new DateTime(2025, 6, 20, 12, 0, 1, DateTimeKind.Unspecified),
                },
                new UnspecifiedTimestampParityRow { Id = 3, Anchor = null },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var remainingIds = await ReadRemainingIdsAsync(
            host.Database.AdminConnectionString,
            "public",
            "parity_unspecified_ts_rows"
        );
        remainingIds.Should().Equal(2, 3);

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(UnspecifiedTimestampParityRow))
            .Subject;
        count.Affected.Should().Be(1);
        count.RetainedCount.Should().Be(1);
        count.NullAnchorCount.Should().Be(1);
    }

    [Fact]
    public async Task Multi_tenant_sweep_scopes_tenanted_and_tenantless_passes_and_execution_contexts()
    {
        var tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var tenantB = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var due = asOf.AddDays(-20);
        var notDue = asOf.AddDays(-5);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);
        var recordingScope = new RecordingExecutionScope();

        await using var host = await CreateHostAsync<MultiTenantParityDbContext>(
            new StaticRuleProvider(("mt-tenanted", rule), ("mt-tenantless", rule)),
            options => options.MultiTenant("TenantId"),
            executionScope: recordingScope
        );

        host.Context.Set<MultiTenantItem>()
            .AddRange([
                new MultiTenantItem
                {
                    Id = 1,
                    TenantId = tenantA,
                    Anchor = due,
                },
                new MultiTenantItem
                {
                    Id = 2,
                    TenantId = tenantA,
                    Anchor = notDue,
                },
                new MultiTenantItem
                {
                    Id = 3,
                    TenantId = tenantB,
                    Anchor = due,
                },
            ]);
        host.Context.Set<TenantlessAuditItem>()
            .AddRange([
                new TenantlessAuditItem { Id = 10, Anchor = due },
                new TenantlessAuditItem { Id = 11, Anchor = notDue },
            ]);
        await host.Context.SaveChangesAsync();

        // 1. Tenanted pass sweeps only tenantA's tenanted rows, leaving tenantB and tenantless
        //    intact.
        var tenantedResult = await host.Sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(tenantA), asOf)
        );

        recordingScope.Contexts.Should().Contain(new RetentionExecutionContext.Tenant(tenantA));
        tenantedResult
            .Counts.Should()
            .ContainSingle(c =>
                c.EntityType == typeof(MultiTenantItem)
                && c.TenantId == tenantA
                && c.Affected == 1
                && c.RetainedCount == 1
            );

        (await ReadRemainingIdsAsync(host.Database.AdminConnectionString, "public", "mt_items"))
            .Should()
            .Equal(2, 3);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "mt_tenantless_audit"
            )
        )
            .Should()
            .Equal(10, 11);

        var ledgerJudge = new LedgerJudge(host.Database.AdminConnectionString);
        var tenantedJudgement = await ledgerJudge.VerifyRunAsync(
            "public",
            new ExpectedRetentionRun(
                tenantedResult.SweepId,
                TenantId: tenantA.ToString("D", CultureInfo.InvariantCulture),
                "sweep",
                "completed",
                RequireCompletedAt: true,
                [
                    new ExpectedEntitySummary(
                        _tenantedEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "mt-tenanted",
                        "purge",
                        Affected: 1,
                        ExpectedRecordKeys: ["1"]
                    ),
                ]
            )
        );
        tenantedJudgement.IsMatch.Should().BeTrue(tenantedJudgement.FormatDiagnostics());

        // 2. Untenanted pass in MultiTenant mode sweeps only tenantless entities.
        var untenantedResult = await host.Sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(asOf)
        );

        recordingScope
            .Contexts.Should()
            .Contain(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));
        untenantedResult
            .Counts.Should()
            .ContainSingle(c =>
                c.EntityType == typeof(TenantlessAuditItem)
                && c.TenantId == null
                && c.Affected == 1
                && c.RetainedCount == 1
            );

        (await ReadRemainingIdsAsync(host.Database.AdminConnectionString, "public", "mt_items"))
            .Should()
            .Equal(2, 3);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "mt_tenantless_audit"
            )
        )
            .Should()
            .Equal(11);
    }

    [Fact]
    public async Task Sweep_validates_request_tenancy_and_missing_rule_provider()
    {
        var tenantId = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");

        // Tenanted request in SingleTenant mode -> InvalidOperationException.
        await using (
            var singleHost = await CreateHostAsync<ParityDbContext>(
                new StaticRuleProvider(),
                options => options.SingleTenant()
            )
        )
        {
            var act = () =>
                singleHost.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(tenantId))
                );
            await act.Should().ThrowAsync<InvalidOperationException>();
        }

        // Tenanted request with Guid.Empty in MultiTenant mode -> ArgumentException.
        await using (
            var multiHost = await CreateHostAsync<MultiTenantParityDbContext>(
                new StaticRuleProvider(),
                options => options.MultiTenant("TenantId")
            )
        )
        {
            var act = () =>
                multiHost.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(Guid.Empty))
                );
            await act.Should().ThrowAsync<ArgumentException>();
        }

        // Missing IRetentionRuleProvider: DI resolves IRetentionSweep cleanly, and ExecuteAsync
        // throws InvalidOperationException.
        await using (
            var noProviderHost = await CreateHostAsync<ParityDbContext>(
                ruleProvider: null,
                options => options.SingleTenant()
            )
        )
        {
            var act = () => noProviderHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
            await act.Should().ThrowAsync<InvalidOperationException>();
        }
    }

    [Theory]
    [InlineData(RetentionStrategy.SoftDelete)]
    [InlineData(RetentionStrategy.Anonymise)]
    public async Task Deferred_strategies_throw_NotImplementedException_for_sweep_strategies_slice(
        RetentionStrategy strategy
    )
    {
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), strategy);
        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(("parity-ts", rule)),
            options => options.SingleTenant()
        );

        var act = () => host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
        await act.Should().ThrowAsync<NotImplementedException>().WithMessage("*sweep-strategies*");
    }

    [Fact]
    public async Task Non_plain_TPH_mapping_throws_NotImplementedException_for_sweep_purge_slice()
    {
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);
        await using var host = await CreateHostAsync<TphParityDbContext>(
            new StaticRuleProvider(("parity-tph", rule)),
            options => options.SingleTenant()
        );

        var act = () => host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
        await act.Should().ThrowAsync<NotImplementedException>().WithMessage("*sweep-purge*");
    }

    [Fact]
    public async Task Partitioned_table_and_incoming_fk_table_throw_NotImplementedException_before_creating_run()
    {
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        // 1. Declaratively partitioned table -> sweep-purge NotImplementedException, 0 runs
        //    created.
        await using (
            var partHost = await CreateHostAsync<PartitionedParityDbContext>(
                new StaticRuleProvider(("parity-part", rule)),
                options => options.SingleTenant()
            )
        )
        {
            await ExecuteSqlAsync(
                partHost.Database.AdminConnectionString,
                """
                DROP TABLE public.parity_partitioned_rows;
                CREATE TABLE public.parity_partitioned_rows (
                    "Id" integer NOT NULL,
                    "Anchor" timestamptz NOT NULL,
                    PRIMARY KEY ("Id", "Anchor")
                ) PARTITION BY RANGE ("Anchor");
                CREATE TABLE public.parity_partitioned_rows_2025
                    PARTITION OF public.parity_partitioned_rows
                    FOR VALUES FROM ('2025-01-01T00:00:00Z') TO ('2026-01-01T00:00:00Z');
                """
            );

            var act = () => partHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
            await act.Should().ThrowAsync<NotImplementedException>().WithMessage("*sweep-purge*");

            (await CountRunRowsAsync(partHost.Database.AdminConnectionString)).Should().Be(0);
        }

        // 2. Table with incoming pg_constraint FK -> fk-graph NotImplementedException, 0 runs
        //    created.
        await using (
            var fkHost = await CreateHostAsync<IncomingFkParityDbContext>(
                new StaticRuleProvider(("parity-fk-parent", rule)),
                options => options.SingleTenant()
            )
        )
        {
            var act = () => fkHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
            await act.Should().ThrowAsync<NotImplementedException>().WithMessage("*fk-graph*");

            (await CountRunRowsAsync(fkHost.Database.AdminConnectionString)).Should().Be(0);
        }
    }

    private static bool IsHoldActive(HoldKind hold) =>
        hold is HoldKind.ActiveIndefinite or HoldKind.ActiveFuture;

    private static async Task PlaceHoldsForRowsAsync<TAnchor>(
        IRetentionHolds holds,
        Guid entityId,
        (int Id, TAnchor Anchor, HoldKind Hold)[] rows,
        DateTimeOffset asOf
    )
    {
        foreach (var (id, _, hold) in rows)
        {
            switch (hold)
            {
                case HoldKind.None:
                    break;
                case HoldKind.ActiveIndefinite:
                    (
                        await holds.PlaceAsync(
                            new PlaceHoldRequest(
                                Guid.NewGuid(),
                                RetainedRow.ForKey(entityId, null, id),
                                "active indefinite"
                            )
                        )
                    )
                        .Should()
                        .Be(PlaceHoldOutcome.Placed);
                    break;
                case HoldKind.ActiveFuture:
                    (
                        await holds.PlaceAsync(
                            new PlaceHoldRequest(
                                Guid.NewGuid(),
                                RetainedRow.ForKey(entityId, null, id),
                                "active future",
                                DateTimeOffset.UtcNow.AddDays(30)
                            )
                        )
                    )
                        .Should()
                        .Be(PlaceHoldOutcome.Placed);
                    break;
                case HoldKind.Expired:
                    (
                        await holds.PlaceAsync(
                            new PlaceHoldRequest(
                                Guid.NewGuid(),
                                RetainedRow.ForKey(entityId, null, id),
                                "expired",
                                asOf.AddMinutes(-1)
                            )
                        )
                    )
                        .Should()
                        .Be(PlaceHoldOutcome.Placed);
                    break;
                case HoldKind.Removed:
                    var holdId = Guid.NewGuid();
                    (
                        await holds.PlaceAsync(
                            new PlaceHoldRequest(
                                holdId,
                                RetainedRow.ForKey(entityId, null, id),
                                "removed"
                            )
                        )
                    )
                        .Should()
                        .Be(PlaceHoldOutcome.Placed);
                    await holds.RemoveAsync(holdId);
                    break;
            }
        }
    }

    private async Task<ParityTestHost<TContext>> CreateHostAsync<TContext>(
        IRetentionRuleProvider? ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        TimeProvider? clock = null,
        IRetentionExecutionScope? executionScope = null
    )
        where TContext : DbContext
    {
        var database = await fixture.CreateDatabaseAsync();
        var services = new ServiceCollection();
        services.AddDbContext<TContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        if (clock is not null)
        {
            services.AddSingleton(clock);
        }

        if (executionScope is not null)
        {
            services.AddSingleton(executionScope);
        }

        if (ruleProvider is not null)
        {
            services.AddSingleton(ruleProvider);
        }

        services.AddCohort<TContext>(configureOptions);

        var provider = services.BuildServiceProvider();
        var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TContext>();
        await context.Database.EnsureCreatedAsync();

        return new ParityTestHost<TContext>(database, provider, scope, context);
    }

    private static async Task<List<int>> ReadRemainingIdsAsync(
        string connectionString,
        string schema,
        string table
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"SELECT \"Id\" FROM \"{schema}\".\"{table}\" ORDER BY \"Id\" ASC;",
            conn
        );
        var ids = new List<int>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }

    private static async Task<long> CountRunRowsAsync(string connectionString)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT COUNT(*) FROM public.retention_runs;",
            conn
        );
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private enum HoldKind
    {
        None,
        ActiveIndefinite,
        ActiveFuture,
        Expired,
        Removed,
    }

    private sealed class ParityTestHost<TContext>(
        TestPostgresDatabase database,
        ServiceProvider provider,
        AsyncServiceScope scope,
        TContext context
    ) : IAsyncDisposable
        where TContext : DbContext
    {
        public TestPostgresDatabase Database { get; } = database;

        public TContext Context { get; } = context;

        public IRetentionSweep Sweep => scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        public IRetentionHolds Holds => scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await provider.DisposeAsync();
            await Database.DisposeAsync();
        }
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class StaticRuleProvider(params (string Category, RetentionRule? Rule)[] rules)
        : IRetentionRuleProvider
    {
        private readonly Dictionary<string, RetentionRule?> _rules = rules.ToDictionary(
            r => r.Category,
            r => r.Rule,
            StringComparer.Ordinal
        );

        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        ) => Task.FromResult(_rules.GetValueOrDefault(context.Category));
    }

    private sealed class RecordingExecutionScope : IRetentionExecutionScope
    {
        public List<RetentionExecutionContext> Contexts { get; } = [];

        public Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> action,
            CancellationToken cancellationToken = default
        )
        {
            Contexts.Add(context);
            return action();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000001")]
    [Retain("parity-ts", "Anchor")]
    private sealed class TimestampParityRow
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000002")]
    [Retain("parity-date", "Anchor")]
    private sealed class DateOnlyParityRow
    {
        public int Id { get; set; }

        public DateOnly? Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000003")]
    [Retain("parity-uns", "Anchor")]
    private sealed class UnspecifiedTimestampParityRow
    {
        public int Id { get; set; }

        public DateTime? Anchor { get; set; }
    }

    private sealed class ParityDbContext(DbContextOptions<ParityDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TimestampParityRow>(entity =>
            {
                entity.ToTable("parity_timestamp_rows");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<DateOnlyParityRow>(entity =>
            {
                entity.ToTable("parity_dateonly_rows");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<UnspecifiedTimestampParityRow>(entity =>
            {
                entity.ToTable("parity_unspecified_ts_rows");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Anchor).HasColumnType("timestamp without time zone");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000004")]
    [Retain("mt-tenanted", "Anchor")]
    private sealed class MultiTenantItem
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000005")]
    [Retain("mt-tenantless", "Anchor")]
    [RetentionTenantless]
    private sealed class TenantlessAuditItem
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MultiTenantParityDbContext(
        DbContextOptions<MultiTenantParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<MultiTenantItem>(entity =>
            {
                entity.ToTable("mt_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TenantlessAuditItem>(entity =>
            {
                entity.ToTable("mt_tenantless_audit");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000006")]
    [Retain("parity-tph", "Anchor")]
    private abstract class TphParityBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TphParityDerived : TphParityBase
    {
        public string Tag { get; set; } = string.Empty;
    }

    private sealed class TphParityDbContext(DbContextOptions<TphParityDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphParityBase>(entity =>
            {
                entity.ToTable("parity_tph_rows");
                entity.HasDiscriminator<string>("Kind").HasValue<TphParityDerived>("derived");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000007")]
    [Retain("parity-fk-parent", "Anchor")]
    private sealed class FkParentRow
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkChildRow
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public FkParentRow Parent { get; set; } = null!;
    }

    private sealed class IncomingFkParityDbContext(
        DbContextOptions<IncomingFkParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkParentRow>(entity =>
            {
                entity.ToTable("parity_fk_parents");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<FkChildRow>(entity =>
            {
                entity.ToTable("parity_fk_children");
                entity.HasKey(e => e.Id);
                entity.HasOne(c => c.Parent).WithMany().HasForeignKey(c => c.ParentId);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000008")]
    [Retain("parity-part", "Anchor")]
    private sealed class PartitionedParityRow
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class PartitionedParityDbContext(
        DbContextOptions<PartitionedParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PartitionedParityRow>(entity =>
            {
                entity.ToTable("parity_partitioned_rows");
                entity.HasKey(e => new { e.Id, e.Anchor });
            });
            modelBuilder.ConfigureCohortTables();
        }
    }
}
