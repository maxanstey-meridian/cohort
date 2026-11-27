using System.Data;
using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;
using Cohort.Modules.Retention.Infrastructure;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class PurgeSqlParityTests(
    PostgresContainerFixture fixture,
    PgbouncerContainerFixture pgbouncer
) : IClassFixture<PgbouncerContainerFixture>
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
    private static readonly Guid _partitionedEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000008"
    );
    private static readonly Guid _tpcBaseEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000010"
    );
    private static readonly Guid _tptBaseEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000011"
    );
    private static readonly Guid _tptMarkedChildEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000012"
    );
    private static readonly Guid _tphDualBaseEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000020"
    );
    private static readonly Guid _tphDualChildEntityId = Guid.Parse(
        "d5000000-0000-0000-0000-000000000021"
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

    [Fact]
    public async Task Fk_blocking_protects_plain_tpt_external_descendant_association_and_partitioned_leaf_parents()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var notDueAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        // 1. Plain table with incoming RESTRICT FK from unmarked child.
        await using (
            var fkHost = await CreateHostAsync<IncomingFkParityDbContext>(
                new StaticRuleProvider(("parity-fk-parent", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            fkHost.Context.Set<FkParentRow>().Add(new FkParentRow { Id = 1, Anchor = dueAnchor });
            fkHost.Context.Set<FkChildRow>().Add(new FkChildRow { Id = 10, ParentId = 1 });
            await fkHost.Context.SaveChangesAsync();

            var first = await fkHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            first.EntityFailures.Should().BeEmpty();
            var firstCount = first
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(FkParentRow))
                .Subject;
            firstCount.BlockedCount.Should().Be(1);
            firstCount.Affected.Should().Be(0);
            (
                await ReadRemainingIdsAsync(
                    fkHost.Database.AdminConnectionString,
                    "public",
                    "parity_fk_parents"
                )
            )
                .Should()
                .Equal(1);

            var ledgerJudge = new LedgerJudge(fkHost.Database.AdminConnectionString);
            var judgement = await ledgerJudge.VerifyRunAsync(
                "public",
                new ExpectedRetentionRun(
                    first.SweepId,
                    TenantId: null,
                    "sweep",
                    "completed",
                    RequireCompletedAt: true,
                    [
                        new ExpectedEntitySummary(
                            "d5000000-0000-0000-0000-000000000007",
                            "parity-fk-parent",
                            "purge",
                            Affected: 0,
                            Held: 0,
                            Blocked: 1,
                            Deferred: 0,
                            NullAnchor: 0,
                            ExpectedRecordKeys: []
                        ),
                    ]
                )
            );
            judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());

            await ExecuteSqlAsync(
                fkHost.Database.AdminConnectionString,
                "DELETE FROM public.parity_fk_children WHERE \"Id\" = 10;"
            );

            var second = await fkHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            second.EntityFailures.Should().BeEmpty();
            var secondCount = second
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(FkParentRow))
                .Subject;
            secondCount.Affected.Should().Be(1);
            secondCount.BlockedCount.Should().Be(0);
            (
                await ReadRemainingIdsAsync(
                    fkHost.Database.AdminConnectionString,
                    "public",
                    "parity_fk_parents"
                )
            )
                .Should()
                .BeEmpty();
        }

        // 2. TPT table with external RESTRICT FKs targeting both the base table and an owned
        //    descendant table.
        await using (
            var tptExternalHost = await CreateHostAsync<TptExternalFkParityDbContext>(
                new StaticRuleProvider(("parity-tpt-ext-base", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            tptExternalHost
                .Context.Set<TptExtFkBase>()
                .AddRange([
                    new TptExtFkBase { Id = 1, Anchor = dueAnchor },
                    new TptExtFkDerived
                    {
                        Id = 2,
                        Anchor = dueAnchor,
                        Label = "derived-row",
                    },
                ]);
            tptExternalHost
                .Context.Set<TptExternalReferrer>()
                .Add(new TptExternalReferrer { Id = 10, TargetId = 1 });
            tptExternalHost
                .Context.Set<TptExternalDescendantReferrer>()
                .Add(new TptExternalDescendantReferrer { Id = 20, DerivedTargetId = 2 });
            await tptExternalHost.Context.SaveChangesAsync();

            var first = await tptExternalHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            first.EntityFailures.Should().BeEmpty();
            var firstCount = first
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptExtFkBase))
                .Subject;
            firstCount.BlockedCount.Should().Be(2);
            firstCount.Affected.Should().Be(0);

            var ledgerJudge = new LedgerJudge(tptExternalHost.Database.AdminConnectionString);
            var judgement = await ledgerJudge.VerifyRunAsync(
                "public",
                new ExpectedRetentionRun(
                    first.SweepId,
                    TenantId: null,
                    "sweep",
                    "completed",
                    RequireCompletedAt: true,
                    [
                        new ExpectedEntitySummary(
                            "d5000000-0000-0000-0000-000000000014",
                            "parity-tpt-ext-base",
                            "purge",
                            Affected: 0,
                            Held: 0,
                            Blocked: 2,
                            Deferred: 0,
                            NullAnchor: 0,
                            ExpectedRecordKeys: []
                        ),
                    ]
                )
            );
            judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());

            await ExecuteSqlAsync(
                tptExternalHost.Database.AdminConnectionString,
                """
                DELETE FROM public.parity_tpt_ext_referrers;
                DELETE FROM public.parity_tpt_ext_desc_referrers;
                """
            );

            var second = await tptExternalHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            second.EntityFailures.Should().BeEmpty();
            var secondCount = second
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptExtFkBase))
                .Subject;
            secondCount.Affected.Should().Be(2);
            secondCount.BlockedCount.Should().Be(0);
            (
                await ReadRemainingIdsAsync(
                    tptExternalHost.Database.AdminConnectionString,
                    "public",
                    "parity_tpt_ext_bases"
                )
            )
                .Should()
                .BeEmpty();
        }

        // 3. TPT table with a non-inheritance self-referencing association FK: a due row
        //    referencing its own PK purges immediately without self-blocking, while a not-due
        //    child blocks its due parent; once child is due, child clears on run 2 and parent
        //    on run 3.
        await using (
            var tptAssocHost = await CreateHostAsync<TptAssociationFkParityDbContext>(
                new StaticRuleProvider(("parity-tpt-assoc-base", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            tptAssocHost
                .Context.Set<TptAssocFkBase>()
                .AddRange([
                    new TptAssocFkBase { Id = 1, Anchor = dueAnchor },
                    new TptAssocFkDerived
                    {
                        Id = 2,
                        ParentId = 1,
                        Anchor = notDueAnchor,
                        Label = "child",
                    },
                    new TptAssocFkBase
                    {
                        Id = 3,
                        ParentId = 3,
                        Anchor = dueAnchor,
                    },
                ]);
            await tptAssocHost.Context.SaveChangesAsync();

            var first = await tptAssocHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            first.EntityFailures.Should().BeEmpty();
            var firstCount = first
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptAssocFkBase))
                .Subject;
            firstCount.BlockedCount.Should().Be(1);
            firstCount.Affected.Should().Be(1);
            firstCount.RetainedCount.Should().Be(1);
            (
                await ReadRemainingIdsAsync(
                    tptAssocHost.Database.AdminConnectionString,
                    "public",
                    "parity_tpt_assoc_bases"
                )
            )
                .Should()
                .Equal(1, 2);

            await ExecuteSqlAsync(
                tptAssocHost.Database.AdminConnectionString,
                """
                UPDATE public.parity_tpt_assoc_bases
                SET "Anchor" = '2026-06-01T00:00:00Z'
                WHERE "Id" = 2;
                """
            );

            // Run 2 clears the leaf row 2 while parent 1 stays blocked for one level per run.
            var second = await tptAssocHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            second.EntityFailures.Should().BeEmpty();
            var secondCount = second
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptAssocFkBase))
                .Subject;
            secondCount.Affected.Should().Be(1);
            secondCount.BlockedCount.Should().Be(1);

            // Run 3 clears parent 1 cleanly.
            var third = await tptAssocHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            third.EntityFailures.Should().BeEmpty();
            var thirdCount = third
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptAssocFkBase))
                .Subject;
            thirdCount.Affected.Should().Be(1);
            thirdCount.BlockedCount.Should().Be(0);
        }

        // 4. Declaratively partitioned table with an external FK referencing a leaf partition.
        await using (
            var partLeafFkHost = await CreateHostAsync<PartitionedParityDbContext>(
                new StaticRuleProvider(("parity-part", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            await ExecuteSqlAsync(
                partLeafFkHost.Database.MigratorConnectionString,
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
                CREATE TABLE public.parity_partitioned_leaf_referrers (
                    "Id" integer PRIMARY KEY,
                    "ParentId" integer NOT NULL,
                    "ParentAnchor" timestamptz NOT NULL,
                    FOREIGN KEY ("ParentId", "ParentAnchor")
                        REFERENCES public.parity_partitioned_rows_2025 ("Id", "Anchor")
                );
                INSERT INTO public.parity_partitioned_rows ("Id", "Anchor")
                VALUES (1, '2025-06-01T00:00:00Z');
                INSERT INTO public.parity_partitioned_leaf_referrers ("Id", "ParentId", "ParentAnchor")
                VALUES (10, 1, '2025-06-01T00:00:00Z');
                """
            );

            var first = await partLeafFkHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            first.EntityFailures.Should().BeEmpty();
            var firstCount = first
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(PartitionedParityRow))
                .Subject;
            firstCount.BlockedCount.Should().Be(1);
            firstCount.Affected.Should().Be(0);

            var ledgerJudge = new LedgerJudge(partLeafFkHost.Database.AdminConnectionString);
            var judgement = await ledgerJudge.VerifyRunAsync(
                "public",
                new ExpectedRetentionRun(
                    first.SweepId,
                    TenantId: null,
                    "sweep",
                    "completed",
                    RequireCompletedAt: true,
                    [
                        new ExpectedEntitySummary(
                            _partitionedEntityId.ToString("D", CultureInfo.InvariantCulture),
                            "parity-part",
                            "purge",
                            Affected: 0,
                            Held: 0,
                            Blocked: 1,
                            Deferred: 0,
                            NullAnchor: 0,
                            ExpectedRecordKeys: []
                        ),
                    ]
                )
            );
            judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());

            await ExecuteSqlAsync(
                partLeafFkHost.Database.AdminConnectionString,
                "DELETE FROM public.parity_partitioned_leaf_referrers WHERE \"Id\" = 10;"
            );

            var second = await partLeafFkHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            second.EntityFailures.Should().BeEmpty();
            var secondCount = second
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(PartitionedParityRow))
                .Subject;
            secondCount.Affected.Should().Be(1);
            secondCount.BlockedCount.Should().Be(0);
        }
    }

    [Fact]
    public async Task Transitive_cascade_through_unmarked_middle_blocks_until_retained_leaf_purges_child_first()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var notDueAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TransitiveCascadeParityDbContext>(
            new StaticRuleProvider(("parity-tc-parent", rule), ("parity-tc-leaf", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TransitiveParent>()
            .AddRange([
                new TransitiveParent { Id = 1, Anchor = dueAnchor },
                new TransitiveParent { Id = 2, Anchor = dueAnchor },
            ]);
        host.Context.Set<TransitiveUnmarkedMiddle>()
            .AddRange([
                new TransitiveUnmarkedMiddle { Id = 10, ParentId = 1 },
                new TransitiveUnmarkedMiddle { Id = 20, ParentId = 2 },
            ]);
        host.Context.Set<TransitiveRetainedLeaf>()
            .AddRange([
                new TransitiveRetainedLeaf
                {
                    Id = 100,
                    MiddleId = 10,
                    Anchor = notDueAnchor,
                },
                new TransitiveRetainedLeaf
                {
                    Id = 200,
                    MiddleId = 20,
                    Anchor = dueAnchor,
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        result.EntityFailures.Should().BeEmpty();

        // Leaf 200 purges first -> parent 2 purges and unmarked middle 20 cascades away.
        // Not-due leaf 100 blocks parent 1 so parent 1 and middle 10 survive untouched.
        var leafCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TransitiveRetainedLeaf))
            .Subject;
        leafCount.Affected.Should().Be(1);
        leafCount.RetainedCount.Should().Be(1);

        var parentCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TransitiveParent))
            .Subject;
        parentCount.Affected.Should().Be(1);
        parentCount.BlockedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_parents"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_middles"
            )
        )
            .Should()
            .Equal(10);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_leaves"
            )
        )
            .Should()
            .Equal(100);
    }

    [Fact]
    public async Task Live_fk_reread_observes_schema_change_from_RESTRICT_to_CASCADE_in_same_host()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<IncomingFkParityDbContext>(
            new StaticRuleProvider(("parity-fk-parent", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<FkParentRow>().Add(new FkParentRow { Id = 1, Anchor = dueAnchor });
        host.Context.Set<FkChildRow>().Add(new FkChildRow { Id = 10, ParentId = 1 });
        await host.Context.SaveChangesAsync();

        // Run 1: RESTRICT from unmarked child blocks parent.
        var first = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        first.EntityFailures.Should().BeEmpty();
        var firstCount = first
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(FkParentRow))
            .Subject;
        firstCount.BlockedCount.Should().Be(1);
        firstCount.Affected.Should().Be(0);

        // Alter FK from RESTRICT to ON DELETE CASCADE between sweeps in the same host.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            ALTER TABLE public.parity_fk_children
                DROP CONSTRAINT "FK_parity_fk_children_parity_fk_parents_ParentId";
            ALTER TABLE public.parity_fk_children
                ADD CONSTRAINT "FK_parity_fk_children_parity_fk_parents_ParentId"
                FOREIGN KEY ("ParentId")
                REFERENCES public.parity_fk_parents ("Id")
                ON DELETE CASCADE;
            """
        );

        // Run 2 immediately observes CASCADE and purges both parent and unmarked child.
        var second = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        second.EntityFailures.Should().BeEmpty();
        var secondCount = second
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(FkParentRow))
            .Subject;
        secondCount.Affected.Should().Be(1);
        secondCount.BlockedCount.Should().Be(0);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_fk_parents"
            )
        )
            .Should()
            .BeEmpty();
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_fk_children"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Composite_non_pk_unique_fk_honours_MATCH_SIMPLE_nulls_and_blocks_full_match()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<CompositeUniqueFkParityDbContext>(
            new StaticRuleProvider(("parity-uk-parent", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<UniqueKeyParent>()
            .AddRange([
                new UniqueKeyParent
                {
                    Id = 1,
                    CodeA = "A1",
                    CodeB = "B1",
                    Anchor = dueAnchor,
                },
                new UniqueKeyParent
                {
                    Id = 2,
                    CodeA = "A2",
                    CodeB = "B2",
                    Anchor = dueAnchor,
                },
            ]);
        host.Context.Set<UniqueKeyChild>()
            .AddRange([
                // Partial NULL in composite FK (MATCH SIMPLE): must NOT block parent 1.
                new UniqueKeyChild
                {
                    Id = 10,
                    RefCodeA = "A1",
                    RefCodeB = null,
                },
                // Full non-null composite FK match: MUST block parent 2.
                new UniqueKeyChild
                {
                    Id = 20,
                    RefCodeA = "A2",
                    RefCodeB = "B2",
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        result.EntityFailures.Should().BeEmpty();

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(UniqueKeyParent))
            .Subject;
        count.Affected.Should().Be(1);
        count.BlockedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_uk_parents"
            )
        )
            .Should()
            .Equal(2);
    }

    [Fact]
    public async Task Partial_tph_cascade_child_with_empty_abstract_base_cascades_unmarked_sibling_and_blocks_retained_sibling()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var notDueAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<PartialTphCascadeParityDbContext>(
            new StaticRuleProvider(
                ("parity-ptph-parent", rule),
                ("parity-ptph-base", rule),
                ("parity-ptph-retained-sub", rule)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<PartialTphParent>()
            .AddRange([
                new PartialTphParent { Id = 1, Anchor = dueAnchor },
                new PartialTphParent { Id = 2, Anchor = dueAnchor },
            ]);
        host.Context.Set<PartialTphChildRoot>()
            .AddRange([
                // Unmarked concrete sibling referencing parent 1 -> must NOT block; cascades away.
                new PartialTphUnmarkedSibling
                {
                    Id = 10,
                    ParentId = 1,
                    Anchor = notDueAnchor,
                },
                // Retained concrete subtype referencing parent 2 (not due) -> MUST block parent 2.
                new PartialTphRetainedSubtype
                {
                    Id = 20,
                    ParentId = 2,
                    Anchor = notDueAnchor,
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        result.EntityFailures.Should().BeEmpty();

        var parentCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(PartialTphParent))
            .Subject;
        parentCount.Affected.Should().Be(1);
        parentCount.BlockedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_ptph_parents"
            )
        )
            .Should()
            .Equal(2);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_ptph_children"
            )
        )
            .Should()
            .Equal(20);
    }

    [Fact]
    public async Task Held_and_blocked_parent_counts_in_HeldCount_not_BlockedCount_for_plain_and_tpt()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        // 1. Plain entity: row is both actively held and referenced by a RESTRICT child.
        await using (
            var plainHost = await CreateHostAsync<IncomingFkParityDbContext>(
                new StaticRuleProvider(("parity-fk-parent", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            plainHost
                .Context.Set<FkParentRow>()
                .Add(new FkParentRow { Id = 1, Anchor = dueAnchor });
            plainHost.Context.Set<FkChildRow>().Add(new FkChildRow { Id = 10, ParentId = 1 });
            await plainHost.Context.SaveChangesAsync();

            var holdOutcome = await plainHost.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(Guid.Parse("d5000000-0000-0000-0000-000000000007"), null, 1),
                    "held and blocked plain"
                )
            );
            holdOutcome.Should().Be(PlaceHoldOutcome.Placed);

            var result = await plainHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            result.EntityFailures.Should().BeEmpty();

            var count = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(FkParentRow))
                .Subject;
            count.HeldCount.Should().Be(1);
            count.BlockedCount.Should().Be(0);
            count.Affected.Should().Be(0);
        }

        // 2. TPT entity: row is both actively held and referenced by an external RESTRICT child.
        await using (
            var tptHost = await CreateHostAsync<TptExternalFkParityDbContext>(
                new StaticRuleProvider(("parity-tpt-ext-base", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            tptHost
                .Context.Set<TptExtFkBase>()
                .Add(new TptExtFkBase { Id = 1, Anchor = dueAnchor });
            tptHost
                .Context.Set<TptExternalReferrer>()
                .Add(new TptExternalReferrer { Id = 10, TargetId = 1 });
            await tptHost.Context.SaveChangesAsync();

            var holdOutcome = await tptHost.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(Guid.Parse("d5000000-0000-0000-0000-000000000014"), null, 1),
                    "held and blocked tpt"
                )
            );
            holdOutcome.Should().Be(PlaceHoldOutcome.Placed);

            var result = await tptHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            result.EntityFailures.Should().BeEmpty();

            var count = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptExtFkBase))
                .Subject;
            count.HeldCount.Should().Be(1);
            count.BlockedCount.Should().Be(0);
            count.Affected.Should().Be(0);
        }
    }

    [Fact]
    public async Task Concurrent_child_insert_and_parent_purge_under_read_committed_never_cascades_over_committed_retained_child()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ConcurrentFkParityDbContext>(
            new StaticRuleProvider(("parity-conc-parent", rule), ("parity-conc-child", rule)),
            options => options.SingleTenant().BatchSize(1),
            clock: new FixedTimeProvider(asOf)
        );

        // Prime readiness before driving deterministic interleavings.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        // Phase 1: Child INSERT holds an uncommitted FOR KEY SHARE lock on the parent row across
        // sweep.ExecuteAsync; Statement 1 (FOR UPDATE OF t SKIP LOCKED) skips the locked parent so
        // both parent and committed retained child survive.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            DELETE FROM public.parity_conc_children;
            DELETE FROM public.parity_conc_parents;
            INSERT INTO public.parity_conc_parents ("Id", "Anchor")
            VALUES (1, '2026-06-01T00:00:00Z');
            """
        );

        await using (var insertConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await insertConn.OpenAsync();
            await using var insertTx = await insertConn.BeginTransactionAsync();
            await using (
                var insertCmd = new NpgsqlCommand(
                    """
                    INSERT INTO public.parity_conc_children ("Id", "ParentId", "Anchor")
                    VALUES (101, 1, '2026-06-28T00:00:00Z');
                    """,
                    insertConn,
                    insertTx
                )
            )
            {
                await insertCmd.ExecuteNonQueryAsync();
            }

            await using var sweepScope = host.Provider.CreateAsyncScope();
            var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var phase1Result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            phase1Result.EntityFailures.Should().BeEmpty();

            var phase1ParentCount = phase1Result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(ConcurrentFkParent))
                .Subject;
            phase1ParentCount.Affected.Should().Be(0);
            phase1ParentCount.SkippedCount.Should().Be(1);

            await insertTx.CommitAsync();
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_conc_parents"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_conc_children"
            )
        )
            .Should()
            .Equal(101);

        // Phase 2: Gate Statement 2 after Statement 1 locks the parent FOR UPDATE, wait via
        // pg_locks until the concurrent child INSERT blocks on that parent lock, then release
        // Statement 2 so parent purges and child INSERT fails cleanly with 23503.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            DELETE FROM public.parity_conc_children;
            DELETE FROM public.parity_conc_parents;
            INSERT INTO public.parity_conc_parents ("Id", "Anchor")
            VALUES (2, '2026-06-01T00:00:00Z');
            """
        );

        const long advisoryLockKey = 99887771;
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            $"""
            CREATE OR REPLACE FUNCTION public.parity_conc_stmt2_gate()
            RETURNS boolean
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF current_query() LIKE '%__cohort_is_blocked%'
                   AND COALESCE(current_setting('cohort_test.conc_stmt2_gated', true), '') <> '1' THEN
                    PERFORM set_config('cohort_test.conc_stmt2_gated', '1', true);
                    PERFORM pg_advisory_lock_shared({advisoryLockKey.ToString(
                CultureInfo.InvariantCulture
            )});
                    PERFORM pg_advisory_unlock_shared({advisoryLockKey.ToString(
                CultureInfo.InvariantCulture
            )});
                END IF;
                RETURN true;
            END;
            $$;

            ALTER TABLE public.parity_conc_parents ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.parity_conc_parents FORCE ROW LEVEL SECURITY;
            CREATE POLICY parity_conc_all ON public.parity_conc_parents
                FOR ALL USING (true) WITH CHECK (true);
            CREATE POLICY parity_conc_select ON public.parity_conc_parents
                AS RESTRICTIVE FOR SELECT USING (public.parity_conc_stmt2_gate());
            """
        );

        await using var gateConn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await gateConn.OpenAsync();
        await using var gateTx = await gateConn.BeginTransactionAsync();
        await using (
            var holdGateCmd = new NpgsqlCommand(
                $"SELECT pg_advisory_xact_lock({advisoryLockKey.ToString(CultureInfo.InvariantCulture)});",
                gateConn,
                gateTx
            )
        )
        {
            await holdGateCmd.ExecuteNonQueryAsync();
        }

        var purgeTask = Task.Run(async () =>
        {
            await using var sweepScope = host.Provider.CreateAsyncScope();
            var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            return await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        });

        await using (var monitorConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await monitorConn.OpenAsync();
            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!purgeTask.IsCompleted)
            {
                await using var checkCmd = new NpgsqlCommand(
                    $"""
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks
                        WHERE locktype = 'advisory'
                          AND objid = {advisoryLockKey.ToString(CultureInfo.InvariantCulture)}
                          AND NOT granted
                    );
                    """,
                    monitorConn
                );
                var isWaiting = (bool)(await checkCmd.ExecuteScalarAsync(waitCts.Token))!;
                if (isWaiting)
                {
                    break;
                }

                await Task.Yield();
            }

            purgeTask.IsCompleted.Should().BeFalse("Statement 2 must pause on the advisory gate");

            var insertTask = Task.Run(async () =>
            {
                await using var conn = new NpgsqlConnection(host.Database.AdminConnectionString);
                await conn.OpenAsync();
                try
                {
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO public.parity_conc_children ("Id", "ParentId", "Anchor")
                        VALUES (201, 2, '2026-06-28T00:00:00Z');
                        """,
                        conn
                    );
                    await cmd.ExecuteNonQueryAsync();
                    return (Inserted: true, SqlState: (string?)null);
                }
                catch (PostgresException ex)
                {
                    return (Inserted: false, SqlState: (string?)ex.SqlState);
                }
            });

            var insertBlockedOnParent = false;
            while (!insertTask.IsCompleted)
            {
                await using var checkInsertCmd = new NpgsqlCommand(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks l
                        JOIN pg_stat_activity a ON a.pid = l.pid
                        WHERE NOT l.granted
                          AND a.query LIKE '%parity_conc_children%'
                    );
                    """,
                    monitorConn
                );
                if ((bool)(await checkInsertCmd.ExecuteScalarAsync(waitCts.Token))!)
                {
                    insertBlockedOnParent = true;
                    break;
                }

                await Task.Yield();
            }

            insertBlockedOnParent
                .Should()
                .BeTrue("concurrent child INSERT must block on Statement 1's FOR UPDATE lock");

            await gateTx.CommitAsync();

            var phase2Result = await purgeTask;
            var insertOutcome = await insertTask;

            phase2Result.EntityFailures.Should().BeEmpty();
            var phase2ParentCount = phase2Result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(ConcurrentFkParent))
                .Subject;
            phase2ParentCount.Affected.Should().Be(1);
            insertOutcome.Inserted.Should().BeFalse();
            insertOutcome.SqlState.Should().Be(PostgresErrorCodes.ForeignKeyViolation);
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_conc_parents"
            )
        )
            .Should()
            .BeEmpty();
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_conc_children"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Tpc_entity_fk_blocking_accumulates_BlockedCount_across_concrete_tables()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TpcParityDbContext>(
            new StaticRuleProvider(("parity-tpc-base", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        await ExecuteSqlAsync(
            host.Database.MigratorConnectionString,
            """
            CREATE TABLE public.parity_tpc_alpha_refs (
                "Id" integer PRIMARY KEY,
                "AlphaId" integer NOT NULL REFERENCES public.parity_tpc_alpha ("Id") ON DELETE RESTRICT
            );
            CREATE TABLE public.parity_tpc_beta_refs (
                "Id" integer PRIMARY KEY,
                "BetaId" integer NOT NULL REFERENCES public.parity_tpc_beta ("Id") ON DELETE RESTRICT
            );
            INSERT INTO public.parity_tpc_alpha ("Id", "Anchor", "AlphaCode")
            VALUES (1, '2026-06-01T00:00:00Z', 'a1'), (2, '2026-06-01T00:00:00Z', 'a2');
            INSERT INTO public.parity_tpc_beta ("Id", "Anchor", "BetaCode")
            VALUES (10, '2026-06-01T00:00:00Z', 'b1'), (11, '2026-06-01T00:00:00Z', 'b2');
            INSERT INTO public.parity_tpc_alpha_refs ("Id", "AlphaId") VALUES (100, 1);
            INSERT INTO public.parity_tpc_beta_refs ("Id", "BetaId") VALUES (200, 10);
            """
        );

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        result.EntityFailures.Should().BeEmpty();
        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TpcParityBase))
            .Subject;
        count.Affected.Should().Be(2);
        count.BlockedCount.Should().Be(2);
        count.HeldCount.Should().Be(0);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_alpha"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_beta"
            )
        )
            .Should()
            .Equal(10);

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
                        _tpcBaseEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-tpc-base",
                        "purge",
                        Affected: 2,
                        Held: 0,
                        Blocked: 2,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["2", "11"]
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    [Fact]
    public async Task Tpt_ancestor_table_fk_blocking_protects_derived_subtype_and_records_BlockedCount()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TptDualMarkedParityDbContext>(
            new StaticRuleProvider(("parity-tpt-base", rule), ("parity-tpt-marked-child", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        await ExecuteSqlAsync(
            host.Database.MigratorConnectionString,
            """
            CREATE TABLE public.parity_tpt_ancestor_refs (
                "Id" integer PRIMARY KEY,
                "BaseId" integer NOT NULL REFERENCES public.parity_tpt_bases ("Id") ON DELETE RESTRICT
            );
            INSERT INTO public.parity_tpt_bases ("Id", "Anchor")
            VALUES (1, '2026-06-01T00:00:00Z'), (2, '2026-06-01T00:00:00Z');
            INSERT INTO public.parity_tpt_marked_children ("Id", "Badge")
            VALUES (1, 'blocked'), (2, 'eligible');
            INSERT INTO public.parity_tpt_ancestor_refs ("Id", "BaseId") VALUES (100, 1);
            """
        );

        var run1 = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        run1.EntityFailures.Should().BeEmpty();
        var count1 = run1
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TptParityMarkedChild))
            .Subject;
        count1.Affected.Should().Be(1);
        count1.BlockedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_marked_children"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_bases"
            )
        )
            .Should()
            .Equal(1);

        var ledgerJudge = new LedgerJudge(host.Database.AdminConnectionString);
        var judgement = await ledgerJudge.VerifyRunAsync(
            "public",
            new ExpectedRetentionRun(
                run1.SweepId,
                TenantId: null,
                "sweep",
                "completed",
                RequireCompletedAt: true,
                [
                    new ExpectedEntitySummary(
                        _tptBaseEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-tpt-base",
                        "purge",
                        Affected: 0,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: []
                    ),
                    new ExpectedEntitySummary(
                        _tptMarkedChildEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-tpt-marked-child",
                        "purge",
                        Affected: 1,
                        Held: 0,
                        Blocked: 1,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["2"]
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());

        // Remove the external referrer on the ancestor table; row 1 now purges cleanly.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            "DELETE FROM public.parity_tpt_ancestor_refs;"
        );

        var run2 = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        run2.EntityFailures.Should().BeEmpty();
        var count2 = run2
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TptParityMarkedChild))
            .Subject;
        count2.Affected.Should().Be(1);
        count2.BlockedCount.Should().Be(0);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_marked_children"
            )
        )
            .Should()
            .BeEmpty();
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_bases"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Pre_statement_2_for_update_locks_guard_multi_hop_intermediates_and_tpt_owned_descendants()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        // 1. Single-table multi-hop intermediate lock (ExecuteSingleTableBatchAsync):
        // Holding FOR KEY SHARE on the unmarked middle table conflicts with pre-Statement-2
        // FOR UPDATE OF h0 (deferring via 55P03) even though a surviving retained leaf would
        // classify the parent as blocked without deleting it.
        await using (
            var host = await CreateHostAsync<TransitiveCascadeParityDbContext>(
                new StaticRuleProvider(("parity-tc-parent", rule), ("parity-tc-leaf", rule)),
                options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(150)),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            await ExecuteSqlAsync(
                host.Database.AdminConnectionString,
                """
                INSERT INTO public.parity_tc_parents ("Id", "Anchor")
                VALUES (1, '2026-06-01T00:00:00Z');
                INSERT INTO public.parity_tc_middles ("Id", "ParentId") VALUES (10, 1);
                INSERT INTO public.parity_tc_leaves ("Id", "MiddleId", "Anchor")
                VALUES (100, 10, '2026-06-28T00:00:00Z');
                """
            );

            await using (var lockConn = new NpgsqlConnection(host.Database.AdminConnectionString))
            {
                await lockConn.OpenAsync();
                await using var lockTx = await lockConn.BeginTransactionAsync();
                await using (
                    var lockCmd = new NpgsqlCommand(
                        "SELECT 1 FROM public.parity_tc_middles WHERE \"Id\" = 10 FOR KEY SHARE;",
                        lockConn,
                        lockTx
                    )
                )
                {
                    await lockCmd.ExecuteScalarAsync();
                }

                var lockedRun = await host.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(asOf)
                );
                lockedRun.EntityFailures.Should().BeEmpty();
                var lockedParent = lockedRun
                    .Counts.Should()
                    .ContainSingle(c => c.EntityType == typeof(TransitiveParent))
                    .Subject;
                lockedParent.DeferredCount.Should().Be(1);
                lockedParent.BlockedCount.Should().Be(0);
                lockedParent.Affected.Should().Be(0);

                await lockTx.RollbackAsync();
            }

            var unlockedRun = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            unlockedRun.EntityFailures.Should().BeEmpty();
            var unlockedParent = unlockedRun
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TransitiveParent))
                .Subject;
            unlockedParent.DeferredCount.Should().Be(0);
            unlockedParent.BlockedCount.Should().Be(1);
            unlockedParent.Affected.Should().Be(0);
        }

        // 2. TPT OwnedDescendantTables lock (ExecuteTptBatchAsync):
        // Holding FOR KEY SHARE on the owned descendant table conflicts with pre-classify
        // FOR UPDATE OF d even though an external RESTRICT referrer would block deletion.
        await using (
            var host = await CreateHostAsync<TptExternalFkParityDbContext>(
                new StaticRuleProvider(("parity-tpt-ext-base", rule)),
                options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(150)),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            await ExecuteSqlAsync(
                host.Database.AdminConnectionString,
                """
                INSERT INTO public.parity_tpt_ext_bases ("Id", "Anchor")
                VALUES (1, '2026-06-01T00:00:00Z');
                INSERT INTO public.parity_tpt_ext_derived ("Id", "Label") VALUES (1, 'sub');
                INSERT INTO public.parity_tpt_ext_desc_referrers ("Id", "DerivedTargetId")
                VALUES (10, 1);
                """
            );

            await using (var lockConn = new NpgsqlConnection(host.Database.AdminConnectionString))
            {
                await lockConn.OpenAsync();
                await using var lockTx = await lockConn.BeginTransactionAsync();
                await using (
                    var lockCmd = new NpgsqlCommand(
                        "SELECT 1 FROM public.parity_tpt_ext_derived WHERE \"Id\" = 1 FOR KEY SHARE;",
                        lockConn,
                        lockTx
                    )
                )
                {
                    await lockCmd.ExecuteScalarAsync();
                }

                var lockedRun = await host.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(asOf)
                );
                lockedRun.EntityFailures.Should().BeEmpty();
                var lockedCount = lockedRun
                    .Counts.Should()
                    .ContainSingle(c => c.EntityType == typeof(TptExtFkBase))
                    .Subject;
                lockedCount.DeferredCount.Should().Be(1);
                lockedCount.BlockedCount.Should().Be(0);
                lockedCount.Affected.Should().Be(0);

                await lockTx.RollbackAsync();
            }

            var unlockedRun = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            unlockedRun.EntityFailures.Should().BeEmpty();
            var unlockedCount = unlockedRun
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptExtFkBase))
                .Subject;
            unlockedCount.DeferredCount.Should().Be(0);
            unlockedCount.BlockedCount.Should().Be(1);
            unlockedCount.Affected.Should().Be(0);
        }

        // 3. TPT multi-hop intermediate locks across owning, ancestor, and owned descendant
        // tables (ExecuteTptBatchAsync + ForeignKeyBlockingSql.BuildIntermediateLockStatements).
        await using (
            var baseHost = await CreateHostAsync<TptDualMarkedParityDbContext>(
                new StaticRuleProvider(
                    ("parity-tpt-base", rule),
                    ("parity-tpt-marked-child", rule)
                ),
                options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(150)),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            await ExecuteSqlAsync(
                baseHost.Database.MigratorConnectionString,
                """
                CREATE TABLE public.parity_tpt_own_mid (
                    "Id" integer PRIMARY KEY,
                    "BaseId" integer NOT NULL REFERENCES public.parity_tpt_bases ("Id") ON DELETE CASCADE
                );
                CREATE TABLE public.parity_tpt_own_leaf (
                    "Id" integer PRIMARY KEY,
                    "MidId" integer NOT NULL REFERENCES public.parity_tpt_own_mid ("Id") ON DELETE RESTRICT
                );
                CREATE TABLE public.parity_tpt_desc_mid (
                    "Id" integer PRIMARY KEY,
                    "ChildId" integer NOT NULL REFERENCES public.parity_tpt_unmarked_children ("Id") ON DELETE CASCADE
                );
                CREATE TABLE public.parity_tpt_desc_leaf (
                    "Id" integer PRIMARY KEY,
                    "MidId" integer NOT NULL REFERENCES public.parity_tpt_desc_mid ("Id") ON DELETE RESTRICT
                );
                """
            );

            // 3a. Multi-hop path targeting TPT owning table (parity_tpt_bases).
            await ExecuteSqlAsync(
                baseHost.Database.AdminConnectionString,
                """
                INSERT INTO public.parity_tpt_bases ("Id", "Anchor")
                VALUES (1, '2026-06-01T00:00:00Z');
                INSERT INTO public.parity_tpt_own_mid ("Id", "BaseId") VALUES (10, 1);
                INSERT INTO public.parity_tpt_own_leaf ("Id", "MidId") VALUES (100, 10);
                """
            );

            await using (
                var lockConn = new NpgsqlConnection(baseHost.Database.AdminConnectionString)
            )
            {
                await lockConn.OpenAsync();
                await using var lockTx = await lockConn.BeginTransactionAsync();
                await using (
                    var lockCmd = new NpgsqlCommand(
                        "SELECT 1 FROM public.parity_tpt_own_mid WHERE \"Id\" = 10 FOR KEY SHARE;",
                        lockConn,
                        lockTx
                    )
                )
                {
                    await lockCmd.ExecuteScalarAsync();
                }

                var lockedRun = await baseHost.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(asOf)
                );
                lockedRun.EntityFailures.Should().BeEmpty();
                var lockedCount = lockedRun
                    .Counts.Should()
                    .ContainSingle(c => c.EntityType == typeof(TptParityBase))
                    .Subject;
                lockedCount.DeferredCount.Should().Be(1);
                lockedCount.BlockedCount.Should().Be(0);

                await lockTx.RollbackAsync();
            }

            var ownUnlocked = await baseHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            var ownCount = ownUnlocked
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptParityBase))
                .Subject;
            ownCount.DeferredCount.Should().Be(0);
            ownCount.BlockedCount.Should().Be(1);

            // 3b. Multi-hop path targeting TPT owned descendant table
            //     (parity_tpt_unmarked_children).
            await ExecuteSqlAsync(
                baseHost.Database.AdminConnectionString,
                """
                DELETE FROM public.parity_tpt_own_leaf;
                DELETE FROM public.parity_tpt_own_mid;
                DELETE FROM public.parity_tpt_bases;
                INSERT INTO public.parity_tpt_bases ("Id", "Anchor")
                VALUES (3, '2026-06-01T00:00:00Z');
                INSERT INTO public.parity_tpt_unmarked_children ("Id", "Note") VALUES (3, 'owned');
                INSERT INTO public.parity_tpt_desc_mid ("Id", "ChildId") VALUES (30, 3);
                INSERT INTO public.parity_tpt_desc_leaf ("Id", "MidId") VALUES (300, 30);
                """
            );

            await using (
                var lockConn = new NpgsqlConnection(baseHost.Database.AdminConnectionString)
            )
            {
                await lockConn.OpenAsync();
                await using var lockTx = await lockConn.BeginTransactionAsync();
                await using (
                    var lockCmd = new NpgsqlCommand(
                        "SELECT 1 FROM public.parity_tpt_desc_mid WHERE \"Id\" = 30 FOR KEY SHARE;",
                        lockConn,
                        lockTx
                    )
                )
                {
                    await lockCmd.ExecuteScalarAsync();
                }

                var lockedRun = await baseHost.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(asOf)
                );
                lockedRun.EntityFailures.Should().BeEmpty();
                var lockedCount = lockedRun
                    .Counts.Should()
                    .ContainSingle(c => c.EntityType == typeof(TptParityBase))
                    .Subject;
                lockedCount.DeferredCount.Should().Be(1);
                lockedCount.BlockedCount.Should().Be(0);

                await lockTx.RollbackAsync();
            }

            var descUnlocked = await baseHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            var descCount = descUnlocked
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptParityBase))
                .Subject;
            descCount.DeferredCount.Should().Be(0);
            descCount.BlockedCount.Should().Be(1);
        }

        // 3c. Multi-hop path targeting TPT ancestor table (parity_tpt_bases when sweeping
        // derived TptParityMarkedChild).
        await using (
            var childHost = await CreateHostAsync<TptDualMarkedParityDbContext>(
                new StaticRuleProvider(
                    ("parity-tpt-base", rule),
                    ("parity-tpt-marked-child", rule)
                ),
                options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(150)),
                clock: new FixedTimeProvider(asOf)
            )
        )
        {
            await ExecuteSqlAsync(
                childHost.Database.MigratorConnectionString,
                """
                CREATE TABLE public.parity_tpt_anc_mid (
                    "Id" integer PRIMARY KEY,
                    "BaseId" integer NOT NULL REFERENCES public.parity_tpt_bases ("Id") ON DELETE CASCADE
                );
                CREATE TABLE public.parity_tpt_anc_leaf (
                    "Id" integer PRIMARY KEY,
                    "MidId" integer NOT NULL REFERENCES public.parity_tpt_anc_mid ("Id") ON DELETE RESTRICT
                );
                INSERT INTO public.parity_tpt_bases ("Id", "Anchor")
                VALUES (2, '2026-06-01T00:00:00Z');
                INSERT INTO public.parity_tpt_marked_children ("Id", "Badge") VALUES (2, 'sub');
                INSERT INTO public.parity_tpt_anc_mid ("Id", "BaseId") VALUES (20, 2);
                INSERT INTO public.parity_tpt_anc_leaf ("Id", "MidId") VALUES (200, 20);
                """
            );

            await using (
                var lockConn = new NpgsqlConnection(childHost.Database.AdminConnectionString)
            )
            {
                await lockConn.OpenAsync();
                await using var lockTx = await lockConn.BeginTransactionAsync();
                await using (
                    var lockCmd = new NpgsqlCommand(
                        "SELECT 1 FROM public.parity_tpt_anc_mid WHERE \"Id\" = 20 FOR KEY SHARE;",
                        lockConn,
                        lockTx
                    )
                )
                {
                    await lockCmd.ExecuteScalarAsync();
                }

                var lockedRun = await childHost.Sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(asOf)
                );
                lockedRun.EntityFailures.Should().BeEmpty();
                var lockedCount = lockedRun
                    .Counts.Should()
                    .ContainSingle(c => c.EntityType == typeof(TptParityMarkedChild))
                    .Subject;
                lockedCount.DeferredCount.Should().Be(1);
                lockedCount.BlockedCount.Should().Be(0);

                await lockTx.RollbackAsync();
            }

            var ancUnlocked = await childHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(asOf)
            );
            var ancCount = ancUnlocked
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptParityMarkedChild))
                .Subject;
            ancCount.DeferredCount.Should().Be(0);
            ancCount.BlockedCount.Should().Be(1);
        }
    }

    [Fact]
    public async Task Concurrent_grandchild_insert_and_parent_purge_through_unmarked_middle_never_cascades_over_committed_retained_leaf()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TransitiveCascadeParityDbContext>(
            new StaticRuleProvider(("parity-tc-parent", rule), ("parity-tc-leaf", rule)),
            options => options.SingleTenant().BatchSize(1),
            clock: new FixedTimeProvider(asOf)
        );

        // Prime readiness before driving deterministic interleavings.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        // Phase 1: Hold an uncommitted grandchild INSERT transaction (locking parity_tc_middles
        // with FOR KEY SHARE while leaving parity_tc_parents unlocked), wait via pg_locks until
        // purgeTask blocks at BuildIntermediateLockStatements's FOR UPDATE OF h0, then commit the
        // grandchild INSERT and assert parent, middle, and leaf all survive with BlockedCount == 1.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            DELETE FROM public.parity_tc_leaves;
            DELETE FROM public.parity_tc_middles;
            DELETE FROM public.parity_tc_parents;
            INSERT INTO public.parity_tc_parents ("Id", "Anchor")
            VALUES (1, '2026-06-01T00:00:00Z');
            INSERT INTO public.parity_tc_middles ("Id", "ParentId")
            VALUES (10, 1);
            """
        );

        await using (var insertConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await insertConn.OpenAsync();
            await using var insertTx = await insertConn.BeginTransactionAsync();
            await using (
                var insertCmd = new NpgsqlCommand(
                    """
                    INSERT INTO public.parity_tc_leaves ("Id", "MiddleId", "Anchor")
                    VALUES (100, 10, '2026-06-28T00:00:00Z');
                    """,
                    insertConn,
                    insertTx
                )
            )
            {
                await insertCmd.ExecuteNonQueryAsync();
            }

            var phase1PurgeTask = Task.Run(async () =>
            {
                await using var sweepScope = host.Provider.CreateAsyncScope();
                var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                return await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            });

            var waitedOnIntermediateLock = false;
            await using (
                var monitorConn = new NpgsqlConnection(host.Database.AdminConnectionString)
            )
            {
                await monitorConn.OpenAsync();
                using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                while (!phase1PurgeTask.IsCompleted)
                {
                    await using var checkCmd = new NpgsqlCommand(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM pg_locks l
                            JOIN pg_stat_activity a ON a.pid = l.pid
                            WHERE NOT l.granted
                              AND a.query LIKE '%FOR UPDATE OF h0%'
                        );
                        """,
                        monitorConn
                    );
                    if ((bool)(await checkCmd.ExecuteScalarAsync(waitCts.Token))!)
                    {
                        waitedOnIntermediateLock = true;
                        break;
                    }

                    await Task.Yield();
                }
            }

            waitedOnIntermediateLock
                .Should()
                .BeTrue("purge must block on BuildIntermediateLockStatements's FOR UPDATE OF h0");

            await insertTx.CommitAsync();

            var phase1Result = await phase1PurgeTask;
            phase1Result.EntityFailures.Should().BeEmpty();
            var phase1ParentCount = phase1Result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TransitiveParent))
                .Subject;
            phase1ParentCount.Affected.Should().Be(0);
            phase1ParentCount.BlockedCount.Should().Be(1);
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_parents"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_middles"
            )
        )
            .Should()
            .Equal(10);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_leaves"
            )
        )
            .Should()
            .Equal(100);

        // Phase 2: Gate Statement 2 after Statement 1 and BuildIntermediateLockStatements have
        // locked both parent and middle FOR UPDATE; wait until grandchild INSERT blocks on
        // parity_tc_middles, then release Statement 2 so parent and middle purge and grandchild
        // INSERT fails cleanly with 23503.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            DELETE FROM public.parity_tc_leaves;
            DELETE FROM public.parity_tc_middles;
            DELETE FROM public.parity_tc_parents;
            INSERT INTO public.parity_tc_parents ("Id", "Anchor")
            VALUES (2, '2026-06-01T00:00:00Z');
            INSERT INTO public.parity_tc_middles ("Id", "ParentId")
            VALUES (20, 2);
            """
        );

        const long advisoryLockKey = 99887772;
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            $"""
            CREATE OR REPLACE FUNCTION public.parity_tc_stmt2_gate()
            RETURNS boolean
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF current_query() LIKE '%__cohort_is_blocked%'
                   AND COALESCE(current_setting('cohort_test.tc_stmt2_gated', true), '') <> '1' THEN
                    PERFORM set_config('cohort_test.tc_stmt2_gated', '1', true);
                    PERFORM pg_advisory_lock_shared({advisoryLockKey.ToString(
                CultureInfo.InvariantCulture
            )});
                    PERFORM pg_advisory_unlock_shared({advisoryLockKey.ToString(
                CultureInfo.InvariantCulture
            )});
                END IF;
                RETURN true;
            END;
            $$;

            ALTER TABLE public.parity_tc_parents ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.parity_tc_parents FORCE ROW LEVEL SECURITY;
            CREATE POLICY parity_tc_all ON public.parity_tc_parents
                FOR ALL USING (true) WITH CHECK (true);
            CREATE POLICY parity_tc_select ON public.parity_tc_parents
                AS RESTRICTIVE FOR SELECT USING (public.parity_tc_stmt2_gate());
            """
        );

        await using var gateConn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await gateConn.OpenAsync();
        await using var gateTx = await gateConn.BeginTransactionAsync();
        await using (
            var holdGateCmd = new NpgsqlCommand(
                $"SELECT pg_advisory_xact_lock({advisoryLockKey.ToString(CultureInfo.InvariantCulture)});",
                gateConn,
                gateTx
            )
        )
        {
            await holdGateCmd.ExecuteNonQueryAsync();
        }

        var phase2PurgeTask = Task.Run(async () =>
        {
            await using var sweepScope = host.Provider.CreateAsyncScope();
            var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            return await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        });

        await using (var monitorConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await monitorConn.OpenAsync();
            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!phase2PurgeTask.IsCompleted)
            {
                await using var checkCmd = new NpgsqlCommand(
                    $"""
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks
                        WHERE locktype = 'advisory'
                          AND objid = {advisoryLockKey.ToString(CultureInfo.InvariantCulture)}
                          AND NOT granted
                    );
                    """,
                    monitorConn
                );
                if ((bool)(await checkCmd.ExecuteScalarAsync(waitCts.Token))!)
                {
                    break;
                }

                await Task.Yield();
            }

            phase2PurgeTask
                .IsCompleted.Should()
                .BeFalse("Statement 2 must pause on the advisory gate");

            var insertTask = Task.Run(async () =>
            {
                await using var conn = new NpgsqlConnection(host.Database.AdminConnectionString);
                await conn.OpenAsync();
                try
                {
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO public.parity_tc_leaves ("Id", "MiddleId", "Anchor")
                        VALUES (200, 20, '2026-06-28T00:00:00Z');
                        """,
                        conn
                    );
                    await cmd.ExecuteNonQueryAsync();
                    return (Inserted: true, SqlState: (string?)null);
                }
                catch (PostgresException ex)
                {
                    return (Inserted: false, SqlState: (string?)ex.SqlState);
                }
            });

            var insertBlockedOnMiddle = false;
            while (!insertTask.IsCompleted)
            {
                await using var checkInsertCmd = new NpgsqlCommand(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks l
                        JOIN pg_stat_activity a ON a.pid = l.pid
                        WHERE NOT l.granted
                          AND a.query LIKE '%parity_tc_leaves%'
                    );
                    """,
                    monitorConn
                );
                if ((bool)(await checkInsertCmd.ExecuteScalarAsync(waitCts.Token))!)
                {
                    insertBlockedOnMiddle = true;
                    break;
                }

                await Task.Yield();
            }

            insertBlockedOnMiddle
                .Should()
                .BeTrue("grandchild INSERT must block on middle's FOR UPDATE lock");

            await gateTx.CommitAsync();

            var phase2Result = await phase2PurgeTask;
            var insertOutcome = await insertTask;

            phase2Result.EntityFailures.Should().BeEmpty();
            var phase2ParentCount = phase2Result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TransitiveParent))
                .Subject;
            phase2ParentCount.Affected.Should().Be(1);
            insertOutcome.Inserted.Should().BeFalse();
            insertOutcome.SqlState.Should().Be(PostgresErrorCodes.ForeignKeyViolation);
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_parents"
            )
        )
            .Should()
            .BeEmpty();
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_middles"
            )
        )
            .Should()
            .BeEmpty();
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tc_leaves"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Tpt_two_level_unmarked_descendant_locks_intermediate_table_root_to_leaf_before_blocking_check()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TptTwoLevelDescendantParityDbContext>(
            new StaticRuleProvider(("parity-tpt-2lvl-base", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        await ExecuteSqlAsync(
            host.Database.MigratorConnectionString,
            """
            CREATE TABLE public.parity_tpt_2lvl_leaf_refs (
                "Id" integer PRIMARY KEY,
                "LeafId" integer NOT NULL
                    REFERENCES public.parity_tpt_2lvl_leaves ("Id") ON DELETE RESTRICT
            );
            INSERT INTO public.parity_tpt_2lvl_bases ("Id", "Anchor")
            VALUES (1, '2026-06-01T00:00:00Z');
            INSERT INTO public.parity_tpt_2lvl_mids ("Id", "MidTag")
            VALUES (1, 'mid');
            """
        );

        // Prime readiness before driving the concurrent leaf + referrer insert interleaving.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        // Hold an uncommitted INSERT into the leaf descendant (which acquires FOR KEY SHARE on
        // parity_tpt_2lvl_mids while leaving parity_tpt_2lvl_bases unlocked) plus an external
        // RESTRICT referrer on the leaf. The sweep must lock parity_tpt_2lvl_mids FOR UPDATE
        // before parity_tpt_2lvl_leaves, block on this tx, and after commit observe the referrer.
        await using (var insertConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await insertConn.OpenAsync();
            await using var insertTx = await insertConn.BeginTransactionAsync();
            await using (
                var insertCmd = new NpgsqlCommand(
                    """
                    INSERT INTO public.parity_tpt_2lvl_leaves ("Id", "LeafTag")
                    VALUES (1, 'leaf');
                    INSERT INTO public.parity_tpt_2lvl_leaf_refs ("Id", "LeafId")
                    VALUES (10, 1);
                    """,
                    insertConn,
                    insertTx
                )
            )
            {
                await insertCmd.ExecuteNonQueryAsync();
            }

            var purgeTask = Task.Run(async () =>
            {
                await using var sweepScope = host.Provider.CreateAsyncScope();
                var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                return await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            });

            var waitedOnIntermediateDescendant = false;
            await using (
                var monitorConn = new NpgsqlConnection(host.Database.AdminConnectionString)
            )
            {
                await monitorConn.OpenAsync();
                using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                while (!purgeTask.IsCompleted)
                {
                    await using var checkCmd = new NpgsqlCommand(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM pg_locks l
                            JOIN pg_stat_activity a ON a.pid = l.pid
                            WHERE NOT l.granted
                              AND a.query LIKE '%parity_tpt_2lvl_mids%'
                              AND a.query LIKE '%FOR UPDATE OF d%'
                        );
                        """,
                        monitorConn
                    );
                    if ((bool)(await checkCmd.ExecuteScalarAsync(waitCts.Token))!)
                    {
                        waitedOnIntermediateDescendant = true;
                        break;
                    }

                    await Task.Yield();
                }
            }

            waitedOnIntermediateDescendant
                .Should()
                .BeTrue(
                    "TPT pre-classify locking must lock intermediate owned descendant mids first"
                );

            await insertTx.CommitAsync();

            var blockedResult = await purgeTask;
            blockedResult.EntityFailures.Should().BeEmpty();
            var blockedCount = blockedResult
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptTwoLevelBase))
                .Subject;
            blockedCount.Affected.Should().Be(0);
            blockedCount.BlockedCount.Should().Be(1);
        }

        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            "DELETE FROM public.parity_tpt_2lvl_leaf_refs WHERE \"Id\" = 10;"
        );

        var purgeResult = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        purgeResult.EntityFailures.Should().BeEmpty();
        var purgeCount = purgeResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TptTwoLevelBase))
            .Subject;
        purgeCount.Affected.Should().Be(1);
        purgeCount.BlockedCount.Should().Be(0);
    }

    [Fact]
    public async Task Partitioned_leaf_targeted_fk_blocks_only_target_partition_and_purges_sibling_partition()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<PartitionedParityDbContext>(
            new StaticRuleProvider(("parity-part", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        await ExecuteSqlAsync(
            host.Database.MigratorConnectionString,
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
            ALTER TABLE public.parity_partitioned_rows_2025
                ADD CONSTRAINT uq_parity_part_2025_id UNIQUE ("Id");
            CREATE TABLE public.parity_partitioned_rows_2026
                PARTITION OF public.parity_partitioned_rows
                FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z');
            CREATE TABLE public.parity_partitioned_leaf_only_refs (
                "Id" integer PRIMARY KEY,
                "ParentId" integer NOT NULL
                    REFERENCES public.parity_partitioned_rows_2025 ("Id") ON DELETE RESTRICT
            );
            INSERT INTO public.parity_partitioned_rows ("Id", "Anchor")
            VALUES
                (1, '2025-06-01T00:00:00Z'),
                (1, '2026-01-15T00:00:00Z');
            INSERT INTO public.parity_partitioned_leaf_only_refs ("Id", "ParentId")
            VALUES (10, 1);
            """
        );

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        result.EntityFailures.Should().BeEmpty();
        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(PartitionedParityRow))
            .Subject;
        count.BlockedCount.Should().Be(1);
        count.Affected.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_partitioned_rows_2025"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_partitioned_rows_2026"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Partitioned_table_ctid_collision_deletes_only_due_unheld_row_across_partitions()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<PartitionedParityDbContext>(
            new StaticRuleProvider(("parity-part", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        await ExecuteSqlAsync(
            host.Database.MigratorConnectionString,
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
            CREATE TABLE public.parity_partitioned_rows_2026
                PARTITION OF public.parity_partitioned_rows
                FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z');

            -- Pair 1: both partitions receive ctid '(0,1)': 2025 row is due/unheld, 2026 row is
            -- not-due.
            -- Pair 2: both partitions receive ctid '(0,2)': 2025 row is due/unheld, 2026 row is
            -- due/held.
            INSERT INTO public.parity_partitioned_rows ("Id", "Anchor")
            VALUES
                (1, '2025-06-01T00:00:00Z'),
                (2, '2026-06-25T00:00:00Z'),
                (3, '2025-07-01T00:00:00Z'),
                (4, '2026-01-15T00:00:00Z');
            """
        );

        // Verify that the colliding rows actually share identical ctid values across partitions.
        var ctidsById = new Dictionary<int, string>();
        await using (var conn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                SELECT "Id", ctid::text
                FROM public.parity_partitioned_rows
                ORDER BY "Id";
                """,
                conn
            );
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                ctidsById[reader.GetInt32(0)] = reader.GetString(1);
            }
        }

        ctidsById[1].Should().Be("(0,1)");
        ctidsById[2].Should().Be("(0,1)");
        ctidsById[3].Should().Be("(0,2)");
        ctidsById[4].Should().Be("(0,2)");

        // Place an active hold on row 4 (ctid '(0,2)' in the 2026 partition).
        var heldAnchor = new DateTimeOffset(2026, 1, 15, 0, 0, 0, TimeSpan.Zero);
        var holdOutcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_partitionedEntityId, null, 4, heldAnchor),
                "held row with colliding ctid"
            )
        );
        holdOutcome.Should().Be(PlaceHoldOutcome.Placed);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(PartitionedParityRow))
            .Subject;
        count.Affected.Should().Be(2);
        count.HeldCount.Should().Be(1);
        count.RetainedCount.Should().Be(1);
        count.SkippedCount.Should().Be(0);
        count.DeferredCount.Should().Be(0);

        var remainingIds = await ReadRemainingIdsAsync(
            host.Database.AdminConnectionString,
            "public",
            "parity_partitioned_rows"
        );
        remainingIds.Should().Equal(2, 4);
    }

    [Fact]
    public async Task Tpc_abstract_base_aggregates_counts_and_single_summary_across_concrete_tables()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TpcParityDbContext>(
            new StaticRuleProvider(("parity-tpc-base", rule)),
            options => options.SingleTenant().BatchSize(2),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TpcParityAlpha>()
            .AddRange([
                new TpcParityAlpha
                {
                    Id = 1,
                    Anchor = dueAnchor,
                    AlphaCode = "a-due",
                },
                new TpcParityAlpha
                {
                    Id = 2,
                    Anchor = dueAnchor,
                    AlphaCode = "a-held",
                },
                new TpcParityAlpha
                {
                    Id = 3,
                    Anchor = null,
                    AlphaCode = "a-null",
                },
                new TpcParityAlpha
                {
                    Id = 4,
                    Anchor = retainedAnchor,
                    AlphaCode = "a-kept",
                },
            ]);
        host.Context.Set<TpcParityBeta>()
            .AddRange([
                new TpcParityBeta
                {
                    Id = 11,
                    Anchor = dueAnchor,
                    BetaCode = "b-due",
                },
                new TpcParityBeta
                {
                    Id = 12,
                    Anchor = dueAnchor,
                    BetaCode = "b-held",
                },
                new TpcParityBeta
                {
                    Id = 13,
                    Anchor = null,
                    BetaCode = "b-null",
                },
                new TpcParityBeta
                {
                    Id = 14,
                    Anchor = retainedAnchor,
                    BetaCode = "b-kept",
                },
            ]);
        await host.Context.SaveChangesAsync();

        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tpcBaseEntityId, null, 2),
                    "hold alpha row"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tpcBaseEntityId, null, 12),
                    "hold beta row"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TpcParityBase))
            .Subject;
        count.Affected.Should().Be(2);
        count.HeldCount.Should().Be(2);
        count.NullAnchorCount.Should().Be(2);
        count.RetainedCount.Should().Be(2);
        count.SkippedCount.Should().Be(0);
        count.DeferredCount.Should().Be(0);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_alpha"
            )
        )
            .Should()
            .Equal(2, 3, 4);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_beta"
            )
        )
            .Should()
            .Equal(12, 13, 14);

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
                        _tpcBaseEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-tpc-base",
                        "purge",
                        Affected: 2,
                        Held: 2,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 2,
                        ExpectedRecordKeys: ["1", "11"]
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    [Fact]
    public async Task Tpc_concrete_table_lock_timeout_defers_blocked_table_and_sweeps_remaining_concrete_table()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TpcParityDbContext>(
            new StaticRuleProvider(("parity-tpc-base", rule)),
            options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(100)),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TpcParityAlpha>()
            .Add(
                new TpcParityAlpha
                {
                    Id = 1,
                    Anchor = dueAnchor,
                    AlphaCode = "a-blocked",
                }
            );
        host.Context.Set<TpcParityBeta>()
            .Add(
                new TpcParityBeta
                {
                    Id = 11,
                    Anchor = dueAnchor,
                    BetaCode = "b-swept",
                }
            );
        await host.Context.SaveChangesAsync();

        // Prime readiness before locking parity_tpc_alpha.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        await using (var blockerConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await using (
                var lockCmd = new NpgsqlCommand(
                    "LOCK TABLE public.parity_tpc_alpha IN ACCESS EXCLUSIVE MODE;",
                    blockerConn,
                    blockerTx
                )
            )
            {
                await lockCmd.ExecuteNonQueryAsync();
            }

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            var count = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TpcParityBase))
                .Subject;
            count.DeferredCount.Should().Be(1);
            count.Affected.Should().Be(1);

            await blockerTx.RollbackAsync();
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_alpha"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_beta"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Tpt_dual_marked_sweep_respects_holds_on_base_and_subtype_and_deletes_leaf_to_root()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TptDualMarkedParityDbContext>(
            new StaticRuleProvider(("parity-tpt-base", rule), ("parity-tpt-marked-child", rule)),
            options => options.SingleTenant().BatchSize(2),
            clock: new FixedTimeProvider(asOf)
        );

        // Enforce RESTRICT on both TPT inheritance FKs so deleting parent before child fails with
        // 23503, proving strict leaf-to-root deletion order.
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            ALTER TABLE public.parity_tpt_unmarked_children
                DROP CONSTRAINT "FK_parity_tpt_unmarked_children_parity_tpt_bases_Id",
                ADD CONSTRAINT "FK_parity_tpt_unmarked_children_parity_tpt_bases_Id"
                    FOREIGN KEY ("Id") REFERENCES public.parity_tpt_bases ("Id") ON DELETE RESTRICT;
            ALTER TABLE public.parity_tpt_marked_children
                DROP CONSTRAINT "FK_parity_tpt_marked_children_parity_tpt_bases_Id",
                ADD CONSTRAINT "FK_parity_tpt_marked_children_parity_tpt_bases_Id"
                    FOREIGN KEY ("Id") REFERENCES public.parity_tpt_bases ("Id") ON DELETE RESTRICT;
            """
        );

        host.Context.Set<TptParityBase>()
            .AddRange([
                new TptParityBase { Id = 1, Anchor = dueAnchor },
                new TptParityBase { Id = 2, Anchor = dueAnchor },
                new TptParityBase { Id = 3, Anchor = retainedAnchor },
                new TptParityUnmarkedChild
                {
                    Id = 4,
                    Anchor = dueAnchor,
                    Note = "unmarked-due",
                },
                new TptParityUnmarkedChild
                {
                    Id = 5,
                    Anchor = dueAnchor,
                    Note = "unmarked-held",
                },
                new TptParityBase { Id = 6, Anchor = null },
                new TptParityMarkedChild
                {
                    Id = 10,
                    Anchor = dueAnchor,
                    Badge = "marked-due",
                },
                new TptParityMarkedChild
                {
                    Id = 11,
                    Anchor = dueAnchor,
                    Badge = "marked-held",
                },
                new TptParityMarkedChild
                {
                    Id = 12,
                    Anchor = retainedAnchor,
                    Badge = "marked-kept",
                },
                new TptParityMarkedChild
                {
                    Id = 13,
                    Anchor = null,
                    Badge = "marked-null",
                },
            ]);
        await host.Context.SaveChangesAsync();

        // Place holds under each row's owning entity id.
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tptBaseEntityId, null, 2),
                    "hold base row"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tptBaseEntityId, null, 5),
                    "hold unmarked child under base"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tptMarkedChildEntityId, null, 11),
                    "hold marked child under subtype"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var baseCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TptParityBase))
            .Subject;
        baseCount.Affected.Should().Be(2);
        baseCount.HeldCount.Should().Be(2);
        baseCount.NullAnchorCount.Should().Be(1);
        baseCount.RetainedCount.Should().Be(1);
        baseCount.DeferredCount.Should().Be(0);

        var markedCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TptParityMarkedChild))
            .Subject;
        markedCount.Affected.Should().Be(1);
        markedCount.HeldCount.Should().Be(1);
        markedCount.NullAnchorCount.Should().Be(1);
        markedCount.RetainedCount.Should().Be(1);
        markedCount.DeferredCount.Should().Be(0);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_bases"
            )
        )
            .Should()
            .Equal(2, 3, 5, 6, 11, 12, 13);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_unmarked_children"
            )
        )
            .Should()
            .Equal(5);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_marked_children"
            )
        )
            .Should()
            .Equal(11, 12, 13);
    }

    [Fact]
    public async Task Tph_dual_marked_sweep_isolates_counts_holds_and_deletes_by_discriminator()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TphDualMarkedParityDbContext>(
            new StaticRuleProvider(("parity-tph-dual-base", rule), ("parity-tph-dual-child", rule)),
            options => options.SingleTenant().BatchSize(2),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TphDualParityBase>()
            .AddRange([
                new TphDualParityBase { Id = 1, Anchor = dueAnchor },
                new TphDualParityBase { Id = 2, Anchor = dueAnchor },
                new TphDualParityBase { Id = 3, Anchor = null },
                new TphDualParityUnmarkedLeaf
                {
                    Id = 4,
                    Anchor = dueAnchor,
                    Note = "leaf-due",
                },
                new TphDualParityUnmarkedLeaf
                {
                    Id = 5,
                    Anchor = retainedAnchor,
                    Note = "leaf-kept",
                },
                new TphDualParityMarkedChild
                {
                    Id = 10,
                    Anchor = dueAnchor,
                    Badge = "child-due",
                },
                new TphDualParityMarkedChild
                {
                    Id = 11,
                    Anchor = dueAnchor,
                    Badge = "child-held",
                },
                new TphDualParityMarkedChild
                {
                    Id = 12,
                    Anchor = null,
                    Badge = "child-null",
                },
                new TphDualParityMarkedChild
                {
                    Id = 13,
                    Anchor = retainedAnchor,
                    Badge = "child-kept",
                },
            ]);
        await host.Context.SaveChangesAsync();

        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tphDualBaseEntityId, null, 2),
                    "hold base row"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tphDualChildEntityId, null, 11),
                    "hold marked child row"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var baseCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TphDualParityBase))
            .Subject;
        baseCount.Affected.Should().Be(2);
        baseCount.HeldCount.Should().Be(1);
        baseCount.NullAnchorCount.Should().Be(1);
        baseCount.RetainedCount.Should().Be(1);
        baseCount.SkippedCount.Should().Be(0);
        baseCount.DeferredCount.Should().Be(0);

        var childCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TphDualParityMarkedChild))
            .Subject;
        childCount.Affected.Should().Be(1);
        childCount.HeldCount.Should().Be(1);
        childCount.NullAnchorCount.Should().Be(1);
        childCount.RetainedCount.Should().Be(1);
        childCount.SkippedCount.Should().Be(0);
        childCount.DeferredCount.Should().Be(0);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tph_dual_rows"
            )
        )
            .Should()
            .Equal(2, 3, 5, 11, 12, 13);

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
                        _tphDualBaseEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-tph-dual-base",
                        "purge",
                        Affected: 2,
                        Held: 1,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 1,
                        ExpectedRecordKeys: ["1", "4"]
                    ),
                    new ExpectedEntitySummary(
                        _tphDualChildEntityId.ToString("D", CultureInfo.InvariantCulture),
                        "parity-tph-dual-child",
                        "purge",
                        Affected: 1,
                        Held: 1,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 1,
                        ExpectedRecordKeys: ["10"]
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    [Fact]
    public async Task Tph_unmapped_abstract_has_no_discriminator_base_with_retained_child_sweeps_with_zero_counts()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TphNoDiscEmptyBaseParityDbContext>(
            new StaticRuleProvider(
                ("parity-tph-nodisc-base", rule),
                ("parity-tph-nodisc-child", rule)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TphNoDiscEmptyChild>()
            .AddRange([
                new TphNoDiscEmptyChild { Id = 1, Anchor = dueAnchor },
                new TphNoDiscEmptyChild { Id = 2, Anchor = retainedAnchor },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var baseCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TphNoDiscEmptyBase))
            .Subject;
        baseCount.Affected.Should().Be(0);
        baseCount.HeldCount.Should().Be(0);
        baseCount.NullAnchorCount.Should().Be(0);
        baseCount.RetainedCount.Should().Be(0);
        baseCount.DeferredCount.Should().Be(0);

        var childCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TphNoDiscEmptyChild))
            .Subject;
        childCount.Affected.Should().Be(1);
        childCount.RetainedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tph_nodisc_rows"
            )
        )
            .Should()
            .Equal(2);
    }

    [Fact]
    public async Task Tph_abstract_base_with_all_concrete_subtypes_separately_retained_sweeps_with_zero_counts()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TphEmptyOwnerParityDbContext>(
            new StaticRuleProvider(("parity-tph-base", rule), ("parity-tph-derived", rule)),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TphParityDerived>()
            .AddRange([
                new TphParityDerived
                {
                    Id = 1,
                    Anchor = dueAnchor,
                    Tag = "due",
                },
                new TphParityDerived
                {
                    Id = 2,
                    Anchor = retainedAnchor,
                    Tag = "kept",
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var baseCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TphParityBase))
            .Subject;
        baseCount.Affected.Should().Be(0);
        baseCount.HeldCount.Should().Be(0);
        baseCount.RetainedCount.Should().Be(0);

        var derivedCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TphParityDerived))
            .Subject;
        derivedCount.Affected.Should().Be(1);
        derivedCount.RetainedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tph_rows"
            )
        )
            .Should()
            .Equal(2);
    }

    [Fact]
    public async Task Tpc_abstract_base_with_all_concrete_subtypes_separately_retained_sweeps_with_zero_counts()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TpcEmptyOwnerParityDbContext>(
            new StaticRuleProvider(
                ("parity-tpc-empty-base", rule),
                ("parity-tpc-empty-derived", rule)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TpcEmptyOwnerDerived>()
            .AddRange([
                new TpcEmptyOwnerDerived
                {
                    Id = 1,
                    Anchor = dueAnchor,
                    Tag = "due",
                },
                new TpcEmptyOwnerDerived
                {
                    Id = 2,
                    Anchor = retainedAnchor,
                    Tag = "kept",
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        var baseCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TpcEmptyOwnerBase))
            .Subject;
        baseCount.Affected.Should().Be(0);
        baseCount.HeldCount.Should().Be(0);
        baseCount.RetainedCount.Should().Be(0);
        baseCount.DeferredCount.Should().Be(0);

        var derivedCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TpcEmptyOwnerDerived))
            .Subject;
        derivedCount.Affected.Should().Be(1);
        derivedCount.RetainedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpc_empty_derived"
            )
        )
            .Should()
            .Equal(2);
    }

    [Fact]
    public async Task Tpt_non_due_count_lock_timeout_55P03_defers_blocked_entity()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TptDualMarkedParityDbContext>(
            new StaticRuleProvider(("parity-tpt-base", rule), ("parity-tpt-marked-child", null)),
            options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(100)),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TptParityBase>()
            .Add(new TptParityBase { Id = 1, Anchor = asOf.AddDays(-20) });
        await host.Context.SaveChangesAsync();

        // Prime readiness before holding an ACCESS EXCLUSIVE lock on parity_tpt_bases.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        await using (var blockerConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await using (
                var lockCmd = new NpgsqlCommand(
                    "LOCK TABLE public.parity_tpt_bases IN ACCESS EXCLUSIVE MODE;",
                    blockerConn,
                    blockerTx
                )
            )
            {
                await lockCmd.ExecuteNonQueryAsync();
            }

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

            var count = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptParityBase))
                .Subject;
            count.DeferredCount.Should().Be(1);
            count.Affected.Should().Be(0);

            await blockerTx.RollbackAsync();
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_bases"
            )
        )
            .Should()
            .Equal(1);
    }

    [Fact]
    public async Task Tpt_batch_delete_lock_timeout_55P03_defers_locked_batch_and_rolls_back()
    {
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<TptDualMarkedParityDbContext>(
            new StaticRuleProvider(("parity-tpt-base", rule), ("parity-tpt-marked-child", null)),
            options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(100)),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TptParityBase>()
            .AddRange([
                new TptParityUnmarkedChild
                {
                    Id = 1,
                    Anchor = asOf.AddDays(-20),
                    Note = "blocked-in-batch-delete",
                },
                new TptParityBase { Id = 2, Anchor = asOf.AddDays(-2) },
            ]);
        await host.Context.SaveChangesAsync();

        // Prime readiness before locking the owned descendant table only. CountTptNonDueRowsAsync
        // and Statement 1 touch only parity_tpt_bases and parity_tpt_marked_children, so 55P03
        // fires inside ExecuteTptBatchAsync during leaf-to-root deletion.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        await using (var blockerConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await using (
                var lockCmd = new NpgsqlCommand(
                    "LOCK TABLE public.parity_tpt_unmarked_children IN ACCESS EXCLUSIVE MODE;",
                    blockerConn,
                    blockerTx
                )
            )
            {
                await lockCmd.ExecuteNonQueryAsync();
            }

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

            var count = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TptParityBase))
                .Subject;
            count.DeferredCount.Should().Be(1);
            count.Affected.Should().Be(0);
            count.RetainedCount.Should().Be(1);

            await blockerTx.RollbackAsync();
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_bases"
            )
        )
            .Should()
            .Equal(1, 2);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_tpt_unmarked_children"
            )
        )
            .Should()
            .Equal(1);
    }

    [Fact]
    public async Task Tpt_multi_tenant_sweep_scopes_base_and_subtype_rows_to_requested_tenant()
    {
        var tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var tenantB = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var asOf = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-20);
        var retainedAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<MultiTenantTptParityDbContext>(
            new StaticRuleProvider(("parity-mt-tpt-base", rule), ("parity-mt-tpt-child", rule)),
            options => options.MultiTenant("TenantId"),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<MultiTenantTptBase>()
            .AddRange([
                new MultiTenantTptBase
                {
                    Id = 1,
                    TenantId = tenantA,
                    Anchor = dueAnchor,
                },
                new MultiTenantTptBase
                {
                    Id = 2,
                    TenantId = tenantA,
                    Anchor = retainedAnchor,
                },
                new MultiTenantTptBase
                {
                    Id = 3,
                    TenantId = tenantB,
                    Anchor = dueAnchor,
                },
                new MultiTenantTptBase
                {
                    Id = 4,
                    TenantId = tenantB,
                    Anchor = retainedAnchor,
                },
                new MultiTenantTptMarkedChild
                {
                    Id = 10,
                    TenantId = tenantA,
                    Anchor = dueAnchor,
                    Badge = "a-due",
                },
                new MultiTenantTptMarkedChild
                {
                    Id = 11,
                    TenantId = tenantA,
                    Anchor = retainedAnchor,
                    Badge = "a-kept",
                },
                new MultiTenantTptMarkedChild
                {
                    Id = 12,
                    TenantId = tenantB,
                    Anchor = dueAnchor,
                    Badge = "b-due",
                },
                new MultiTenantTptMarkedChild
                {
                    Id = 13,
                    TenantId = tenantB,
                    Anchor = retainedAnchor,
                    Badge = "b-kept",
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(tenantA), asOf)
        );

        var baseCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(MultiTenantTptBase))
            .Subject;
        baseCount.TenantId.Should().Be(tenantA);
        baseCount.Affected.Should().Be(1);
        baseCount.RetainedCount.Should().Be(1);

        var childCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(MultiTenantTptMarkedChild))
            .Subject;
        childCount.TenantId.Should().Be(tenantA);
        childCount.Affected.Should().Be(1);
        childCount.RetainedCount.Should().Be(1);

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_mt_tpt_bases"
            )
        )
            .Should()
            .Equal(2, 3, 4, 11, 12, 13);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_mt_tpt_children"
            )
        )
            .Should()
            .Equal(11, 12, 13);
    }

    [Fact]
    public async Task Future_asOf_with_hold_expiring_between_clock_timestamp_and_asOf_counts_held_without_CH001()
    {
        var now = DateTimeOffset.UtcNow;
        var futureAsOf = now.AddDays(30);
        var holdExpiresAt = now.AddDays(5);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", null),
                ("parity-uns", null)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(futureAsOf)
        );

        host.Context.Set<TimestampParityRow>()
            .Add(new TimestampParityRow { Id = 1, Anchor = now.AddDays(-60) });
        await host.Context.SaveChangesAsync();

        var placeOutcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_timestampEntityId, null, 1),
                "expires between clock_timestamp() and future asOf",
                holdExpiresAt
            )
        );
        placeOutcome.Should().Be(PlaceHoldOutcome.Placed);

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(futureAsOf));

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TimestampParityRow))
            .Subject;
        count.HeldCount.Should().Be(1);
        count.Affected.Should().Be(0);
        count.SkippedCount.Should().Be(0);
        count.DeferredCount.Should().Be(0);

        var remainingIds = await ReadRemainingIdsAsync(
            host.Database.AdminConnectionString,
            "public",
            "parity_timestamp_rows"
        );
        remainingIds.Should().Equal(1);
    }

    [Fact]
    public async Task Concurrent_update_to_non_due_anchor_before_for_update_lock_is_not_deleted()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-30);
        var nonDueAnchor = asOf.AddDays(-2);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", null),
                ("parity-uns", null)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TimestampParityRow>()
            .AddRange([
                new TimestampParityRow { Id = 1, Anchor = dueAnchor },
                new TimestampParityRow { Id = 2, Anchor = dueAnchor },
            ]);
        await host.Context.SaveChangesAsync();

        // Prime readiness before installing the test-only RLS gate that pauses Statement 1 after
        // PostgreSQL takes its READ COMMITTED snapshot and before FOR UPDATE OF t locks the rows.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        const long advisoryLockKey = 99887766;
        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            $"""
            CREATE OR REPLACE FUNCTION public.parity_epq_gate()
            RETURNS boolean
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF current_query() LIKE '%FOR UPDATE OF t SKIP LOCKED%'
                   AND COALESCE(current_setting('cohort_test.epq_gated', true), '') <> '1' THEN
                    PERFORM set_config('cohort_test.epq_gated', '1', true);
                    PERFORM pg_advisory_lock_shared({advisoryLockKey.ToString(
                CultureInfo.InvariantCulture
            )});
                    PERFORM pg_advisory_unlock_shared({advisoryLockKey.ToString(
                CultureInfo.InvariantCulture
            )});
                END IF;
                RETURN true;
            END;
            $$;

            ALTER TABLE public.parity_timestamp_rows ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.parity_timestamp_rows FORCE ROW LEVEL SECURITY;
            CREATE POLICY parity_epq_all ON public.parity_timestamp_rows
                FOR ALL USING (true) WITH CHECK (true);
            CREATE POLICY parity_epq_select ON public.parity_timestamp_rows
                AS RESTRICTIVE FOR SELECT USING (public.parity_epq_gate());
            """
        );

        await using var updaterConn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await updaterConn.OpenAsync();
        await using var updaterTx = await updaterConn.BeginTransactionAsync();

        await using (
            var holdGateCmd = new NpgsqlCommand(
                $"SELECT pg_advisory_xact_lock({advisoryLockKey.ToString(CultureInfo.InvariantCulture)});",
                updaterConn,
                updaterTx
            )
        )
        {
            await holdGateCmd.ExecuteNonQueryAsync();
        }

        var sweepTask = Task.Run(async () =>
        {
            await using var sweepScope = host.Provider.CreateAsyncScope();
            var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            return await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        });

        await using (var monitorConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await monitorConn.OpenAsync();
            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (true)
            {
                await using var checkCmd = new NpgsqlCommand(
                    $"""
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks
                        WHERE locktype = 'advisory'
                          AND objid = {advisoryLockKey.ToString(CultureInfo.InvariantCulture)}
                          AND NOT granted
                    );
                    """,
                    monitorConn
                );
                var isWaiting = (bool)(await checkCmd.ExecuteScalarAsync(waitCts.Token))!;
                if (isWaiting)
                {
                    break;
                }

                await Task.Yield();
            }
        }

        // Commit the non-due update after Statement 1 has taken its snapshot, releasing the gate
        // so FOR UPDATE OF t evaluates the updated tuple under EvalPlanQual.
        await using (
            var updateCmd = new NpgsqlCommand(
                """
                UPDATE public.parity_timestamp_rows
                SET "Anchor" = @nonDue
                WHERE "Id" = 1;
                """,
                updaterConn,
                updaterTx
            )
        )
        {
            updateCmd.Parameters.AddWithValue("nonDue", nonDueAnchor);
            await updateCmd.ExecuteNonQueryAsync();
        }

        await updaterTx.CommitAsync();

        var result = await sweepTask;

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TimestampParityRow))
            .Subject;
        count.Affected.Should().Be(1);

        var remaining = await ReadRemainingIdsAsync(
            host.Database.AdminConnectionString,
            "public",
            "parity_timestamp_rows"
        );
        remaining.Should().Equal(1);
    }

    [Fact]
    public async Task Concurrent_PlaceHold_and_Purge_under_read_committed_never_raises_CH001_and_preserves_durable_invariant()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-30);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", null),
                ("parity-uns", null)
            ),
            options => options.SingleTenant().BatchSize(1),
            clock: new FixedTimeProvider(asOf)
        );

        // Prime readiness before racing PlaceHold and Purge across separate scopes.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        for (var round = 1; round <= 12; round++)
        {
            var rowId = round;
            await ExecuteSqlAsync(
                host.Database.AdminConnectionString,
                $"""
                DELETE FROM public.retention_holds;
                DELETE FROM public.parity_timestamp_rows;
                INSERT INTO public.parity_timestamp_rows ("Id", "Anchor")
                VALUES ({rowId.ToString(CultureInfo.InvariantCulture)}, '2025-05-31T00:00:00Z');
                """
            );

            using var barrier = new Barrier(2);

            var purgeTask = Task.Run(async () =>
            {
                await using var sweepScope = host.Provider.CreateAsyncScope();
                var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                barrier.SignalAndWait();
                return await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            });

            var placeTask = Task.Run(async () =>
            {
                await using var holdScope = host.Provider.CreateAsyncScope();
                var holds = holdScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                barrier.SignalAndWait();
                return await holds.PlaceAsync(
                    new PlaceHoldRequest(
                        Guid.NewGuid(),
                        RetainedRow.ForKey(_timestampEntityId, null, rowId),
                        $"concurrent race round {rowId}"
                    )
                );
            });

            var sweepResult = await purgeTask;
            var placeOutcome = await placeTask;

            var count = sweepResult
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TimestampParityRow))
                .Subject;
            var remainingIds = await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_timestamp_rows"
            );

            if (placeOutcome == PlaceHoldOutcome.Placed)
            {
                remainingIds.Should().Equal(rowId);
                count.Affected.Should().Be(0);
                (count.HeldCount + count.SkippedCount).Should().Be(1);
            }
            else
            {
                placeOutcome.Should().Be(PlaceHoldOutcome.RowNotFound);
                remainingIds.Should().BeEmpty();
                count.Affected.Should().Be(1);
                count.HeldCount.Should().Be(0);
            }
        }
    }

    [Fact]
    public async Task Lock_contention_with_composite_pk_and_small_batches_accounts_skipped_rows_and_advances_keyset_pagination()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var dueAnchor = asOf.AddDays(-30);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<CompositeParityDbContext>(
            new StaticRuleProvider(("parity-composite", rule)),
            options => options.SingleTenant().BatchSize(2),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<CompositeParityRow>()
            .AddRange([
                new CompositeParityRow
                {
                    PartA = 1,
                    PartB = "a",
                    Anchor = dueAnchor,
                },
                new CompositeParityRow
                {
                    PartA = 1,
                    PartB = "b",
                    Anchor = dueAnchor,
                },
                new CompositeParityRow
                {
                    PartA = 2,
                    PartB = "a",
                    Anchor = dueAnchor,
                },
                new CompositeParityRow
                {
                    PartA = 2,
                    PartB = "b",
                    Anchor = dueAnchor,
                },
                new CompositeParityRow
                {
                    PartA = 3,
                    PartB = "a",
                    Anchor = dueAnchor,
                },
                new CompositeParityRow
                {
                    PartA = 3,
                    PartB = "b",
                    Anchor = dueAnchor,
                },
            ]);
        await host.Context.SaveChangesAsync();

        // Prime readiness before holding row locks on a separate connection.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        await using (var lockerConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await lockerConn.OpenAsync();
            await using var lockerTx = await lockerConn.BeginTransactionAsync();

            // Lock one row in batch 1 and the entire batch 2 to prove all-locked windows still
            // advance composite-PK keyset pagination to batch 3 without spinning or dropping rows.
            await using (
                var lockCmd = new NpgsqlCommand(
                    """
                    SELECT "PartA", "PartB"
                    FROM public.parity_composite_rows
                    WHERE ("PartA" = 1 AND "PartB" = 'b')
                       OR ("PartA" = 2 AND "PartB" IN ('a', 'b'))
                    FOR UPDATE;
                    """,
                    lockerConn,
                    lockerTx
                )
            )
            {
                await using var reader = await lockCmd.ExecuteReaderAsync();
                var lockedCount = 0;
                while (await reader.ReadAsync())
                {
                    lockedCount++;
                }

                lockedCount.Should().Be(3);
            }

            var firstSweep = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
            var firstCount = firstSweep
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(CompositeParityRow))
                .Subject;
            firstCount.Affected.Should().Be(3);
            firstCount.SkippedCount.Should().Be(3);
            firstCount.DeferredCount.Should().Be(0);

            var remainingAfterFirst = await ReadRemainingCompositeKeysAsync(
                host.Database.AdminConnectionString
            );
            remainingAfterFirst.Should().Equal((1, "b"), (2, "a"), (2, "b"));

            await lockerTx.RollbackAsync();
        }

        // After lock release, a follow-up sweep retires the 3 previously skipped rows.
        var secondSweep = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        var secondCount = secondSweep
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(CompositeParityRow))
            .Subject;
        secondCount.Affected.Should().Be(3);
        secondCount.SkippedCount.Should().Be(0);
        secondCount.DeferredCount.Should().Be(0);

        (await ReadRemainingCompositeKeysAsync(host.Database.AdminConnectionString))
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Lock_timeout_55P03_defers_blocked_entity_and_retires_unrelated_entities()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", rule),
                ("parity-uns", null)
            ),
            options => options.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(100)),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TimestampParityRow>()
            .Add(new TimestampParityRow { Id = 1, Anchor = asOf.AddDays(-30) });
        host.Context.Set<DateOnlyParityRow>()
            .Add(new DateOnlyParityRow { Id = 10, Anchor = new DateOnly(2025, 5, 1) });
        await host.Context.SaveChangesAsync();

        // Prime readiness before holding an ACCESS EXCLUSIVE lock on parity_timestamp_rows.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        await using (var blockerConn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await using (
                var lockCmd = new NpgsqlCommand(
                    "LOCK TABLE public.parity_timestamp_rows IN ACCESS EXCLUSIVE MODE;",
                    blockerConn,
                    blockerTx
                )
            )
            {
                await lockCmd.ExecuteNonQueryAsync();
            }

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

            var blockedCount = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TimestampParityRow))
                .Subject;
            blockedCount.DeferredCount.Should().Be(1);
            blockedCount.Affected.Should().Be(0);

            var unrelatedCount = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(DateOnlyParityRow))
                .Subject;
            unrelatedCount.Affected.Should().Be(1);
            unrelatedCount.DeferredCount.Should().Be(0);

            await blockerTx.RollbackAsync();
        }

        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_timestamp_rows"
            )
        )
            .Should()
            .Equal(1);
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_dateonly_rows"
            )
        )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public async Task Caller_serializable_40001_propagates_original_PostgresException_instead_of_25P02()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", null),
                ("parity-uns", null)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TimestampParityRow>()
            .Add(new TimestampParityRow { Id = 1, Anchor = asOf.AddDays(-30) });
        await host.Context.SaveChangesAsync();

        // Prime readiness before entering the caller SERIALIZABLE transaction.
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf.AddYears(-1)));

        await using var callerTx = await host.Context.Database.BeginTransactionAsync(
            IsolationLevel.Serializable
        );

        // Establish the SERIALIZABLE snapshot before a concurrent writer modifies the due row.
        var initialCount = await host.Context.Set<TimestampParityRow>().CountAsync();
        initialCount.Should().Be(1);

        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            UPDATE public.parity_timestamp_rows
            SET "Anchor" = "Anchor" - interval '1 second'
            WHERE "Id" = 1;
            """
        );

        var act = () => host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        var thrown = await act.Should().ThrowAsync<PostgresException>();
        thrown.Which.SqlState.Should().Be(PostgresErrorCodes.SerializationFailure);
        thrown.Which.SqlState.Should().NotBe(PostgresErrorCodes.InFailedSqlTransaction);

        await callerTx.RollbackAsync();
    }

    [Fact]
    public async Task RuleProvider_ResolveAsync_executes_inside_IRetentionExecutionScope_RunAsync()
    {
        var tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);
        var scope = new RecordingExecutionScope();
        var ruleProvider = new ScopeTrackingRuleProvider(
            scope,
            ("mt-tenanted", rule),
            ("mt-tenantless", rule)
        );

        await using var host = await CreateHostAsync<MultiTenantParityDbContext>(
            ruleProvider,
            options => options.MultiTenant("TenantId"),
            executionScope: scope
        );

        await host.Sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(tenantA), asOf)
        );
        await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

        ruleProvider
            .ObservedResolutions.Should()
            .Equal(
                (
                    "mt-tenanted",
                    true,
                    (RetentionExecutionContext?)new RetentionExecutionContext.Tenant(tenantA)
                ),
                (
                    "mt-tenantless",
                    true,
                    (RetentionExecutionContext?)
                        new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass)
                )
            );
    }

    [Fact]
    public async Task Unhandled_trigger_error_mid_sweep_rolls_back_batch_and_marks_run_failed()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        await using var host = await CreateHostAsync<ParityDbContext>(
            new StaticRuleProvider(
                ("parity-ts", rule),
                ("parity-date", null),
                ("parity-uns", null)
            ),
            options => options.SingleTenant(),
            clock: new FixedTimeProvider(asOf)
        );

        host.Context.Set<TimestampParityRow>()
            .Add(new TimestampParityRow { Id = 1, Anchor = asOf.AddDays(-30) });
        await host.Context.SaveChangesAsync();

        await ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            """
            CREATE OR REPLACE FUNCTION public.parity_fail_delete()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                RAISE EXCEPTION 'simulated mid-sweep trigger failure' USING ERRCODE = 'P0001';
            END;
            $$;

            CREATE TRIGGER parity_fail_delete_trg
                BEFORE DELETE ON public.parity_timestamp_rows
                FOR EACH ROW
                EXECUTE FUNCTION public.parity_fail_delete();
            """
        );

        var act = () => host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        var thrown = await act.Should().ThrowAsync<PostgresException>();
        thrown.Which.SqlState.Should().Be("P0001");

        // The batch rolled back so the row remains intact.
        (
            await ReadRemainingIdsAsync(
                host.Database.AdminConnectionString,
                "public",
                "parity_timestamp_rows"
            )
        )
            .Should()
            .Equal(1);

        // The retention_runs row was marked failed with a non-null completed_at.
        await using var conn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT status, completed_at FROM public.retention_runs;",
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        (await reader.ReadAsync()).Should().BeTrue();
        reader.GetString(0).Should().Be("failed");
        reader.IsDBNull(1).Should().BeFalse();
        (await reader.ReadAsync()).Should().BeFalse();
    }

    [Fact]
    public async Task Pgbouncer_transaction_pooling_retires_multiple_rows_with_BatchSize_1()
    {
        var asOf = new DateTimeOffset(2025, 6, 30, 0, 0, 0, TimeSpan.Zero);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);
        var dbName = await pgbouncer.CreateDatabaseAsync();

        try
        {
            var adminConnStr = pgbouncer.BuildAdminConnectionString(dbName);
            var pgbouncerConnStr = pgbouncer.BuildPgBouncerConnectionString(dbName);

            // Create schema on direct admin connection.
            await using (
                var setupContext = new ParityDbContext(
                    new DbContextOptionsBuilder<ParityDbContext>().UseNpgsql(adminConnStr).Options
                )
            )
            {
                await setupContext.Database.EnsureCreatedAsync();
                setupContext
                    .Set<TimestampParityRow>()
                    .AddRange([
                        new TimestampParityRow { Id = 1, Anchor = asOf.AddDays(-40) },
                        new TimestampParityRow { Id = 2, Anchor = asOf.AddDays(-35) },
                        new TimestampParityRow { Id = 3, Anchor = asOf.AddDays(-30) },
                        new TimestampParityRow { Id = 4, Anchor = asOf.AddDays(-25) },
                        new TimestampParityRow { Id = 5, Anchor = asOf.AddDays(-20) },
                        new TimestampParityRow { Id = 6, Anchor = asOf.AddDays(-15) }, // held
                        new TimestampParityRow { Id = 7, Anchor = asOf.AddDays(-2) }, // retained
                    ]);
                await setupContext.SaveChangesAsync();
            }

            var services = new ServiceCollection();
            services.AddDbContext<ParityDbContext>(options => options.UseNpgsql(pgbouncerConnStr));
            services.AddSingleton<TimeProvider>(new FixedTimeProvider(asOf));
            services.AddSingleton<IRetentionRuleProvider>(
                new StaticRuleProvider(
                    ("parity-ts", rule),
                    ("parity-date", null),
                    ("parity-uns", null)
                )
            );
            services.AddCohort<ParityDbContext>(options => options.SingleTenant().BatchSize(1));

            await using var provider = services.BuildServiceProvider();
            await using var scope = provider.CreateAsyncScope();
            var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

            var holdOutcome = await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_timestampEntityId, null, 6),
                    "held through pgbouncer"
                )
            );
            holdOutcome.Should().Be(PlaceHoldOutcome.Placed);

            var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));

            var count = result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(TimestampParityRow))
                .Subject;
            count.Affected.Should().Be(5);
            count.HeldCount.Should().Be(1);
            count.RetainedCount.Should().Be(1);
            count.SkippedCount.Should().Be(0);
            count.DeferredCount.Should().Be(0);

            (await ReadRemainingIdsAsync(adminConnStr, "public", "parity_timestamp_rows"))
                .Should()
                .Equal(6, 7);

            var ledgerJudge = new LedgerJudge(adminConnStr);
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
                            Affected: 5,
                            Held: 1,
                            Blocked: 0,
                            Deferred: 0,
                            NullAnchor: 0,
                            ExpectedRecordKeys: ["1", "2", "3", "4", "5"]
                        ),
                    ]
                )
            );
            judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
        }
        finally
        {
            await pgbouncer.DropDatabaseAsync(dbName);
        }
    }

    [Fact]
    public async Task Purge_before_delete_trigger_returning_null_excludes_suppressed_rows_from_run_rows_steps_and_tpt_partial_deletes_and_preserves_asOf_offset()
    {
        var callerOffset = TimeSpan.FromHours(2);
        var asOf = new DateTimeOffset(2026, 6, 30, 14, 30, 0, callerOffset);
        var dueAnchor = asOf.ToUniversalTime().AddDays(-20);
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);
        var cutoffUtc = asOf.ToUniversalTime().AddDays(-10);
        var cutoffDate = DateOnly.FromDateTime(cutoffUtc.UtcDateTime);

        // 1. SingleTable Purge with BEFORE DELETE trigger returning NULL on row 2, an
        //    IRetentionStep<TimestampParityRow>, and a non-UTC asOf offset.
        var singleTableObserved = new List<(int Id, DateTimeOffset AsOf)>();
        await using (
            var singleHost = await CreateHostAsync<ParityDbContext>(
                new StaticRuleProvider(("parity-ts", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf.ToUniversalTime()),
                configureServices: services =>
                {
                    services.AddSingleton(singleTableObserved);
                    services.AddRetirementStep<TimestampParityRow, RecordingTimestampPurgeStep>();
                }
            )
        )
        {
            singleHost
                .Context.Set<TimestampParityRow>()
                .AddRange([
                    new TimestampParityRow { Id = 1, Anchor = dueAnchor },
                    new TimestampParityRow { Id = 2, Anchor = dueAnchor },
                ]);
            await singleHost.Context.SaveChangesAsync();

            await ExecuteSqlAsync(
                singleHost.Database.MigratorConnectionString,
                """
                CREATE FUNCTION public.suppress_parity_ts_row_2()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    IF OLD."Id" = 2 THEN
                        RETURN NULL;
                    END IF;
                    RETURN OLD;
                END;
                $$;
                CREATE TRIGGER trg_suppress_parity_ts_row_2
                BEFORE DELETE ON public.parity_timestamp_rows
                FOR EACH ROW
                EXECUTE FUNCTION public.suppress_parity_ts_row_2();
                """
            );

            var readiness = singleHost.Services.GetRequiredService<ICohortReadiness>();
            var ledger = singleHost.Services.GetRequiredService<IRetentionRunLedger>();
            var purgeStore = singleHost.Services.GetRequiredService<IPurgeBatchStore>();

            var registry = await readiness.EnsureReadyAsync();
            var entity = registry.Entities.Single(e => e.EntityType == typeof(TimestampParityRow));
            var runId = await ledger.BeginRunAsync(
                registry.CohortSchema,
                tenantId: null,
                "sweep",
                asOf.ToUniversalTime()
            );

            var count = await purgeStore.ExecuteEntityAsync(
                registry.CohortSchema,
                runId,
                tenantId: null,
                asOf,
                new PurgeEntityWorkItem(entity, rule, cutoffUtc, cutoffDate, BlockingPaths: [])
            );

            count.Affected.Should().Be(1);

            (
                await ReadRemainingIdsAsync(
                    singleHost.Database.AdminConnectionString,
                    "public",
                    "parity_timestamp_rows"
                )
            )
                .Should()
                .Equal(2);

            (
                await ReadRunRowKeysAsync(
                    singleHost.Database.AdminConnectionString,
                    "public",
                    runId,
                    entity.EntityId
                )
            )
                .Should()
                .Equal("1");

            singleTableObserved.Should().ContainSingle();
            singleTableObserved[0].Id.Should().Be(1);
            singleTableObserved[0].AsOf.Should().Be(asOf);
            singleTableObserved[0].AsOf.Offset.Should().Be(callerOffset);
        }

        // 2. TPT Purge with BEFORE DELETE triggers returning NULL on both the owning table (row 2)
        //    and an owned descendant table (row 4), an IRetentionStep<TptParityBase>, and a
        //    non-UTC asOf offset — proving zero partial TPT descendant deletes and exact
        //    RETURNING-driven run-rows, step execution, and asOf offset preservation.
        var tptObserved = new List<(int Id, DateTimeOffset AsOf)>();
        await using (
            var tptHost = await CreateHostAsync<TptDualMarkedParityDbContext>(
                new StaticRuleProvider(("parity-tpt-base", rule)),
                options => options.SingleTenant(),
                clock: new FixedTimeProvider(asOf.ToUniversalTime()),
                configureServices: services =>
                {
                    services.AddSingleton(tptObserved);
                    services.AddRetirementStep<TptParityBase, RecordingTptBasePurgeStep>();
                }
            )
        )
        {
            tptHost
                .Context.Set<TptParityBase>()
                .AddRange([
                    new TptParityBase { Id = 1, Anchor = dueAnchor },
                    new TptParityUnmarkedChild
                    {
                        Id = 2,
                        Anchor = dueAnchor,
                        Note = "suppressed-on-base",
                    },
                    new TptParityUnmarkedChild
                    {
                        Id = 3,
                        Anchor = dueAnchor,
                        Note = "confirmed-derived",
                    },
                    new TptParityUnmarkedChild
                    {
                        Id = 4,
                        Anchor = dueAnchor,
                        Note = "suppressed-on-descendant",
                    },
                ]);
            await tptHost.Context.SaveChangesAsync();

            await ExecuteSqlAsync(
                tptHost.Database.MigratorConnectionString,
                """
                CREATE FUNCTION public.suppress_tpt_base_row_2()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    IF OLD."Id" = 2 THEN
                        RETURN NULL;
                    END IF;
                    RETURN OLD;
                END;
                $$;
                CREATE TRIGGER trg_suppress_tpt_base_row_2
                BEFORE DELETE ON public.parity_tpt_bases
                FOR EACH ROW
                EXECUTE FUNCTION public.suppress_tpt_base_row_2();

                CREATE FUNCTION public.suppress_tpt_desc_row_4()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    IF OLD."Id" = 4 THEN
                        RETURN NULL;
                    END IF;
                    RETURN OLD;
                END;
                $$;
                CREATE TRIGGER trg_suppress_tpt_desc_row_4
                BEFORE DELETE ON public.parity_tpt_unmarked_children
                FOR EACH ROW
                EXECUTE FUNCTION public.suppress_tpt_desc_row_4();
                """
            );

            var readiness = tptHost.Services.GetRequiredService<ICohortReadiness>();
            var ledger = tptHost.Services.GetRequiredService<IRetentionRunLedger>();
            var purgeStore = tptHost.Services.GetRequiredService<IPurgeBatchStore>();

            var registry = await readiness.EnsureReadyAsync();
            var entity = registry.Entities.Single(e => e.EntityType == typeof(TptParityBase));
            var runId = await ledger.BeginRunAsync(
                registry.CohortSchema,
                tenantId: null,
                "sweep",
                asOf.ToUniversalTime()
            );

            var count = await purgeStore.ExecuteEntityAsync(
                registry.CohortSchema,
                runId,
                tenantId: null,
                asOf,
                new PurgeEntityWorkItem(entity, rule, cutoffUtc, cutoffDate, BlockingPaths: [])
            );

            count.Affected.Should().Be(2);

            (
                await ReadRemainingIdsAsync(
                    tptHost.Database.AdminConnectionString,
                    "public",
                    "parity_tpt_bases"
                )
            )
                .Should()
                .Equal(2, 4);

            (
                await ReadRemainingIdsAsync(
                    tptHost.Database.AdminConnectionString,
                    "public",
                    "parity_tpt_unmarked_children"
                )
            )
                .Should()
                .Equal(2, 4);

            (
                await ReadRunRowKeysAsync(
                    tptHost.Database.AdminConnectionString,
                    "public",
                    runId,
                    entity.EntityId
                )
            )
                .Should()
                .Equal("1", "3");

            tptObserved.Select(x => x.Id).Should().Equal(1, 3);
            tptObserved.Should().OnlyContain(x => x.AsOf == asOf && x.AsOf.Offset == callerOffset);
        }
    }

    [Fact]
    public async Task TptSqlPlanBuilder_ResolveTptTableAlias_throws_for_unmatched_table()
    {
        await using var host = await CreateHostAsync<TptDualMarkedParityDbContext>(
            new StaticRuleProvider(),
            options => options.SingleTenant()
        );

        var readiness = host.Services.GetRequiredService<ICohortReadiness>();
        var registry = await readiness.EnsureReadyAsync();
        var entity = registry.Entities.Single(e => e.EntityType == typeof(TptParityMarkedChild));
        var hierarchy = entity.TptHierarchy!;

        TptSqlPlanBuilder
            .ResolveTptTableAlias(entity, hierarchy, entity.Schema, entity.TableName)
            .Should()
            .Be("t");
        TptSqlPlanBuilder
            .ResolveTptTableAlias(
                entity,
                hierarchy,
                hierarchy.AncestorTables[0].Schema,
                hierarchy.AncestorTables[0].TableName
            )
            .Should()
            .Be("a0");

        var act = () =>
            TptSqlPlanBuilder.ResolveTptTableAlias(entity, hierarchy, "public", "unrelated_table");
        act.Should().Throw<InvalidOperationException>();

        var owningBinding = TptSqlPlanBuilder.ResolveTptTargetBinding(
            entity,
            entity.Schema!,
            entity.TableName!,
            entity.Schema!,
            entity.TableName!
        );
        owningBinding.Should().Be(("p", string.Empty));

        var ancestorBinding = TptSqlPlanBuilder.ResolveTptTargetBinding(
            entity,
            entity.Schema!,
            entity.TableName!,
            hierarchy.AncestorTables[0].Schema,
            hierarchy.AncestorTables[0].TableName
        );
        ancestorBinding.Should().NotBeNull();
        ancestorBinding!.Value.Alias.Should().Be("tgt");
        ancestorBinding.Value.JoinClause.Should().Contain(hierarchy.AncestorTables[0].TableName);

        TptSqlPlanBuilder
            .ResolveTptTargetBinding(
                entity,
                entity.Schema!,
                entity.TableName!,
                "public",
                "unrelated_table"
            )
            .Should()
            .BeNull();
    }

    [Fact]
    public void ForeignKeyBlockingSql_BuildIntermediateLockStatements_emits_deterministic_order_by_before_for_update()
    {
        var path = new BlockingForeignKeyPath(
            TargetSchema: "public",
            TargetTable: "parents",
            TriggeringAction: ForeignKeyDeleteAction.Restrict,
            Hops:
            [
                new CascadePathHop(
                    ChildSchema: "public",
                    ChildTable: "middles",
                    ChildColumns: ["parent_id"],
                    ParentSchema: "public",
                    ParentTable: "parents",
                    ParentColumns: ["id"],
                    IsSelfReference: false
                ),
                new CascadePathHop(
                    ChildSchema: "public",
                    ChildTable: "sub_middles",
                    ChildColumns: ["middle_id"],
                    ParentSchema: "public",
                    ParentTable: "middles",
                    ParentColumns: ["id"],
                    IsSelfReference: false
                ),
                new CascadePathHop(
                    ChildSchema: "public",
                    ChildTable: "leaves",
                    ChildColumns: ["sub_middle_id"],
                    ParentSchema: "public",
                    ParentTable: "sub_middles",
                    ParentColumns: ["id"],
                    IsSelfReference: false
                ),
            ],
            LeafMatchesAllRows: true,
            LeafRetainedTphFilters: []
        );

        var statements = ForeignKeyBlockingSql.BuildIntermediateLockStatements(
            [path],
            "\"public\".\"parents\"",
            "lockedTableOids",
            "lockedCtids"
        );

        statements.Should().HaveCount(2);
        statements[0].Should().EndWith("ORDER BY h0.tableoid, h0.ctid FOR UPDATE OF h0;");
        statements[1].Should().EndWith("ORDER BY h1.tableoid, h1.ctid FOR UPDATE OF h1;");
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
        IRetentionExecutionScope? executionScope = null,
        Action<IServiceCollection>? configureServices = null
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
        configureServices?.Invoke(services);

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

    private static async Task<List<(int PartA, string PartB)>> ReadRemainingCompositeKeysAsync(
        string connectionString
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT "PartA", "PartB"
            FROM public.parity_composite_rows
            ORDER BY "PartA" ASC, "PartB" ASC;
            """,
            conn
        );
        var keys = new List<(int, string)>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            keys.Add((reader.GetInt32(0), reader.GetString(1)));
        }

        return keys;
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<List<string>> ReadRunRowKeysAsync(
        string connectionString,
        string cohortSchema,
        Guid runId,
        Guid entityId
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT record_key
            FROM "{cohortSchema}"."{CohortTableSchema.RetentionRunRowsTable}"
            WHERE run_id = @runId AND entity_id = @entityId
            ORDER BY record_key ASC;
            """,
            conn
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("entityId", entityId);

        var keys = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            keys.Add(reader.GetString(0));
        }

        return keys;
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

        public ServiceProvider Provider { get; } = provider;

        public TContext Context { get; } = context;

        public IServiceProvider Services => scope.ServiceProvider;

        public IRetentionSweep Sweep => scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        public IRetentionHolds Holds => scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await Provider.DisposeAsync();
            await Database.DisposeAsync();
        }
    }

    private sealed class RecordingTimestampPurgeStep(List<(int Id, DateTimeOffset At)> observed)
        : IRetentionStep<TimestampParityRow>
    {
        public Task ExecuteAsync(
            TimestampParityRow entity,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((entity.Id, context.At));
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingTptBasePurgeStep(List<(int Id, DateTimeOffset At)> observed)
        : IRetentionStep<TptParityBase>
    {
        public Task ExecuteAsync(
            TptParityBase entity,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((entity.Id, context.At));
            return Task.CompletedTask;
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

        public bool IsInsideScope { get; private set; }

        public RetentionExecutionContext? CurrentContext { get; private set; }

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> action,
            CancellationToken cancellationToken = default
        )
        {
            Contexts.Add(context);
            IsInsideScope = true;
            CurrentContext = context;
            try
            {
                await action();
            }
            finally
            {
                IsInsideScope = false;
                CurrentContext = null;
            }
        }
    }

    private sealed class ScopeTrackingRuleProvider(
        RecordingExecutionScope scope,
        params (string Category, RetentionRule? Rule)[] rules
    ) : IRetentionRuleProvider
    {
        private readonly Dictionary<string, RetentionRule?> _rules = rules.ToDictionary(
            r => r.Category,
            r => r.Rule,
            StringComparer.Ordinal
        );

        public List<(
            string Category,
            bool WasInsideScope,
            RetentionExecutionContext? Context
        )> ObservedResolutions { get; } = [];

        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        )
        {
            ObservedResolutions.Add((context.Category, scope.IsInsideScope, scope.CurrentContext));
            return Task.FromResult(_rules.GetValueOrDefault(context.Category));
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
    [Retain("parity-tph-base", "Anchor")]
    private abstract class TphParityBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000013")]
    [Retain("parity-tph-derived", "Anchor")]
    private sealed class TphParityDerived : TphParityBase
    {
        public string Tag { get; set; } = string.Empty;
    }

    private sealed class TphEmptyOwnerParityDbContext(
        DbContextOptions<TphEmptyOwnerParityDbContext> options
    ) : DbContext(options)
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

    [RetentionEntityId("d5000000-0000-0000-0000-000000000010")]
    [Retain("parity-tpc-base", "Anchor")]
    private abstract class TpcParityBase
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class TpcParityAlpha : TpcParityBase
    {
        public string AlphaCode { get; set; } = string.Empty;
    }

    private sealed class TpcParityBeta : TpcParityBase
    {
        public string BetaCode { get; set; } = string.Empty;
    }

    private sealed class TpcParityDbContext(DbContextOptions<TpcParityDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TpcParityBase>(entity =>
            {
                entity.UseTpcMappingStrategy();
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TpcParityAlpha>(entity =>
            {
                entity.ToTable("parity_tpc_alpha");
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TpcParityBeta>(entity =>
            {
                entity.ToTable("parity_tpc_beta");
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000011")]
    [Retain("parity-tpt-base", "Anchor")]
    private class TptParityBase
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class TptParityUnmarkedChild : TptParityBase
    {
        public string Note { get; set; } = string.Empty;
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000012")]
    [Retain("parity-tpt-marked-child", "Anchor")]
    private sealed class TptParityMarkedChild : TptParityBase
    {
        public string Badge { get; set; } = string.Empty;
    }

    private sealed class TptDualMarkedParityDbContext(
        DbContextOptions<TptDualMarkedParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptParityBase>(entity =>
            {
                entity.ToTable("parity_tpt_bases");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TptParityUnmarkedChild>(entity =>
            {
                entity.ToTable("parity_tpt_unmarked_children");
            });
            modelBuilder.Entity<TptParityMarkedChild>(entity =>
            {
                entity.ToTable("parity_tpt_marked_children");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000014")]
    [Retain("parity-tpt-ext-base", "Anchor")]
    private class TptExtFkBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TptExtFkDerived : TptExtFkBase
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class TptExternalReferrer
    {
        public int Id { get; set; }

        public int TargetId { get; set; }

        public TptExtFkBase Target { get; set; } = null!;
    }

    private sealed class TptExternalDescendantReferrer
    {
        public int Id { get; set; }

        public int DerivedTargetId { get; set; }

        public TptExtFkDerived DerivedTarget { get; set; } = null!;
    }

    private sealed class TptExternalFkParityDbContext(
        DbContextOptions<TptExternalFkParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptExtFkBase>(entity =>
            {
                entity.ToTable("parity_tpt_ext_bases");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TptExtFkDerived>(entity =>
            {
                entity.ToTable("parity_tpt_ext_derived");
            });
            modelBuilder.Entity<TptExternalReferrer>(entity =>
            {
                entity.ToTable("parity_tpt_ext_referrers");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(r => r.Target)
                    .WithMany()
                    .HasForeignKey(r => r.TargetId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<TptExternalDescendantReferrer>(entity =>
            {
                entity.ToTable("parity_tpt_ext_desc_referrers");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(r => r.DerivedTarget)
                    .WithMany()
                    .HasForeignKey(r => r.DerivedTargetId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000015")]
    [Retain("parity-tpt-assoc-base", "Anchor")]
    private class TptAssocFkBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public int? ParentId { get; set; }

        public TptAssocFkBase? Parent { get; set; }
    }

    private sealed class TptAssocFkDerived : TptAssocFkBase
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class TptAssociationFkParityDbContext(
        DbContextOptions<TptAssociationFkParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptAssocFkBase>(entity =>
            {
                entity.ToTable("parity_tpt_assoc_bases");
                entity.HasKey(e => e.Id);
                entity.HasOne(e => e.Parent).WithMany().HasForeignKey(e => e.ParentId);
            });
            modelBuilder.Entity<TptAssocFkDerived>(entity =>
            {
                entity.ToTable("parity_tpt_assoc_derived");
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
                entity
                    .HasOne(c => c.Parent)
                    .WithMany()
                    .HasForeignKey(c => c.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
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

    [RetentionEntityId("d5000000-0000-0000-0000-000000000009")]
    [Retain("parity-composite", "Anchor")]
    private sealed class CompositeParityRow
    {
        public int PartA { get; set; }

        public string PartB { get; set; } = string.Empty;

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class CompositeParityDbContext(
        DbContextOptions<CompositeParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<CompositeParityRow>(entity =>
            {
                entity.ToTable("parity_composite_rows");
                entity.HasKey(e => new { e.PartA, e.PartB });
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000016")]
    [Retain("parity-tpc-empty-base", "Anchor")]
    private abstract class TpcEmptyOwnerBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000017")]
    [Retain("parity-tpc-empty-derived", "Anchor")]
    private sealed class TpcEmptyOwnerDerived : TpcEmptyOwnerBase
    {
        public string Tag { get; set; } = string.Empty;
    }

    private sealed class TpcEmptyOwnerParityDbContext(
        DbContextOptions<TpcEmptyOwnerParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TpcEmptyOwnerBase>(entity =>
            {
                entity.UseTpcMappingStrategy();
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TpcEmptyOwnerDerived>(entity =>
            {
                entity.ToTable("parity_tpc_empty_derived");
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000018")]
    [Retain("parity-mt-tpt-base", "Anchor")]
    private class MultiTenantTptBase
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000019")]
    [Retain("parity-mt-tpt-child", "Anchor")]
    private sealed class MultiTenantTptMarkedChild : MultiTenantTptBase
    {
        public string Badge { get; set; } = string.Empty;
    }

    private sealed class MultiTenantTptParityDbContext(
        DbContextOptions<MultiTenantTptParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<MultiTenantTptBase>(entity =>
            {
                entity.ToTable("parity_mt_tpt_bases");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<MultiTenantTptMarkedChild>(entity =>
            {
                entity.ToTable("parity_mt_tpt_children");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000020")]
    [Retain("parity-tph-dual-base", "Anchor")]
    private class TphDualParityBase
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class TphDualParityUnmarkedLeaf : TphDualParityBase
    {
        public string Note { get; set; } = string.Empty;
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000021")]
    [Retain("parity-tph-dual-child", "Anchor")]
    private sealed class TphDualParityMarkedChild : TphDualParityBase
    {
        public string Badge { get; set; } = string.Empty;
    }

    private sealed class TphDualMarkedParityDbContext(
        DbContextOptions<TphDualMarkedParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphDualParityBase>(entity =>
            {
                entity.ToTable("parity_tph_dual_rows");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity
                    .HasDiscriminator<string>("Kind")
                    .HasValue<TphDualParityBase>("base")
                    .HasValue<TphDualParityUnmarkedLeaf>("leaf")
                    .HasValue<TphDualParityMarkedChild>("child");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000022")]
    [Retain("parity-tph-nodisc-base", "Anchor")]
    private abstract class TphNoDiscEmptyBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000023")]
    [Retain("parity-tph-nodisc-child", "Anchor")]
    private sealed class TphNoDiscEmptyChild : TphNoDiscEmptyBase;

    private sealed class TphNoDiscEmptyBaseParityDbContext(
        DbContextOptions<TphNoDiscEmptyBaseParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphNoDiscEmptyChild>(entity =>
            {
                entity.ToTable("parity_tph_nodisc_rows");
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TphNoDiscEmptyBase>(entity =>
            {
                entity.ToTable((string?)null);
                entity.HasNoDiscriminator();
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000030")]
    [Retain("parity-tc-parent", "Anchor")]
    private sealed class TransitiveParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TransitiveUnmarkedMiddle
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public TransitiveParent Parent { get; set; } = null!;
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000031")]
    [Retain("parity-tc-leaf", "Anchor")]
    private sealed class TransitiveRetainedLeaf
    {
        public int Id { get; set; }

        public int MiddleId { get; set; }

        public TransitiveUnmarkedMiddle Middle { get; set; } = null!;

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TransitiveCascadeParityDbContext(
        DbContextOptions<TransitiveCascadeParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TransitiveParent>(entity =>
            {
                entity.ToTable("parity_tc_parents");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TransitiveUnmarkedMiddle>(entity =>
            {
                entity.ToTable("parity_tc_middles");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity
                    .HasOne(m => m.Parent)
                    .WithMany()
                    .HasForeignKey(m => m.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<TransitiveRetainedLeaf>(entity =>
            {
                entity.ToTable("parity_tc_leaves");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity
                    .HasOne(l => l.Middle)
                    .WithMany()
                    .HasForeignKey(l => l.MiddleId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000032")]
    [Retain("parity-uk-parent", "Anchor")]
    private sealed class UniqueKeyParent
    {
        public int Id { get; set; }

        public string CodeA { get; set; } = string.Empty;

        public string CodeB { get; set; } = string.Empty;

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class UniqueKeyChild
    {
        public int Id { get; set; }

        public string? RefCodeA { get; set; }

        public string? RefCodeB { get; set; }

        public UniqueKeyParent? Parent { get; set; }
    }

    private sealed class CompositeUniqueFkParityDbContext(
        DbContextOptions<CompositeUniqueFkParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<UniqueKeyParent>(entity =>
            {
                entity.ToTable("parity_uk_parents");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity.HasAlternateKey(e => new { e.CodeA, e.CodeB });
            });
            modelBuilder.Entity<UniqueKeyChild>(entity =>
            {
                entity.ToTable("parity_uk_children");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity
                    .HasOne(c => c.Parent)
                    .WithMany()
                    .HasForeignKey(c => new { c.RefCodeA, c.RefCodeB })
                    .HasPrincipalKey(p => new { p.CodeA, p.CodeB })
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000033")]
    [Retain("parity-ptph-parent", "Anchor")]
    private sealed class PartialTphParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private abstract class PartialTphChildRoot
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public PartialTphParent Parent { get; set; } = null!;

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000034")]
    [Retain("parity-ptph-base", "Anchor")]
    private abstract class PartialTphChildBase : PartialTphChildRoot;

    [RetentionEntityId("d5000000-0000-0000-0000-000000000035")]
    [Retain("parity-ptph-retained-sub", "Anchor")]
    private sealed class PartialTphRetainedSubtype : PartialTphChildBase;

    private sealed class PartialTphUnmarkedSibling : PartialTphChildRoot;

    private sealed class PartialTphCascadeParityDbContext(
        DbContextOptions<PartialTphCascadeParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PartialTphParent>(entity =>
            {
                entity.ToTable("parity_ptph_parents");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<PartialTphChildRoot>(entity =>
            {
                entity.ToTable("parity_ptph_children");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity
                    .HasDiscriminator<string>("Kind")
                    .HasValue<PartialTphRetainedSubtype>("retained")
                    .HasValue<PartialTphUnmarkedSibling>("unmarked");
                entity
                    .HasOne(c => c.Parent)
                    .WithMany()
                    .HasForeignKey(c => c.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000036")]
    [Retain("parity-conc-parent", "Anchor")]
    private sealed class ConcurrentFkParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000037")]
    [Retain("parity-conc-child", "Anchor")]
    private sealed class ConcurrentFkChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public ConcurrentFkParent Parent { get; set; } = null!;

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class ConcurrentFkParityDbContext(
        DbContextOptions<ConcurrentFkParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ConcurrentFkParent>(entity =>
            {
                entity.ToTable("parity_conc_parents");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<ConcurrentFkChild>(entity =>
            {
                entity.ToTable("parity_conc_children");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity
                    .HasOne(c => c.Parent)
                    .WithMany()
                    .HasForeignKey(c => c.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("d5000000-0000-0000-0000-000000000038")]
    [Retain("parity-tpt-2lvl-base", "Anchor")]
    private class TptTwoLevelBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private class TptTwoLevelMid : TptTwoLevelBase
    {
        public string MidTag { get; set; } = string.Empty;
    }

    private sealed class TptTwoLevelLeaf : TptTwoLevelMid
    {
        public string LeafTag { get; set; } = string.Empty;
    }

    private sealed class TptTwoLevelDescendantParityDbContext(
        DbContextOptions<TptTwoLevelDescendantParityDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptTwoLevelBase>(entity =>
            {
                entity.ToTable("parity_tpt_2lvl_bases");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TptTwoLevelMid>(entity =>
            {
                entity.ToTable("parity_tpt_2lvl_mids");
            });
            modelBuilder.Entity<TptTwoLevelLeaf>(entity =>
            {
                entity.ToTable("parity_tpt_2lvl_leaves");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }
}
