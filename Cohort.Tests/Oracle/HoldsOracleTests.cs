using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;
using static Cohort.Tests.Support.TestCountHelpers;
using static Cohort.Tests.Support.TestSqlHelpers;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/holds.oracle.yaml (Decision D1). Test method names
// normalise (lowercase, alphanumeric only) to their row id (Decision D4). All rows are active and
// assert delivered behaviour.
[Collection(PostgresCollection.Name)]
public sealed class HoldsOracleTests(PostgresContainerFixture fixture)
{
    private const string RowsTableName = "oracle_holds_rows";
    private const string PurgeTableName = "oracle_holds_purge";
    private const string SoftDeleteTableName = "oracle_holds_sd";
    private const string AnonymiseTableName = "oracle_holds_anon";
    private const string ErasureTableName = "oracle_holds_erasure";
    private const string ParentTableName = "oracle_holds_parent";
    private const string ChildTableName = "oracle_holds_child";
    private const string ErasureSubjectKind = "holds-oracle-subject";

    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _sweepAt.AddDays(-30);
    private static readonly DateTimeOffset _futureAnchor = _sweepAt.AddDays(30);

    private static readonly Guid _holdsRowEntityId = Guid.Parse(
        "12000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _holdsPurgeEntityId = Guid.Parse(
        "12000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _holdsSoftDeleteEntityId = Guid.Parse(
        "12000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _holdsAnonymiseEntityId = Guid.Parse(
        "12000000-0000-0000-0000-000000000004"
    );
    private static readonly Guid _holdsErasureEntityId = Guid.Parse(
        "12000000-0000-0000-0000-000000000005"
    );
    private static readonly Guid _holdsChildEntityId = Guid.Parse(
        "12000000-0000-0000-0000-000000000007"
    );
    private static readonly Guid _tenantId = Guid.Parse("33333333-3333-3333-3333-333333333333");

    // Active row: the hold-guard SQLSTATE constant.

    [Fact]
    public void Api_Ext_Hold_Guard_Sql_State()
    {
        HoldGuard.SqlState.Should().Be("CH001");

        var field = typeof(HoldGuard).GetField(nameof(HoldGuard.SqlState));
        field.Should().NotBeNull();
        field!.IsPublic.Should().BeTrue();
        field.IsLiteral.Should().BeTrue("SqlState must be a const");
        field.IsStatic.Should().BeTrue();
        field.GetRawConstantValue().Should().Be("CH001");
    }

    // Active rows: the PlaceHoldOutcome closed set.

    [Fact]
    public async Task Api_Enum_Place_Hold_Outcome_Placed()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);

        var outcome = await scenario.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_holdsRowEntityId, null, 1),
                "invoice audit"
            )
        );

        outcome.Should().Be(PlaceHoldOutcome.Placed);
    }

    [Fact]
    public async Task Api_Enum_Place_Hold_Outcome_Hold_Id_In_Use()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);

        var holdId = Guid.NewGuid();
        var place = () =>
            scenario.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdId,
                    RetainedRow.ForKey(_holdsRowEntityId, null, 1),
                    "invoice audit"
                )
            );

        (await place()).Should().Be(PlaceHoldOutcome.Placed);
        (await place()).Should().Be(PlaceHoldOutcome.HoldIdInUse);

        await scenario.Holds.RemoveAsync(holdId);
        (await place())
            .Should()
            .Be(
                PlaceHoldOutcome.HoldIdInUse,
                "soft-removed holds retain their HoldId in retention_holds, so reusing a removed HoldId still returns HoldIdInUse"
            );
    }

    [Fact]
    public async Task Api_Enum_Place_Hold_Outcome_Row_Not_Found()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);

        var outcome = await scenario.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_holdsRowEntityId, null, 99),
                "invoice audit"
            )
        );

        outcome.Should().Be(PlaceHoldOutcome.RowNotFound);
    }

    // Active rows: the migration extensions.

    [Fact]
    public async Task Api_Ext_Cohort_Migration_Builder_Extensions_Create_Cohort_Hold_Guard()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);

        var functionBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        functionBuilder.CreateCohortHoldGuard();
        functionBuilder
            .Operations.Should()
            .NotBeEmpty("CreateCohortHoldGuard must append SQL for the shared trigger function");
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            scenario.Database,
            functionBuilder.Operations
        );

        var triggerBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        triggerBuilder.GuardHeldRows(RowsTableName, _holdsRowEntityId);
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            scenario.Database,
            triggerBuilder.Operations
        );

        var holdId = Guid.NewGuid();
        await SeedHoldRowAsync(
            scenario.Database.AdminConnectionString,
            holdId,
            _holdsRowEntityId,
            "1",
            "invoice audit"
        );

        var blocked = await scenario.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{RowsTableName} WHERE "Id" = 1;""",
            "public",
            RowsTableName,
            new Dictionary<string, object?> { ["Id"] = 1 },
            HoldGuard.SqlState
        );
        blocked.IsMatch.Should().BeTrue(blocked.FormatDiagnostics());
    }

    [Fact]
    public async Task Api_Ext_Cohort_Migration_Builder_Extensions_Guard_Held_Rows()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);
        await SeedRowAsync(scenario.Context, 2);

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        migrationBuilder.GuardHeldRows(RowsTableName, _holdsRowEntityId);
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            scenario.Database,
            migrationBuilder.Operations
        );

        var holdId = Guid.NewGuid();
        await SeedHoldRowAsync(
            scenario.Database.AdminConnectionString,
            holdId,
            _holdsRowEntityId,
            "1",
            "invoice audit"
        );

        var blocked = await scenario.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{RowsTableName} WHERE "Id" = 1;""",
            "public",
            RowsTableName,
            new Dictionary<string, object?> { ["Id"] = 1 },
            HoldGuard.SqlState
        );
        blocked.IsMatch.Should().BeTrue(blocked.FormatDiagnostics());

        var released = await scenario.HoldJudge.AssertStatementSucceedsAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{RowsTableName} WHERE "Id" = 2;"""
        );
        released.IsMatch.Should().BeTrue(released.FormatDiagnostics());
    }

    // Active rows: the port calls.

    [Fact]
    public async Task Api_Port_Retention_Holds_List_Active_Async()
    {
        var clock = new FakeTimeProvider(_sweepAt);
        await using var scenario = await OracleScenario.CreateAsync<HoldsRowsDbContext>(
            fixture,
            new StaticRuleProvider(),
            o => o.SingleTenant(),
            extraRegistrations: services => services.AddSingleton<TimeProvider>(clock)
        );
        await SeedRowAsync(scenario.Context, 1);

        var row = RetainedRow.ForKey(_holdsRowEntityId, null, 1);
        var removedHoldId = Guid.Parse("11111111-0000-0000-0000-000000000010");
        var expiredBeforeId = Guid.Parse("11111111-0000-0000-0000-000000000011");
        var expiredBoundaryId = Guid.Parse("11111111-0000-0000-0000-000000000012");
        var earlierActiveId = Guid.Parse("11111111-0000-0000-0000-000000000099");
        var tieLowId = Guid.Parse("11111111-0000-0000-0000-000000000001");
        var tieHighId = Guid.Parse("11111111-0000-0000-0000-000000000002");

        (await scenario.Holds.PlaceAsync(new PlaceHoldRequest(removedHoldId, row, "removed")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        await scenario.Holds.RemoveAsync(removedHoldId);

        (
            await scenario.Holds.PlaceAsync(
                new PlaceHoldRequest(expiredBeforeId, row, "expired-before", _sweepAt.AddMinutes(5))
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await scenario.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    expiredBoundaryId,
                    row,
                    "expired-at-boundary",
                    _sweepAt.AddMinutes(10)
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await scenario.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    earlierActiveId,
                    row,
                    "earlier-active",
                    _sweepAt.AddMinutes(15)
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        clock.Advance(TimeSpan.FromMinutes(1));
        var tieTime = clock.GetUtcNow();
        (await scenario.Holds.PlaceAsync(new PlaceHoldRequest(tieHighId, row, "tie-high", null)))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await scenario.Holds.PlaceAsync(
                new PlaceHoldRequest(tieLowId, row, "tie-low", _sweepAt.AddMinutes(20))
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // Advance to exactly +10m so expiredBefore and expiredBoundary (== now) are excluded.
        clock.Advance(TimeSpan.FromMinutes(9));

        var active = await scenario.Holds.ListActiveAsync(row);
        active
            .Should()
            .Equal(
                new RetentionHold(
                    earlierActiveId,
                    row,
                    "earlier-active",
                    _sweepAt,
                    _sweepAt.AddMinutes(15)
                ),
                new RetentionHold(tieLowId, row, "tie-low", tieTime, _sweepAt.AddMinutes(20)),
                new RetentionHold(tieHighId, row, "tie-high", tieTime, null)
            );

        // MultiTenant mode enforces tenant isolation on ListActiveAsync.
        var otherTenantId = Guid.Parse("44444444-4444-4444-4444-444444444444");
        await using var mtScenario = await CreateRowsScenarioAsync(o => o.MultiTenant("TenantId"));
        await SeedRowAsync(mtScenario.Context, 1, _tenantId);

        var mtRow = RetainedRow.ForKey(_holdsRowEntityId, _tenantId, 1);
        var mtHoldId = Guid.NewGuid();
        (
            await mtScenario.Holds.PlaceAsync(
                new PlaceHoldRequest(mtHoldId, mtRow, "tenant-scoped hold")
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        (await mtScenario.Holds.ListActiveAsync(mtRow))
            .Should()
            .ContainSingle(h => h.HoldId == mtHoldId && h.Reason == "tenant-scoped hold");
        (
            await mtScenario.Holds.ListActiveAsync(
                RetainedRow.ForKey(_holdsRowEntityId, otherTenantId, 1)
            )
        )
            .Should()
            .BeEmpty("another tenant must not see holds belonging to a different tenant");
    }

    [Fact]
    public async Task Api_Port_Retention_Holds_Place_Async()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.MultiTenant("TenantId"));
        await SeedRowAsync(scenario.Context, 1, _tenantId);

        var holdId = Guid.NewGuid();
        var expiresAt = DateTimeOffset.UtcNow.AddHours(1);
        var outcome = await scenario.Holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_holdsRowEntityId, _tenantId, 1),
                "legal case 42",
                expiresAt
            )
        );

        outcome.Should().Be(PlaceHoldOutcome.Placed);

        var judgement = await scenario.HoldJudge.VerifyActiveHoldAsync(
            "public",
            holdId,
            expectedEntityId: _holdsRowEntityId.ToString(),
            expectedRecordKey: "1",
            expectedTenantId: _tenantId.ToString(),
            expectedReason: "legal case 42"
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());

        var (createdAt, persistedExpiresAt) = await ReadHoldTimestampsAsync(
            scenario.Database.AdminConnectionString,
            holdId
        );
        createdAt.Should().NotBeNull("PlaceAsync must record the hold's creation timestamp");
        persistedExpiresAt.Should().NotBeNull("PlaceAsync must record the hold's ExpiresAt");
        persistedExpiresAt!.Value.Should().BeCloseTo(expiresAt, TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task Api_Port_Retention_Holds_Remove_Async()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);
        await ApplyGuardMigrationAsync(scenario.Database, (RowsTableName, _holdsRowEntityId));

        var holdId = Guid.NewGuid();
        var placed = await scenario.Holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_holdsRowEntityId, null, 1),
                "invoice audit"
            )
        );
        placed.Should().Be(PlaceHoldOutcome.Placed);

        var blocked = await scenario.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{RowsTableName} WHERE "Id" = 1;""",
            "public",
            RowsTableName,
            new Dictionary<string, object?> { ["Id"] = 1 },
            HoldGuard.SqlState
        );
        blocked.IsMatch.Should().BeTrue(blocked.FormatDiagnostics());

        await scenario.Holds.RemoveAsync(holdId);

        var removed = await scenario.HoldJudge.VerifyRemovedHoldAsync("public", holdId);
        removed.IsMatch.Should().BeTrue(removed.FormatDiagnostics());

        var released = await scenario.HoldJudge.AssertStatementSucceedsAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{RowsTableName} WHERE "Id" = 1;"""
        );
        released.IsMatch.Should().BeTrue(released.FormatDiagnostics());

        // MultiTenant mode enforces tenant-scoped removal: another tenant or null tenant cannot
        // remove a tenanted hold, while the owning tenant can.
        var otherTenantId = Guid.Parse("44444444-4444-4444-4444-444444444444");
        await using var mtScenario = await CreateRowsScenarioAsync(o => o.MultiTenant("TenantId"));
        await SeedRowAsync(mtScenario.Context, 1, _tenantId);

        var mtHoldId = Guid.NewGuid();
        (
            await mtScenario.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    mtHoldId,
                    RetainedRow.ForKey(_holdsRowEntityId, _tenantId, 1),
                    "tenant hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        await mtScenario.Holds.RemoveAsync(mtHoldId, new TenantContext(otherTenantId));
        await mtScenario.Holds.RemoveAsync(mtHoldId, tenant: null);
        var stillActive = await mtScenario.HoldJudge.VerifyActiveHoldAsync(
            "public",
            mtHoldId,
            expectedEntityId: _holdsRowEntityId.ToString(),
            expectedRecordKey: "1",
            expectedTenantId: _tenantId.ToString(),
            expectedReason: "tenant hold"
        );
        stillActive.IsMatch.Should().BeTrue(stillActive.FormatDiagnostics());

        await mtScenario.Holds.RemoveAsync(mtHoldId, new TenantContext(_tenantId));
        var mtRemoved = await mtScenario.HoldJudge.VerifyRemovedHoldAsync("public", mtHoldId);
        mtRemoved.IsMatch.Should().BeTrue(mtRemoved.FormatDiagnostics());
    }

    // Active row: the holds-in-scope ruling.

    [Fact]
    public async Task Ruling_Holds_In_Scope()
    {
        await using var scenario = await CreateScopeScenarioAsync(
            o =>
                o.SingleTenant()
                    .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt")
                    .Anonymise("AnonymisedAt"),
            RulingRuleProvider()
        );
        await SeedScopeRowsAsync(scenario.Context);
        await ApplyGuardMigrationAsync(
            scenario.Database,
            (PurgeTableName, _holdsPurgeEntityId),
            (ChildTableName, _holdsChildEntityId)
        );

        var holds = scenario.Holds;
        var purgeHoldId = Guid.NewGuid();
        var softDeleteHoldId = Guid.NewGuid();
        var anonymiseHoldId = Guid.NewGuid();
        var erasureHoldId = Guid.NewGuid();
        var childHoldId = Guid.NewGuid();
        var expiredHoldId = Guid.NewGuid();
        (await holds.PlaceAsync(HoldRequest(purgeHoldId, _holdsPurgeEntityId, 1)))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (await holds.PlaceAsync(HoldRequest(softDeleteHoldId, _holdsSoftDeleteEntityId, 1)))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (await holds.PlaceAsync(HoldRequest(anonymiseHoldId, _holdsAnonymiseEntityId, 1)))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (await holds.PlaceAsync(HoldRequest(erasureHoldId, _holdsErasureEntityId, 1)))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (await holds.PlaceAsync(HoldRequest(childHoldId, _holdsChildEntityId, 1)))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        // The locked expect ends "until the hold is removed via IRetentionHolds.RemoveAsync or
        // expires at its ExpiresAt", so protection must also end at expiry: row 3's hold expires a
        // minute before the sweep, which is past under an as-of-based or a wall-clock comparison,
        // so row 3 must retire while the active holds keep protecting rows 1 and the cascade child.
        (
            await holds.PlaceAsync(
                HoldRequest(expiredHoldId, _holdsPurgeEntityId, 3, _sweepAt.AddMinutes(-1))
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var sweepResult = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        CountFor(sweepResult, typeof(HoldsPurgeEntity))
            .HeldCount.Should()
            .Be(1, "the sweep accounts the held purge row instead of retiring it");
        CountFor(sweepResult, typeof(HoldsChildEntity))
            .HeldCount.Should()
            .Be(1, "the sweep accounts the held cascade child instead of retiring it");
        CountFor(sweepResult, typeof(HoldsParentEntity))
            .BlockedCount.Should()
            .Be(1, "the parent's purge would cascade to the held child, so the parent is blocked");

        await AssertTableStateAsync(
            scenario.Judge,
            PurgeTableName,
            [
                RowExpectation.Present(Row(1), Columns()),
                RowExpectation.Purged(Row(2)),
                RowExpectation.Purged(Row(3)),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            SoftDeleteTableName,
            [
                RowExpectation.Present(Row(1), Columns(("IsDeleted", false), ("DeletedAt", null))),
                RowExpectation.SoftDeleted(
                    Row(2),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            AnonymiseTableName,
            [
                RowExpectation.Present(
                    Row(1),
                    Columns(("Email", "held@example.com"), ("AnonymisedAt", null))
                ),
                RowExpectation.Anonymised(Row(2), Columns(("Email", null)), "AnonymisedAt"),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            ParentTableName,
            [RowExpectation.Present(Row(1), Columns()), RowExpectation.Purged(Row(2))]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            ChildTableName,
            [RowExpectation.Present(Row(1), Columns()), RowExpectation.Purged(Row(2))]
        );

        var heldErasure = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For(ErasureSubjectKind, "held-subject"))
        );
        heldErasure.Complete.Should().BeFalse("the active hold blocks the erasure");
        var unheldErasure = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For(ErasureSubjectKind, "free-subject"))
        );
        unheldErasure.Complete.Should().BeTrue();

        await AssertTableStateAsync(
            scenario.Judge,
            ErasureTableName,
            [RowExpectation.Present(Row(1), Columns()), RowExpectation.Purged(Row(2))]
        );

        var blockedRowDelete = await scenario.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{PurgeTableName} WHERE "Id" = 1;""",
            "public",
            PurgeTableName,
            new Dictionary<string, object?> { ["Id"] = 1 },
            HoldGuard.SqlState
        );
        blockedRowDelete.IsMatch.Should().BeTrue(blockedRowDelete.FormatDiagnostics());

        var blockedParentDelete = await scenario.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{ParentTableName} WHERE "Id" = 1;""",
            "public",
            ParentTableName,
            new Dictionary<string, object?> { ["Id"] = 1 },
            HoldGuard.SqlState
        );
        blockedParentDelete.IsMatch.Should().BeTrue(blockedParentDelete.FormatDiagnostics());

        await AssertTableStateAsync(
            scenario.Judge,
            ChildTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        await holds.RemoveAsync(purgeHoldId);
        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            PurgeTableName,
            [RowExpectation.Purged(Row(1))]
        );
    }

    // --- Shared scenario plumbing. ---

    private static PlaceHoldRequest HoldRequest(
        Guid holdId,
        Guid entityId,
        int key,
        DateTimeOffset? expiresAt = null
    ) => new(holdId, RetainedRow.ForKey(entityId, null, key), "legal hold", expiresAt);

    private static StaticRuleProvider RulingRuleProvider() =>
        new(
            ("holds-purge", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("holds-sd", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)),
            ("holds-anon", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)),
            ("holds-erasure", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("holds-parent", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("holds-child", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

    private Task<OracleScenario<HoldsRowsDbContext>> CreateRowsScenarioAsync(
        Action<CohortOptionsBuilder> configureOptions
    ) =>
        OracleScenario.CreateAsync<HoldsRowsDbContext>(
            fixture,
            new StaticRuleProvider(),
            configureOptions
        );

    private Task<OracleScenario<HoldsScopeDbContext>> CreateScopeScenarioAsync(
        Action<CohortOptionsBuilder> configureOptions,
        IRetentionRuleProvider ruleProvider
    ) => OracleScenario.CreateAsync<HoldsScopeDbContext>(fixture, ruleProvider, configureOptions);

    private static async Task SeedRowAsync(
        HoldsRowsDbContext context,
        int id,
        Guid? tenantId = null
    )
    {
        context
            .Set<HoldsRowEntity>()
            .Add(
                new HoldsRowEntity
                {
                    Id = id,
                    TenantId = tenantId ?? Guid.Empty,
                    Anchor = _sweepAt,
                }
            );
        await context.SaveChangesAsync();
    }

    private static async Task SeedScopeRowsAsync(HoldsScopeDbContext context)
    {
        context
            .Set<HoldsPurgeEntity>()
            .AddRange([
                new HoldsPurgeEntity { Id = 1, Anchor = _dueAnchor },
                new HoldsPurgeEntity { Id = 2, Anchor = _dueAnchor },
                new HoldsPurgeEntity { Id = 3, Anchor = _dueAnchor },
            ]);
        context
            .Set<HoldsSdEntity>()
            .AddRange([
                new HoldsSdEntity { Id = 1, Anchor = _dueAnchor },
                new HoldsSdEntity { Id = 2, Anchor = _dueAnchor },
            ]);
        context
            .Set<HoldsAnonymiseEntity>()
            .AddRange([
                new HoldsAnonymiseEntity
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    Email = "held@example.com",
                },
                new HoldsAnonymiseEntity
                {
                    Id = 2,
                    Anchor = _dueAnchor,
                    Email = "free@example.com",
                },
            ]);
        context
            .Set<HoldsErasureEntity>()
            .AddRange([
                new HoldsErasureEntity
                {
                    Id = 1,
                    Anchor = _futureAnchor,
                    SubjectKey = "held-subject",
                },
                new HoldsErasureEntity
                {
                    Id = 2,
                    Anchor = _futureAnchor,
                    SubjectKey = "free-subject",
                },
            ]);
        context
            .Set<HoldsParentEntity>()
            .AddRange([
                new HoldsParentEntity { Id = 1, Anchor = _dueAnchor },
                new HoldsParentEntity { Id = 2, Anchor = _dueAnchor },
            ]);
        context
            .Set<HoldsChildEntity>()
            .AddRange([
                new HoldsChildEntity
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    ParentId = 1,
                },
                new HoldsChildEntity
                {
                    Id = 2,
                    Anchor = _dueAnchor,
                    ParentId = 2,
                },
            ]);
        await context.SaveChangesAsync();
    }

    private static async Task ApplyGuardMigrationAsync(
        TestPostgresDatabase database,
        params (string Table, Guid EntityId)[] guardedTables
    )
    {
        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        foreach (var (table, entityId) in guardedTables)
        {
            migrationBuilder.GuardHeldRows(table, entityId);
        }

        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );
    }

    private static async Task SeedHoldRowAsync(
        string adminConnectionString,
        Guid holdId,
        Guid entityId,
        string recordKey,
        string reason
    )
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();

        await using var command = new NpgsqlCommand(
            """
            INSERT INTO public.retention_holds (hold_id, entity_id, record_key, tenant_id, reason, created_at)
            VALUES (@holdId, @entityId, @recordKey, NULL, @reason, NOW());
            """,
            connection
        );
        command.Parameters.AddWithValue("holdId", holdId);
        command.Parameters.AddWithValue("entityId", entityId);
        command.Parameters.AddWithValue("recordKey", recordKey);
        command.Parameters.AddWithValue("reason", reason);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<(
        DateTimeOffset? CreatedAt,
        DateTimeOffset? ExpiresAt
    )> ReadHoldTimestampsAsync(string adminConnectionString, Guid holdId)
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();

        await using var command = new NpgsqlCommand(
            """
            SELECT created_at, expires_at FROM public.retention_holds WHERE hold_id = @holdId;
            """,
            connection
        );
        command.Parameters.AddWithValue("holdId", holdId);

        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return (null, null);
        }

        return (
            reader.IsDBNull(0) ? null : ToUtcOffset(reader.GetDateTime(0)),
            reader.IsDBNull(1) ? null : ToUtcOffset(reader.GetDateTime(1))
        );
    }

    private static DateTimeOffset ToUtcOffset(DateTime value) =>
        new(DateTime.SpecifyKind(value, DateTimeKind.Utc), TimeSpan.Zero);

    // --- Scenario entities and contexts. ---

    [RetentionEntityId("12000000-0000-0000-0000-000000000001")]
    [Retain("holds-rows", "Anchor")]
    private sealed class HoldsRowEntity
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("12000000-0000-0000-0000-000000000002")]
    [Retain("holds-purge", "Anchor")]
    private sealed class HoldsPurgeEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("12000000-0000-0000-0000-000000000003")]
    [Retain("holds-sd", "Anchor")]
    private sealed class HoldsSdEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("12000000-0000-0000-0000-000000000004")]
    [Retain("holds-anon", "Anchor")]
    private sealed class HoldsAnonymiseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("12000000-0000-0000-0000-000000000005")]
    [Retain("holds-erasure", "Anchor")]
    private sealed class HoldsErasureEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject(ErasureSubjectKind)]
        public string SubjectKey { get; set; } = string.Empty;
    }

    [RetentionEntityId("12000000-0000-0000-0000-000000000006")]
    [Retain("holds-parent", "Anchor")]
    private sealed class HoldsParentEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("12000000-0000-0000-0000-000000000007")]
    [Retain("holds-child", "Anchor")]
    private sealed class HoldsChildEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public int ParentId { get; set; }
    }

    private sealed class HoldsRowsDbContext(DbContextOptions<HoldsRowsDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<HoldsRowEntity>(entity =>
            {
                entity.ToTable(RowsTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class HoldsScopeDbContext(DbContextOptions<HoldsScopeDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<HoldsPurgeEntity>(entity =>
            {
                entity.ToTable(PurgeTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<HoldsSdEntity>(entity =>
            {
                entity.ToTable(SoftDeleteTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<HoldsAnonymiseEntity>(entity =>
            {
                entity.ToTable(AnonymiseTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<HoldsErasureEntity>(entity =>
            {
                entity.ToTable(ErasureTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<HoldsParentEntity>(entity =>
            {
                entity.ToTable(ParentTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<HoldsChildEntity>(entity =>
            {
                entity.ToTable(ChildTableName);
                entity.HasKey(e => e.Id);
                entity
                    .HasOne<HoldsParentEntity>()
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }
}
