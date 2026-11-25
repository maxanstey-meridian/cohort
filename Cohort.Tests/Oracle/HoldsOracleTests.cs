using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NSubstitute;
using Xunit;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/holds.oracle.yaml (Decision D1). Test method names
// normalise (lowercase, alphanumeric only) to their row id (Decision D4). The active row asserts
// delivered behaviour; shortfall rows carry [Trait("OracleStatus", "shortfall")] (Decision D3),
// assert the locked expect, and fail plainly against today's Phase 0 stubs.
[Collection(PostgresCollection.Name)]
public sealed class HoldsOracleTests(PostgresContainerFixture fixture)
{
    private const string NpgsqlProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";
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
    }

    // Shortfall rows: the PlaceHoldOutcome closed set.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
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
    [Trait("OracleStatus", "shortfall")]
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
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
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

    // Shortfall rows: the migration extensions.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Ext_Cohort_Migration_Builder_Extensions_Create_Cohort_Hold_Guard()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);

        var functionBuilder = new MigrationBuilder(NpgsqlProviderName);
        functionBuilder.CreateCohortHoldGuard();
        functionBuilder
            .Operations.Should()
            .NotBeEmpty("CreateCohortHoldGuard must append SQL for the shared trigger function");
        await ApplyMigrationOperationsAsync(scenario.Database, functionBuilder.Operations);

        var triggerBuilder = new MigrationBuilder(NpgsqlProviderName);
        triggerBuilder.GuardHeldRows(RowsTableName, _holdsRowEntityId);
        await ApplyMigrationOperationsAsync(scenario.Database, triggerBuilder.Operations);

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
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Ext_Cohort_Migration_Builder_Extensions_Guard_Held_Rows()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);
        await SeedRowAsync(scenario.Context, 2);

        var migrationBuilder = new MigrationBuilder(NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        migrationBuilder.GuardHeldRows(RowsTableName, _holdsRowEntityId);
        await ApplyMigrationOperationsAsync(scenario.Database, migrationBuilder.Operations);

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

    // Shortfall rows: the port calls.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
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
    [Trait("OracleStatus", "shortfall")]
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
    }

    // Shortfall row: the holds-in-scope ruling.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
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

    private static EntitySweepCount CountFor(RetentionSweepResult result, Type entityType)
    {
        var counts = result.Counts.FirstOrDefault(count => count.EntityType == entityType);
        counts.Should().NotBeNull($"the sweep result reports counts for {entityType.Name}");
        return counts!;
    }

    private static IRetentionRuleProvider RulingRuleProvider()
    {
        var provider = Substitute.For<IRetentionRuleProvider>();
        ResolveRule(provider, "holds-purge", RetentionStrategy.Purge);
        ResolveRule(provider, "holds-sd", RetentionStrategy.SoftDelete);
        ResolveRule(provider, "holds-anon", RetentionStrategy.Anonymise);
        ResolveRule(provider, "holds-erasure", RetentionStrategy.Purge);
        ResolveRule(provider, "holds-parent", RetentionStrategy.Purge);
        ResolveRule(provider, "holds-child", RetentionStrategy.Purge);
        return provider;
    }

    private static void ResolveRule(
        IRetentionRuleProvider provider,
        string category,
        RetentionStrategy strategy
    )
    {
        provider
            .ResolveAsync(
                Arg.Is<RetentionResolutionContext>(context => context.Category == category),
                Arg.Any<CancellationToken>()
            )
            .Returns(new RetentionRule(RetentionPeriod.Zero, strategy));
    }

    private async Task<HoldScenario<HoldsRowsDbContext>> CreateRowsScenarioAsync(
        Action<CohortOptionsBuilder> configureOptions
    )
    {
        var database = await fixture.CreateDatabaseAsync();
        ServiceProvider? provider = null;
        AsyncServiceScope? scope = null;
        try
        {
            var services = new ServiceCollection();
            services.AddDbContext<HoldsRowsDbContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<HoldsRowsDbContext>(configureOptions);

            provider = services.BuildServiceProvider();
            scope = provider.CreateAsyncScope();
            var context = scope.Value.ServiceProvider.GetRequiredService<HoldsRowsDbContext>();
            await context.Database.EnsureCreatedAsync();

            return new HoldScenario<HoldsRowsDbContext>(database, provider, scope.Value, context);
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

    private async Task<HoldScenario<HoldsScopeDbContext>> CreateScopeScenarioAsync(
        Action<CohortOptionsBuilder> configureOptions,
        IRetentionRuleProvider ruleProvider
    )
    {
        var database = await fixture.CreateDatabaseAsync();
        ServiceProvider? provider = null;
        AsyncServiceScope? scope = null;
        try
        {
            var services = new ServiceCollection();
            services.AddDbContext<HoldsScopeDbContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<HoldsScopeDbContext>(configureOptions);
            services.AddSingleton(ruleProvider);

            provider = services.BuildServiceProvider();
            scope = provider.CreateAsyncScope();
            var context = scope.Value.ServiceProvider.GetRequiredService<HoldsScopeDbContext>();
            await context.Database.EnsureCreatedAsync();

            return new HoldScenario<HoldsScopeDbContext>(database, provider, scope.Value, context);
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
        var migrationBuilder = new MigrationBuilder(NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        foreach (var (table, entityId) in guardedTables)
        {
            migrationBuilder.GuardHeldRows(table, entityId);
        }

        await ApplyMigrationOperationsAsync(database, migrationBuilder.Operations);
    }

    private static async Task ApplyMigrationOperationsAsync(
        TestPostgresDatabase database,
        IReadOnlyList<MigrationOperation> operations
    )
    {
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
        await connection.OpenAsync();
        foreach (var command in commands)
        {
            await using var dbCommand = connection.CreateCommand();
            dbCommand.CommandText = command.CommandText;
            await dbCommand.ExecuteNonQueryAsync();
        }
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

    private static async Task AssertTableStateAsync(
        TablePostStateJudge judge,
        string table,
        IReadOnlyList<RowExpectation> expectations
    )
    {
        var judgement = await judge.VerifyAsync("public", table, expectations);
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    private static Dictionary<string, object?> Row(int id) => new() { ["Id"] = id };

    private static Dictionary<string, object?> Columns(params (string Name, object? Value)[] values)
    {
        var columns = new Dictionary<string, object?>();
        foreach (var (name, value) in values)
        {
            columns[name] = value;
        }

        return columns;
    }

    private sealed class HoldScenario<TContext> : IAsyncDisposable
        where TContext : DbContext
    {
        private readonly TestPostgresDatabase _database;
        private readonly ServiceProvider _provider;

        public HoldScenario(
            TestPostgresDatabase database,
            ServiceProvider provider,
            AsyncServiceScope scope,
            TContext context
        )
        {
            _database = database;
            _provider = provider;
            Scope = scope;
            Context = context;
            Judge = new TablePostStateJudge(database.AdminConnectionString);
            HoldJudge = new HoldAndSqlStateJudge(database.AdminConnectionString);
        }

        public TestPostgresDatabase Database => _database;

        public AsyncServiceScope Scope { get; }

        public TContext Context { get; }

        public TablePostStateJudge Judge { get; }

        public HoldAndSqlStateJudge HoldJudge { get; }

        public IRetentionHolds Holds => Scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        public IRetentionErasure Erasure =>
            Scope.ServiceProvider.GetRequiredService<IRetentionErasure>();

        public async Task<RetentionSweepResult> SweepAsync(RetentionSweepRequest request)
        {
            var sweep = Scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            return await sweep.ExecuteAsync(request);
        }

        public async ValueTask DisposeAsync()
        {
            await Scope.DisposeAsync();
            await _provider.DisposeAsync();
            await _database.DisposeAsync();
        }
    }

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

    private sealed class SqlGenerationDbContext(DbContextOptions<SqlGenerationDbContext> options)
        : DbContext(options);
}
