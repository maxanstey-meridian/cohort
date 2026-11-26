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
using Npgsql;
using Xunit;
using static Cohort.Tests.Support.TestSqlHelpers;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/host-delete.oracle.yaml (Decision D1). Test method names
// normalise (lowercase, alphanumeric only) to their row id (Decision D4). Every row in this slice
// is a shortfall row, so every test carries [Trait("OracleStatus", "shortfall")] (Decision D3),
// asserts the locked expect, and fails plainly against today's Phase 0 stubs.
[Collection(PostgresCollection.Name)]
public sealed class HostDeleteOracleTests(PostgresContainerFixture fixture)
{
    private const string RowsTableName = "oracle_hd_rows";
    private const string ParentTableName = "oracle_hd_parent";
    private const string ChildTableName = "oracle_hd_child";
    private const string LegalTableName = "oracle_hd_legal";
    private const string TenantTableName = "oracle_hd_tenant";

    private static readonly DateTimeOffset _recentAnchor = DateTimeOffset.UtcNow.AddDays(-1);

    private static readonly Guid _rowsEntityId = Guid.Parse("4a000000-0000-0000-0000-000000000001");
    private static readonly Guid _parentEntityId = Guid.Parse(
        "4a000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _childEntityId = Guid.Parse(
        "4a000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _legalEntityId = Guid.Parse(
        "4a000000-0000-0000-0000-000000000004"
    );
    private static readonly Guid _tenantEntityId = Guid.Parse(
        "4a000000-0000-0000-0000-000000000005"
    );

    // Shortfall row: the Executed outcome.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Host_Delete_Outcome_Executed()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);
        await SeedRowAsync(scenario.Context, 2);

        var deleteRuns = 0;
        var outcome = await scenario.Guard.ExecuteAsync(
            [
                RetainedRow.ForKey(_rowsEntityId, null, 1),
                RetainedRow.ForKey(_rowsEntityId, null, 2),
            ],
            async ct =>
            {
                deleteRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    $"""DELETE FROM public.{RowsTableName} WHERE "Id" IN (1, 2);""",
                    ct
                );
            }
        );

        outcome.Should().Be(HostDeleteOutcome.Executed);
        deleteRuns.Should().Be(1, "the guard runs the delete action exactly once");
        await AssertTableStateAsync(
            scenario.Judge,
            RowsTableName,
            [RowExpectation.Purged(Row(1)), RowExpectation.Purged(Row(2))]
        );
    }

    // Shortfall row: the Protected outcome.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Host_Delete_Outcome_Protected()
    {
        await using var scenario = await CreateRowsScenarioAsync(o => o.SingleTenant());
        await SeedRowAsync(scenario.Context, 1);
        await SeedRowAsync(scenario.Context, 2);
        await SeedHoldRowAsync(
            scenario.Database.AdminConnectionString,
            Guid.NewGuid(),
            _rowsEntityId,
            "1",
            "invoice audit"
        );

        var deleteRuns = 0;
        var outcome = await scenario.Guard.ExecuteAsync(
            [
                RetainedRow.ForKey(_rowsEntityId, null, 1),
                RetainedRow.ForKey(_rowsEntityId, null, 2),
            ],
            async _ => deleteRuns++
        );

        outcome.Should().Be(HostDeleteOutcome.Protected);
        deleteRuns
            .Should()
            .Be(0, "the guard suppresses the delete action when a target row is held");
        await AssertTableStateAsync(
            scenario.Judge,
            RowsTableName,
            [RowExpectation.Present(Row(1), Columns()), RowExpectation.Present(Row(2), Columns())]
        );
    }

    // Shortfall row: the port contract.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Host_Delete_Guard_Execute_Async()
    {
        var singleTenantProvider = CascadeRuleProvider();
        await using var scenario = await OracleScenario.CreateAsync<HostDeleteCascadeDbContext>(
            fixture,
            singleTenantProvider,
            o => o.SingleTenant()
        );
        await SeedCascadeRowsAsync(scenario.Context);
        await SeedHoldRowAsync(
            scenario.Database.AdminConnectionString,
            Guid.NewGuid(),
            _childEntityId,
            "1",
            "legal hold"
        );

        // None of the targets or their cascade-reachable children is protected: the delete
        // action runs once and both the parent and its cascade child are gone.
        var deleteRuns = 0;
        var executed = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_parentEntityId, null, 2)],
            async ct =>
            {
                deleteRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    $"""DELETE FROM public.{ParentTableName} WHERE "Id" = 2;""",
                    ct
                );
            }
        );
        executed.Should().Be(HostDeleteOutcome.Executed);
        deleteRuns.Should().Be(1, "the guard runs the delete action exactly once");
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

        // The target's cascade-reachable child is held: the delete action never runs and
        // both rows survive.
        var cascadeDeleteRuns = 0;
        var protectedByHold = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_parentEntityId, null, 1)],
            async _ => cascadeDeleteRuns++
        );
        protectedByHold.Should().Be(HostDeleteOutcome.Protected);
        cascadeDeleteRuns
            .Should()
            .Be(0, "the guard suppresses the delete when a cascade-reachable child is held");
        await AssertTableStateAsync(
            scenario.Judge,
            ParentTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            ChildTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        // The target sits inside its rule's positive LegalMin: the delete action never runs,
        // and the single-tenant call forwards Tenant = null into RetentionResolutionContext.
        var legalDeleteRuns = 0;
        var protectedByLegalMin = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_legalEntityId, null, 1)],
            async _ => legalDeleteRuns++
        );
        protectedByLegalMin.Should().Be(HostDeleteOutcome.Protected);
        legalDeleteRuns
            .Should()
            .Be(0, "the guard suppresses the delete when the row is inside a positive LegalMin");
        singleTenantProvider
            .ReceivedContexts.Should()
            .Contain(context => context.Category == "host-delete-legal" && context.Tenant == null);
        await AssertTableStateAsync(
            scenario.Judge,
            LegalTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        // In a multi-tenant host, ExecuteAsync forwards the supplied TenantContext (with
        // Jurisdiction and Tags) into RetentionResolutionContext when resolving LegalMin.
        var tenantId = Guid.Parse("55555555-5555-5555-5555-555555555555");
        var expectedTenant = new TenantContext(
            tenantId,
            "UK",
            new Dictionary<string, string> { ["tier"] = "regulated" }
        );
        var multiTenantProvider = new StaticRuleProvider(
            (
                "host-delete-tenant",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );
        await using var multiTenantScenario =
            await OracleScenario.CreateAsync<HostDeleteMultiTenantDbContext>(
                fixture,
                multiTenantProvider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async context =>
                {
                    context
                        .Set<HostDeleteTenantEntity>()
                        .Add(
                            new HostDeleteTenantEntity
                            {
                                Id = 1,
                                TenantId = tenantId,
                                Anchor = _recentAnchor,
                            }
                        );
                    await context.SaveChangesAsync();
                }
            );

        var tenantDeleteRuns = 0;
        var multiTenantOutcome = await multiTenantScenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_tenantEntityId, tenantId, 1)],
            async _ => tenantDeleteRuns++,
            expectedTenant
        );
        multiTenantOutcome.Should().Be(HostDeleteOutcome.Protected);
        tenantDeleteRuns
            .Should()
            .Be(
                0,
                "the guard suppresses the delete when a multi-tenant row is inside a positive LegalMin"
            );
        multiTenantProvider
            .ReceivedContexts.Should()
            .Contain(context =>
                context.Category == "host-delete-tenant" && Equals(context.Tenant, expectedTenant)
            );
        await AssertTableStateAsync(
            multiTenantScenario.Judge,
            TenantTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );
    }

    // Shortfall row: the host-deletes ruling.

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Host_Deletes()
    {
        await using var scenario = await CreateCascadeScenarioAsync(o => o.SingleTenant());
        await SeedCascadeRowsAsync(scenario.Context);
        await ApplyGuardMigrationAsync(
            scenario.Database,
            (ParentTableName, _parentEntityId),
            (ChildTableName, _childEntityId)
        );
        await SeedHoldRowAsync(
            scenario.Database.AdminConnectionString,
            Guid.NewGuid(),
            _childEntityId,
            "1",
            "legal hold"
        );

        // A direct SQL delete of the parent whose cascade would reach the held child is
        // refused with the hold guard's SQLSTATE.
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
            ParentTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            ChildTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        // A direct SQL delete of the held child itself is refused the same way.
        var blockedChildDelete = await scenario.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{ChildTableName} WHERE "Id" = 1;""",
            "public",
            ChildTableName,
            new Dictionary<string, object?> { ["Id"] = 1 },
            HoldGuard.SqlState
        );
        blockedChildDelete.IsMatch.Should().BeTrue(blockedChildDelete.FormatDiagnostics());
        await AssertTableStateAsync(
            scenario.Judge,
            ChildTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        // A delete through the guard is suppressed with Protected while the held child
        // protects its parent.
        var guardDeleteRuns = 0;
        var guarded = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_parentEntityId, null, 1)],
            async _ => guardDeleteRuns++
        );
        guarded.Should().Be(HostDeleteOutcome.Protected);
        guardDeleteRuns
            .Should()
            .Be(0, "the guard suppresses the delete when a held child protects the parent");
        await AssertTableStateAsync(
            scenario.Judge,
            ParentTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        // A delete through the guard is also suppressed with Protected when the row sits inside
        // its rule's positive LegalMin.
        var legalDeleteRuns = 0;
        var protectedByLegalMin = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_legalEntityId, null, 1)],
            async _ => legalDeleteRuns++
        );
        protectedByLegalMin.Should().Be(HostDeleteOutcome.Protected);
        legalDeleteRuns
            .Should()
            .Be(0, "the guard suppresses the delete when the row is inside a positive LegalMin");
        await AssertTableStateAsync(
            scenario.Judge,
            LegalTableName,
            [RowExpectation.Present(Row(1), Columns())]
        );

        // With no hold on either row, the direct SQL delete of the unheld parent cascades
        // through the unheld child.
        var released = await scenario.HoldJudge.AssertStatementSucceedsAsync(
            scenario.Database.AdminConnectionString,
            $"""DELETE FROM public.{ParentTableName} WHERE "Id" = 2;"""
        );
        released.IsMatch.Should().BeTrue(released.FormatDiagnostics());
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
    }

    // --- Shared scenario plumbing. ---

    private static StaticRuleProvider RowsRuleProvider() =>
        new(("host-delete-rows", RetentionRule()));

    private static StaticRuleProvider CascadeRuleProvider() =>
        new(
            ("host-delete-parent", RetentionRule()),
            ("host-delete-child", RetentionRule()),
            (
                "host-delete-legal",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

    private static RetentionRule RetentionRule() =>
        new(RetentionPeriod.Zero, RetentionStrategy.Purge);

    private Task<OracleScenario<HostDeleteRowsDbContext>> CreateRowsScenarioAsync(
        Action<CohortOptionsBuilder> configureOptions
    ) =>
        OracleScenario.CreateAsync<HostDeleteRowsDbContext>(
            fixture,
            RowsRuleProvider(),
            configureOptions
        );

    private Task<OracleScenario<HostDeleteCascadeDbContext>> CreateCascadeScenarioAsync(
        Action<CohortOptionsBuilder> configureOptions
    ) =>
        OracleScenario.CreateAsync<HostDeleteCascadeDbContext>(
            fixture,
            CascadeRuleProvider(),
            configureOptions
        );

    private static async Task SeedRowAsync(HostDeleteRowsDbContext context, int id)
    {
        context
            .Set<HostDeleteRowEntity>()
            .Add(new HostDeleteRowEntity { Id = id, Anchor = _recentAnchor });
        await context.SaveChangesAsync();
    }

    private static async Task SeedCascadeRowsAsync(HostDeleteCascadeDbContext context)
    {
        context
            .Set<HostDeleteParentEntity>()
            .AddRange([
                new HostDeleteParentEntity { Id = 1, Anchor = _recentAnchor },
                new HostDeleteParentEntity { Id = 2, Anchor = _recentAnchor },
            ]);
        context
            .Set<HostDeleteChildEntity>()
            .AddRange([
                new HostDeleteChildEntity
                {
                    Id = 1,
                    Anchor = _recentAnchor,
                    ParentId = 1,
                },
                new HostDeleteChildEntity
                {
                    Id = 2,
                    Anchor = _recentAnchor,
                    ParentId = 2,
                },
            ]);
        context
            .Set<HostDeleteLegalEntity>()
            .Add(new HostDeleteLegalEntity { Id = 1, Anchor = _recentAnchor });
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

    // --- Scenario entities and contexts. ---

    [RetentionEntityId("4a000000-0000-0000-0000-000000000001")]
    [Retain("host-delete-rows", "Anchor")]
    private sealed class HostDeleteRowEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("4a000000-0000-0000-0000-000000000002")]
    [Retain("host-delete-parent", "Anchor")]
    private sealed class HostDeleteParentEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("4a000000-0000-0000-0000-000000000003")]
    [Retain("host-delete-child", "Anchor")]
    private sealed class HostDeleteChildEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public int ParentId { get; set; }
    }

    [RetentionEntityId("4a000000-0000-0000-0000-000000000004")]
    [Retain("host-delete-legal", "Anchor")]
    private sealed class HostDeleteLegalEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("4a000000-0000-0000-0000-000000000005")]
    [Retain("host-delete-tenant", "Anchor")]
    private sealed class HostDeleteTenantEntity
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class HostDeleteRowsDbContext(DbContextOptions<HostDeleteRowsDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<HostDeleteRowEntity>(entity =>
            {
                entity.ToTable(RowsTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class HostDeleteCascadeDbContext(
        DbContextOptions<HostDeleteCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<HostDeleteParentEntity>(entity =>
            {
                entity.ToTable(ParentTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<HostDeleteChildEntity>(entity =>
            {
                entity.ToTable(ChildTableName);
                entity.HasKey(e => e.Id);
                entity
                    .HasOne<HostDeleteParentEntity>()
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<HostDeleteLegalEntity>(entity =>
            {
                entity.ToTable(LegalTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class HostDeleteMultiTenantDbContext(
        DbContextOptions<HostDeleteMultiTenantDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<HostDeleteTenantEntity>(entity =>
            {
                entity.ToTable(TenantTableName);
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }
}
