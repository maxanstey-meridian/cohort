using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NSubstitute;
using Xunit;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/fk-graph.oracle.yaml (Decision D1). All five rows are
// shortfall (Decision D3): each carries [Trait("OracleStatus", "shortfall")], asserts the locked
// expect, and fails plainly against today's StubRetentionSweep. Test method names normalise
// (lowercase, alphanumeric only) to their row ids (Decision D4). Every scenario wires
// ConfigureCohortTables("cohort") into its host model so the cohort ledger and hold tables exist
// for the sweep and the hold port (Decision D2: the locked oracle files are never edited).
[Collection(PostgresCollection.Name)]
public sealed class FkGraphOracleTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _sweepAt.AddDays(-11);
    private static readonly DateTimeOffset _notDueAnchor = _sweepAt.AddDays(-9);

    private const string CascadeParentEntityId = "30000000-0000-0000-0000-000000000031";
    private const string CascadeChildEntityId = "30000000-0000-0000-0000-000000000032";

    // --- Shortfall rows: locked expects that today's Phase 0 stub does not deliver yet. ---

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Fk_Cascade()
    {
        // Parent 1 is referenced by a not-due retained child, parent 2 by a held retained child,
        // parent 3 by due retained children plus an unmarked child row, and the self-referencing
        // grandparent 10 still has its due leaf 11 — one scenario per numbered branch of the
        // locked expect.
        await using var scenario = await CreateScenarioAsync<FkCascadeContext>(
            RuleProvider(
                (
                    "fk-cascade-parent",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-cascade-child",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FkCascadeParent>()
                    .AddRange([
                        new FkCascadeParent { Id = 1, Anchor = _dueAnchor },
                        new FkCascadeParent { Id = 2, Anchor = _dueAnchor },
                        new FkCascadeParent { Id = 3, Anchor = _dueAnchor },
                        new FkCascadeParent { Id = 10, Anchor = _dueAnchor },
                        new FkCascadeParent
                        {
                            Id = 11,
                            ParentId = 10,
                            Anchor = _dueAnchor,
                        },
                    ]);
                context
                    .Set<FkCascadeChild>()
                    .AddRange([
                        new FkCascadeChild
                        {
                            Id = 1,
                            ParentId = 1,
                            Anchor = _notDueAnchor,
                        },
                        new FkCascadeChild
                        {
                            Id = 2,
                            ParentId = 2,
                            Anchor = _dueAnchor,
                        },
                        new FkCascadeChild
                        {
                            Id = 3,
                            ParentId = 3,
                            Anchor = _dueAnchor,
                        },
                        new FkCascadeChild
                        {
                            Id = 4,
                            ParentId = 3,
                            Anchor = _dueAnchor,
                        },
                    ]);
                context
                    .Set<FkCascadeUnmarked>()
                    .AddRange([
                        new FkCascadeUnmarked { Id = 1, ParentId = 1 },
                        new FkCascadeUnmarked { Id = 2, ParentId = 2 },
                        new FkCascadeUnmarked { Id = 3, ParentId = 3 },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        // The hold protects the due child so the parent can only be purged once the child is
        // retired by its own decision or the hold is removed.
        await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(Guid.Parse(CascadeChildEntityId), null, 2),
            "fk-cascade legal hold"
        );

        var first = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // The due parents 1 and 2 stay in place behind their protected children, parent 3 purges
        // only after its due children retired child-first, and the self-referencing grandparent
        // 10 is counted as blocked while its leaf 11 purges — one level per run.
        first
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkCascadeParent)
                && count.BlockedCount == 3
                && count.Affected == 2
            );
        first
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkCascadeChild) && count.Affected == 2);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_cascade_parent",
            [
                PresentRow(Row(1)),
                PresentRow(Row(2)),
                RowExpectation.Purged(Row(3)),
                PresentRow(Row(10)),
                RowExpectation.Purged(Row(11)),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_cascade_child",
            [
                PresentRow(Row(1)),
                PresentRow(Row(2)),
                RowExpectation.Purged(Row(3)),
                RowExpectation.Purged(Row(4)),
            ],
            strictRowCount: true
        );
        // The unmarked row only disappears when its parent's purge cascades to it; the parents
        // protected by retained children keep their unmarked rows.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_cascade_unmarked",
            [PresentRow(Row(1)), PresentRow(Row(2)), RowExpectation.Purged(Row(3))],
            strictRowCount: true
        );

        var second = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // The self-referencing table clears one level per run: the grandparent purges only on
        // the next run, while the still-protected parents 1 and 2 stay blocked.
        second
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkCascadeParent)
                && count.Affected == 1
                && count.BlockedCount == 2
            );
        second
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkCascadeChild) && count.Affected == 0);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_cascade_parent",
            [
                PresentRow(Row(1)),
                PresentRow(Row(2)),
                RowExpectation.Purged(Row(3)),
                RowExpectation.Purged(Row(10)),
                RowExpectation.Purged(Row(11)),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_cascade_child",
            [
                PresentRow(Row(1)),
                PresentRow(Row(2)),
                RowExpectation.Purged(Row(3)),
                RowExpectation.Purged(Row(4)),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_cascade_unmarked",
            [PresentRow(Row(1)), PresentRow(Row(2)), RowExpectation.Purged(Row(3))],
            strictRowCount: true
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Fk_No_Action()
    {
        // Parent 1 is due while its referencing child rows are not; parent 2 is due together
        // with its referencing child row, so the sweep must retire the child first.
        await using var scenario = await CreateScenarioAsync<FkNoActionContext>(
            RuleProvider(
                (
                    "fk-no-action-parent",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-no-action-child",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-no-action-other",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FkNoActionParent>()
                    .AddRange([
                        new FkNoActionParent { Id = 1, Anchor = _dueAnchor },
                        new FkNoActionParent { Id = 2, Anchor = _dueAnchor },
                    ]);
                context
                    .Set<FkNoActionChild>()
                    .AddRange([
                        new FkNoActionChild
                        {
                            Id = 1,
                            ParentId = 1,
                            Anchor = _notDueAnchor,
                        },
                        new FkNoActionChild
                        {
                            Id = 2,
                            ParentId = 2,
                            Anchor = _dueAnchor,
                        },
                    ]);
                context
                    .Set<FkNoActionOther>()
                    .AddRange([
                        new FkNoActionOther { Id = 1, Anchor = _dueAnchor },
                        new FkNoActionOther { Id = 2, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // Parent 1 is blocked at the NO ACTION constraint's check time and survives in place;
        // parent 2 purges once its referencing child row retired first; unrelated rows are
        // neither lost nor left behind.
        result
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkNoActionParent)
                && count.Affected == 1
                && count.BlockedCount == 1
            );
        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkNoActionChild) && count.Affected == 1);
        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkNoActionOther) && count.Affected == 1);
        result.EntityFailures.Should().BeEmpty();

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_no_action_parent",
            [PresentRow(Row(1)), RowExpectation.Purged(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_no_action_child",
            [PresentRow(Row(1)), RowExpectation.Purged(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_no_action_other",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Fk_Restrict()
    {
        // Parent 1 is due while its referencing child rows are not being retired, so the
        // RESTRICT foreign key blocks its deletion; the unrelated entity must keep processing
        // normally while the parent is blocked.
        await using var scenario = await CreateScenarioAsync<FkRestrictContext>(
            RuleProvider(
                (
                    "fk-restrict-parent",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-restrict-child",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-restrict-other",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FkRestrictParent>()
                    .Add(new FkRestrictParent { Id = 1, Anchor = _dueAnchor });
                context
                    .Set<FkRestrictChild>()
                    .AddRange([
                        new FkRestrictChild
                        {
                            Id = 1,
                            ParentId = 1,
                            Anchor = _notDueAnchor,
                        },
                        new FkRestrictChild
                        {
                            Id = 2,
                            ParentId = 1,
                            Anchor = _notDueAnchor,
                        },
                    ]);
                context
                    .Set<FkRestrictOther>()
                    .AddRange([
                        new FkRestrictOther { Id = 1, Anchor = _dueAnchor },
                        new FkRestrictOther { Id = 2, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var first = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        first
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkRestrictParent)
                && count.Affected == 0
                && count.BlockedCount == 1
            );
        first
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkRestrictChild) && count.Affected == 0);
        first
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkRestrictOther) && count.Affected == 1);
        first.EntityFailures.Should().BeEmpty();

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_restrict_parent",
            [PresentRow(Row(1))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_restrict_child",
            [PresentRow(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_restrict_other",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );

        // Once the referencing child rows no longer exist, the same parent row purges normally.
        await ExecuteSqlAsync(
            scenario.Database.AdminConnectionString,
            "DELETE FROM oracle_fk_restrict_child WHERE \"ParentId\" = 1;"
        );

        var second = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        second
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkRestrictParent)
                && count.Affected == 1
                && count.BlockedCount == 0
            );

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_restrict_parent",
            [RowExpectation.Purged(Row(1))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_restrict_child",
            [RowExpectation.Purged(Row(1)), RowExpectation.Purged(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_restrict_other",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Fk_Set_Null()
    {
        // Parent 1 is due with child rows referencing it; parent 2 is not due and its child
        // rows must keep their referencing column values untouched.
        await using var scenario = await CreateScenarioAsync<FkSetNullContext>(
            RuleProvider(
                (
                    "fk-set-null-parent",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-set-null-child",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FkSetNullParent>()
                    .AddRange([
                        new FkSetNullParent { Id = 1, Anchor = _dueAnchor },
                        new FkSetNullParent { Id = 2, Anchor = _notDueAnchor },
                    ]);
                context
                    .Set<FkSetNullChild>()
                    .AddRange([
                        new FkSetNullChild
                        {
                            Id = 1,
                            ParentId = 1,
                            Anchor = _notDueAnchor,
                        },
                        new FkSetNullChild
                        {
                            Id = 2,
                            ParentId = 1,
                            Anchor = _notDueAnchor,
                        },
                        new FkSetNullChild
                        {
                            Id = 3,
                            ParentId = 2,
                            Anchor = _notDueAnchor,
                        },
                        new FkSetNullChild
                        {
                            Id = 4,
                            ParentId = 2,
                            Anchor = _notDueAnchor,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkSetNullParent) && count.Affected == 1);
        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(FkSetNullChild) && count.Affected == 0);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_set_null_parent",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        // The due parent's purge nulls the referencing column on its child rows; the not-due
        // parent and its children keep every column value.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_set_null_child",
            [
                PresentRow(Row(1), Columns(("ParentId", (object?)null))),
                PresentRow(Row(2), Columns(("ParentId", (object?)null))),
                PresentRow(Row(3), Columns(("ParentId", 2))),
                PresentRow(Row(4), Columns(("ParentId", 2))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Fk_Set_Null_Cols()
    {
        // The column-list foreign key names only ("OwnerId") of the child's referencing
        // columns, so purging parent 1 must null only that subset and keep "OwnerCode";
        // parent 2 is not due and nothing referencing it may be touched.
        await using var scenario = await CreateScenarioAsync<FkSetNullColsContext>(
            RuleProvider(
                (
                    "fk-set-null-cols-parent",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-set-null-cols-child",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FkSetNullColsParent>()
                    .AddRange([
                        new FkSetNullColsParent
                        {
                            Id = 1,
                            Code = "alpha",
                            Anchor = _dueAnchor,
                        },
                        new FkSetNullColsParent
                        {
                            Id = 2,
                            Code = "beta",
                            Anchor = _notDueAnchor,
                        },
                    ]);
                context
                    .Set<FkSetNullColsChild>()
                    .AddRange([
                        new FkSetNullColsChild
                        {
                            Id = 1,
                            OwnerId = 1,
                            OwnerCode = "alpha",
                            Anchor = _notDueAnchor,
                        },
                        new FkSetNullColsChild
                        {
                            Id = 2,
                            OwnerId = 2,
                            OwnerCode = "beta",
                            Anchor = _notDueAnchor,
                        },
                    ]);
                await context.SaveChangesAsync();
            },
            adjustSchemaAsync: async database =>
            {
                // PostgreSQL 15+ column-list SET NULL cannot be expressed in EF Core's model;
                // swap the model's whole-row SET NULL constraint for the locked subset form.
                await ExecuteSqlAsync(
                    database.AdminConnectionString,
                    """
                    ALTER TABLE oracle_fk_set_null_cols_child
                        DROP CONSTRAINT "FK_oracle_fk_set_null_cols_child_owner";
                    ALTER TABLE oracle_fk_set_null_cols_child
                        ADD CONSTRAINT "FK_oracle_fk_set_null_cols_child_owner"
                        FOREIGN KEY ("OwnerId", "OwnerCode")
                        REFERENCES oracle_fk_set_null_cols_parent ("Id", "Code")
                        ON DELETE SET NULL ("OwnerId");
                    """
                );
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkSetNullColsParent) && count.Affected == 1
            );
        result
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(FkSetNullColsChild) && count.Affected == 0
            );

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_set_null_cols_parent",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_fk_set_null_cols_child",
            [
                PresentRow(Row(1), Columns(("OwnerId", (object?)null), ("OwnerCode", "alpha"))),
                PresentRow(Row(2), Columns(("OwnerId", 2), ("OwnerCode", "beta"))),
            ],
            strictRowCount: true
        );
    }

    // --- Helpers. ---

    private static IRetentionRuleProvider RuleProvider(
        params (string Category, RetentionRule? Rule)[] rules
    )
    {
        var provider = Substitute.For<IRetentionRuleProvider>();
        foreach (var (category, rule) in rules)
        {
            provider
                .ResolveAsync(
                    Arg.Is<RetentionResolutionContext>(context => context.Category == category),
                    Arg.Any<CancellationToken>()
                )
                .Returns(rule);
        }

        return provider;
    }

    private async Task<Scenario<TContext>> CreateScenarioAsync<TContext>(
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Func<TContext, Task> seedAsync,
        Func<TestPostgresDatabase, Task>? adjustSchemaAsync = null
    )
        where TContext : DbContext
    {
        var database = await fixture.CreateDatabaseAsync();
        ServiceProvider? provider = null;
        AsyncServiceScope? scope = null;
        try
        {
            var services = new ServiceCollection();
            services.AddDbContext<TContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<TContext>(configureOptions);
            services.AddSingleton(ruleProvider);

            provider = services.BuildServiceProvider();
            scope = provider.CreateAsyncScope();
            var context = scope.Value.ServiceProvider.GetRequiredService<TContext>();
            await context.Database.EnsureCreatedAsync();
            if (adjustSchemaAsync is not null)
            {
                await adjustSchemaAsync(database);
            }

            await seedAsync(context);

            return new Scenario<TContext>(database, provider, scope.Value, context);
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

    private static async Task AssertTableStateAsync(
        TablePostStateJudge judge,
        string table,
        IReadOnlyList<RowExpectation> expectations,
        bool strictRowCount = false
    )
    {
        var schema = table.Contains('.', StringComparison.Ordinal)
            ? table[..table.IndexOf('.', StringComparison.Ordinal)]
            : "public";
        var tableName = table.Contains('.', StringComparison.Ordinal)
            ? table[(table.IndexOf('.', StringComparison.Ordinal) + 1)..]
            : table;
        var judgement = await judge.VerifyAsync(schema, tableName, expectations, strictRowCount);
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static Dictionary<string, object?> Row(int id) => new() { ["Id"] = id };

    private static RowExpectation PresentRow(Dictionary<string, object?> keyValues) =>
        RowExpectation.Present(keyValues, Columns());

    private static RowExpectation PresentRow(
        Dictionary<string, object?> keyValues,
        Dictionary<string, object?> expectedColumns
    ) => RowExpectation.Present(keyValues, expectedColumns);

    private static Dictionary<string, object?> Columns(params (string Name, object? Value)[] values)
    {
        var columns = new Dictionary<string, object?>();
        foreach (var (name, value) in values)
        {
            columns[name] = value;
        }

        return columns;
    }

    private sealed class Scenario<TContext> : IAsyncDisposable
        where TContext : DbContext
    {
        private readonly ServiceProvider _provider;

        public Scenario(
            TestPostgresDatabase database,
            ServiceProvider provider,
            AsyncServiceScope scope,
            TContext context
        )
        {
            _provider = provider;
            Database = database;
            Scope = scope;
            Context = context;
            Judge = new TablePostStateJudge(database.AdminConnectionString);
        }

        public TestPostgresDatabase Database { get; }

        public AsyncServiceScope Scope { get; }

        public TContext Context { get; }

        public TablePostStateJudge Judge { get; }

        public async Task<RetentionSweepResult> SweepAsync(RetentionSweepRequest request)
        {
            var sweep = Scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            return await sweep.ExecuteAsync(request);
        }

        public async Task<PlaceHoldOutcome> PlaceHoldAsync(RetainedRow row, string reason)
        {
            var holds = Scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
            return await holds.PlaceAsync(new PlaceHoldRequest(Guid.NewGuid(), row, reason));
        }

        public async ValueTask DisposeAsync()
        {
            await Scope.DisposeAsync();
            await _provider.DisposeAsync();
            await Database.DisposeAsync();
        }
    }

    // --- Scenario entities and contexts. ---

    [RetentionEntityId(CascadeParentEntityId)]
    [Retain("fk-cascade-parent", "Anchor")]
    private sealed class FkCascadeParent
    {
        public int Id { get; set; }

        public int? ParentId { get; set; }

        public FkCascadeParent? Parent { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId(CascadeChildEntityId)]
    [Retain("fk-cascade-child", "Anchor")]
    private sealed class FkCascadeChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public FkCascadeParent? Parent { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkCascadeUnmarked
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public FkCascadeParent? Parent { get; set; }
    }

    private sealed class FkCascadeContext(DbContextOptions<FkCascadeContext> options)
        : FkGraphDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkCascadeParent>(entity =>
            {
                entity.ToTable("oracle_fk_cascade_parent");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Parent)
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<FkCascadeChild>(entity =>
            {
                entity.ToTable("oracle_fk_cascade_child");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Parent)
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<FkCascadeUnmarked>(entity =>
            {
                entity.ToTable("oracle_fk_cascade_unmarked");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Parent)
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000033")]
    [Retain("fk-no-action-parent", "Anchor")]
    private sealed class FkNoActionParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000034")]
    [Retain("fk-no-action-child", "Anchor")]
    private sealed class FkNoActionChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public FkNoActionParent? Parent { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000035")]
    [Retain("fk-no-action-other", "Anchor")]
    private sealed class FkNoActionOther
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkNoActionContext(DbContextOptions<FkNoActionContext> options)
        : FkGraphDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkNoActionParent>(entity =>
            {
                entity.ToTable("oracle_fk_no_action_parent");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<FkNoActionChild>(entity =>
            {
                entity.ToTable("oracle_fk_no_action_child");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Parent)
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.NoAction);
            });
            modelBuilder.Entity<FkNoActionOther>(entity =>
            {
                entity.ToTable("oracle_fk_no_action_other");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000036")]
    [Retain("fk-restrict-parent", "Anchor")]
    private sealed class FkRestrictParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000037")]
    [Retain("fk-restrict-child", "Anchor")]
    private sealed class FkRestrictChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public FkRestrictParent? Parent { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000038")]
    [Retain("fk-restrict-other", "Anchor")]
    private sealed class FkRestrictOther
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkRestrictContext(DbContextOptions<FkRestrictContext> options)
        : FkGraphDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkRestrictParent>(entity =>
            {
                entity.ToTable("oracle_fk_restrict_parent");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<FkRestrictChild>(entity =>
            {
                entity.ToTable("oracle_fk_restrict_child");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Parent)
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<FkRestrictOther>(entity =>
            {
                entity.ToTable("oracle_fk_restrict_other");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000039")]
    [Retain("fk-set-null-parent", "Anchor")]
    private sealed class FkSetNullParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000040")]
    [Retain("fk-set-null-child", "Anchor")]
    private sealed class FkSetNullChild
    {
        public int Id { get; set; }

        public int? ParentId { get; set; }

        public FkSetNullParent? Parent { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkSetNullContext(DbContextOptions<FkSetNullContext> options)
        : FkGraphDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkSetNullParent>(entity =>
            {
                entity.ToTable("oracle_fk_set_null_parent");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<FkSetNullChild>(entity =>
            {
                entity.ToTable("oracle_fk_set_null_child");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Parent)
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.SetNull);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000041")]
    [Retain("fk-set-null-cols-parent", "Anchor")]
    private sealed class FkSetNullColsParent
    {
        public int Id { get; set; }

        public string Code { get; set; } = string.Empty;

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000042")]
    [Retain("fk-set-null-cols-child", "Anchor")]
    private sealed class FkSetNullColsChild
    {
        public int Id { get; set; }

        public int? OwnerId { get; set; }

        public string? OwnerCode { get; set; }

        public FkSetNullColsParent? Owner { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkSetNullColsContext(DbContextOptions<FkSetNullColsContext> options)
        : FkGraphDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkSetNullColsParent>(entity =>
            {
                entity.ToTable("oracle_fk_set_null_cols_parent");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<FkSetNullColsChild>(entity =>
            {
                entity.ToTable("oracle_fk_set_null_cols_child");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Owner)
                    .WithMany()
                    .HasForeignKey(e => new { e.OwnerId, e.OwnerCode })
                    .HasPrincipalKey(p => new { p.Id, p.Code })
                    .OnDelete(DeleteBehavior.SetNull)
                    .HasConstraintName("FK_oracle_fk_set_null_cols_child_owner");
            });
        }
    }

    // Shared host-model wiring for every fk-graph scenario: Cohort's internal ledger tables are
    // mapped into the host model exactly as a real host wires them, so the sweep can record runs
    // and the hold port can persist holds.
    private abstract class FkGraphDbContextBase(DbContextOptions options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            MapEntities(modelBuilder);
        }

        protected abstract void MapEntities(ModelBuilder modelBuilder);
    }
}
