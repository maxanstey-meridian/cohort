using System.Reflection;
using System.Text.RegularExpressions;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;
using static Cohort.Tests.Support.TestSqlHelpers;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/sweep-strategies.oracle.yaml (Decision D1). Test method
// names normalise (lowercase, alphanumeric only) to their row id (Decision D4). Active rows
// assert delivered behaviour; shortfall rows carry [Trait("OracleStatus", "shortfall")] (Decision
// D3), assert the locked expect, and fail plainly against today's Phase 0 stubs.
[Collection(PostgresCollection.Name)]
public sealed class SweepStrategiesOracleTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _sweepAt.AddDays(-30);
    private static readonly DateTimeOffset _oldStamp = new(2020, 1, 1, 0, 0, 0, TimeSpan.Zero);

    // --- Active rows: delivered marker attributes, writer factories, and column assignments. ---

    [Fact]
    public void Api_Attr_Anonymise()
    {
        AssertPropertyLevelUsage<AnonymiseAttribute>();

        var withLiteral = new AnonymiseAttribute(AnonymiseMethod.FixedLiteral, "[redacted]");
        withLiteral.Method.Should().Be(AnonymiseMethod.FixedLiteral);
        withLiteral.Literal.Should().Be("[redacted]");

        var withoutLiteral = new AnonymiseAttribute(AnonymiseMethod.Null);
        withoutLiteral.Method.Should().Be(AnonymiseMethod.Null);
        withoutLiteral.Literal.Should().BeNull();

        var methodProperty = typeof(AnonymiseAttribute).GetProperty(
            nameof(AnonymiseAttribute.Method)
        );
        Assert.NotNull(methodProperty);
        methodProperty.CanWrite.Should().BeFalse();

        var literalProperty = typeof(AnonymiseAttribute).GetProperty(
            nameof(AnonymiseAttribute.Literal)
        );
        Assert.NotNull(literalProperty);
        literalProperty.CanWrite.Should().BeFalse();
    }

    [Fact]
    public void Api_Attr_Anonymise_With()
    {
        AssertPropertyLevelUsage<AnonymiseWithAttribute>();

        var attribute = new AnonymiseWithAttribute(typeof(StaticEmailFactory));
        attribute.FactoryType.Should().Be<StaticEmailFactory>();

        var factoryProperty = typeof(AnonymiseWithAttribute).GetProperty(
            nameof(AnonymiseWithAttribute.FactoryType)
        );
        Assert.NotNull(factoryProperty);
        factoryProperty.CanWrite.Should().BeFalse();
    }

    [Fact]
    public void Api_Attr_Retention_Anonymised_At()
    {
        AssertPropertyLevelUsage<RetentionAnonymisedAtAttribute>();
        Activator.CreateInstance<RetentionAnonymisedAtAttribute>();
    }

    [Fact]
    public void Api_Ext_Soft_Delete_Writers_Custom()
    {
        var context = new ColumnAssignmentContext(
            typeof(CustomWriterEntity),
            "soft-delete-custom",
            null,
            _sweepAt
        );

        var writer = SoftDeleteWriters.Custom("ArchivedAt", assignmentContext =>
            [new ColumnAssignment.Set("DeletedBy", assignmentContext.Category)]
        );

        writer.MarkerPropertyName.Should().Be("ArchivedAt");
        writer
            .GetAssignments(context)
            .Should()
            .Equal(new ColumnAssignment.Set("DeletedBy", "soft-delete-custom"));
    }

    [Fact]
    public void Api_Ext_Soft_Delete_Writers_Flag_And_Timestamp()
    {
        var context = new ColumnAssignmentContext(
            typeof(FlagTimestampEntity),
            "soft-delete-flag-timestamp",
            null,
            _sweepAt
        );

        var withExtras = SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt", _ =>
            [
                new ColumnAssignment.Set("DeletedBy", "cohort"),
                new ColumnAssignment.Increment("Version"),
            ]
        );
        withExtras.MarkerPropertyName.Should().Be("IsDeleted");
        withExtras
            .GetAssignments(context)
            .Should()
            .Equal(
                new ColumnAssignment.Set("IsDeleted", true),
                new ColumnAssignment.Set("DeletedAt", _sweepAt),
                new ColumnAssignment.Set("DeletedBy", "cohort"),
                new ColumnAssignment.Increment("Version")
            );

        var withoutExtras = SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt");
        withoutExtras
            .GetAssignments(context)
            .Should()
            .Equal(
                new ColumnAssignment.Set("IsDeleted", true),
                new ColumnAssignment.Set("DeletedAt", _sweepAt)
            );
    }

    [Fact]
    public void Api_Ext_Soft_Delete_Writers_Timestamp_Only()
    {
        var context = new ColumnAssignmentContext(
            typeof(TimestampOnlyEntity),
            "soft-delete-timestamp-only",
            null,
            _sweepAt
        );

        var withExtras = SoftDeleteWriters.TimestampOnly("DeletedAt", _ =>
            [new ColumnAssignment.Increment("Version")]
        );
        withExtras.MarkerPropertyName.Should().Be("DeletedAt");
        withExtras
            .GetAssignments(context)
            .Should()
            .Equal(
                new ColumnAssignment.Set("DeletedAt", _sweepAt),
                new ColumnAssignment.Increment("Version")
            );

        var withoutExtras = SoftDeleteWriters.TimestampOnly("DeletedAt");
        withoutExtras.MarkerPropertyName.Should().Be("DeletedAt");
        withoutExtras
            .GetAssignments(context)
            .Should()
            .Equal([new ColumnAssignment.Set("DeletedAt", _sweepAt)]);
    }

    [Fact]
    public void Api_Type_Column_Assignment_Increment()
    {
        var defaultDelta = new ColumnAssignment.Increment("Version");
        defaultDelta.PropertyName.Should().Be("Version");
        defaultDelta.Delta.Should().Be(1);

        var explicitDelta = new ColumnAssignment.Increment("Version", 3);
        explicitDelta.PropertyName.Should().Be("Version");
        explicitDelta.Delta.Should().Be(3);

        typeof(ColumnAssignment.Increment)
            .GetProperty(nameof(ColumnAssignment.Increment.PropertyName))!
            .CanWrite.Should()
            .BeFalse();
        typeof(ColumnAssignment.Increment)
            .GetProperty(nameof(ColumnAssignment.Increment.Delta))!
            .CanWrite.Should()
            .BeFalse();
    }

    [Fact]
    public void Api_Type_Column_Assignment_Set()
    {
        var assignment = new ColumnAssignment.Set("DeletedBy", "cohort");
        assignment.PropertyName.Should().Be("DeletedBy");
        assignment.Value.Should().Be("cohort");

        var nullValue = new ColumnAssignment.Set("DeletedBy", null);
        nullValue.Value.Should().BeNull();

        typeof(ColumnAssignment.Set)
            .GetProperty(nameof(ColumnAssignment.Set.PropertyName))!
            .CanWrite.Should()
            .BeFalse();
        typeof(ColumnAssignment.Set)
            .GetProperty(nameof(ColumnAssignment.Set.Value))!
            .CanWrite.Should()
            .BeFalse();
    }

    // --- Shortfall rows: locked expects that today's Phase 0 stubs do not deliver yet. ---

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Anonymise_Factory_Execution_Mode_Per_Row()
    {
        var perRowCapture = new AnonymiseCaptureStore<PerRowEmailFactory>();
        await using var scenario = await OracleScenario.CreateAsync<PerRowFactoryContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-factory-per-row",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PerRowFactoryEntity>()
                    .AddRange([
                        new PerRowFactoryEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        },
                        new PerRowFactoryEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "b@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(perRowCapture);
                services.AddSingleton<PerRowEmailFactory>();
            }
        );

        ((int)AnonymiseFactoryExecutionMode.PerRow).Should().Be(1);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        perRowCapture.Captured.Should().HaveCount(2);
        perRowCapture.Captured.Should().OnlyContain(c => c.OriginalValue == null);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_factory_per_row",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "per-row-redacted")),
                    "AnonymisedAt"
                ),
                RowExpectation.Anonymised(
                    Row(2),
                    Columns(("Email", "per-row-redacted")),
                    "AnonymisedAt"
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Anonymise_Factory_Execution_Mode_Per_Row_With_Original_Value()
    {
        var withOriginalCapture = new AnonymiseCaptureStore<WithOriginalEmailFactory>();
        await using var scenario = await OracleScenario.CreateAsync<WithOriginalFactoryContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-factory-with-original",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<WithOriginalFactoryEntity>()
                    .AddRange([
                        new WithOriginalFactoryEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        },
                        new WithOriginalFactoryEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "b@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(withOriginalCapture);
                services.AddSingleton<WithOriginalEmailFactory>();
            }
        );

        ((int)AnonymiseFactoryExecutionMode.PerRowWithOriginalValue).Should().Be(2);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        withOriginalCapture.Captured.Should().HaveCount(2);
        withOriginalCapture
            .Captured.Select(c => c.OriginalValue)
            .Should()
            .BeEquivalentTo(["a@example.com", "b@example.com"]);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_factory_with_original",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "a@example.com-echo")),
                    "AnonymisedAt"
                ),
                RowExpectation.Anonymised(
                    Row(2),
                    Columns(("Email", "b@example.com-echo")),
                    "AnonymisedAt"
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Anonymise_Factory_Execution_Mode_Static()
    {
        var staticCapture = new AnonymiseCaptureStore<StaticEmailFactory>();
        await using var scenario = await OracleScenario.CreateAsync<StaticFactoryContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-factory-static",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<StaticFactoryEntity>()
                    .AddRange([
                        new StaticFactoryEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        },
                        new StaticFactoryEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "b@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(staticCapture);
                services.AddSingleton<StaticEmailFactory>();
            }
        );

        ((int)AnonymiseFactoryExecutionMode.Static).Should().Be(0);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        staticCapture.Captured.Should().HaveCount(1);
        staticCapture.Captured[0].OriginalValue.Should().BeNull();

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_factory_static",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "static-redacted")),
                    "AnonymisedAt"
                ),
                RowExpectation.Anonymised(
                    Row(2),
                    Columns(("Email", "static-redacted")),
                    "AnonymisedAt"
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Anonymise_Method_Empty_String()
    {
        await using var scenario = await OracleScenario.CreateAsync<EmptyStringAnonymiseContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-empty-string",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<EmptyStringAnonymiseEntity>()
                    .Add(
                        new EmptyStringAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        ((int)AnonymiseMethod.EmptyString).Should().Be(1);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_anon_empty_string",
            [RowExpectation.Anonymised(Row(1), Columns(("Email", string.Empty)), "AnonymisedAt")]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Anonymise_Method_Fixed_Literal()
    {
        await using var scenario = await OracleScenario.CreateAsync<FixedLiteralAnonymiseContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-fixed-literal",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<FixedLiteralAnonymiseEntity>()
                    .Add(
                        new FixedLiteralAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        ((int)AnonymiseMethod.FixedLiteral).Should().Be(2);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_anon_fixed_literal",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "redacted-literal")),
                    "AnonymisedAt"
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Anonymise_Method_Null()
    {
        await using var scenario = await OracleScenario.CreateAsync<NullAnonymiseContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-null",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<NullAnonymiseEntity>()
                    .Add(
                        new NullAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        ((int)AnonymiseMethod.Null).Should().Be(0);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_anon_null",
            [RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "AnonymisedAt")]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Retention_Strategy_Anonymise()
    {
        await using var scenario = await OracleScenario.CreateAsync<NullAnonymiseContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-null",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<NullAnonymiseEntity>()
                    .AddRange([
                        new NullAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        },
                        new NullAnonymiseEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "b@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        ((int)RetentionStrategy.Anonymise).Should().Be(2);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_anon_null",
            [
                RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "AnonymisedAt"),
                RowExpectation.Anonymised(Row(2), Columns(("Email", null)), "AnonymisedAt"),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Retention_Strategy_Purge()
    {
        await using var scenario = await OracleScenario.CreateAsync<PurgeContext>(
            fixture,
            new StaticRuleProvider(
                ("purge-only", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<PurgeEntity>()
                    .AddRange([
                        new PurgeEntity { Id = 1, Anchor = _dueAnchor },
                        new PurgeEntity { Id = 2, Anchor = _dueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        ((int)RetentionStrategy.Purge).Should().Be(0);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_purge",
            [RowExpectation.Purged(Row(1)), RowExpectation.Purged(Row(2))]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Retention_Strategy_Soft_Delete()
    {
        await using var scenario = await OracleScenario.CreateAsync<FlagTimestampContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-flag-timestamp",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt")),
            async context =>
            {
                context
                    .Set<FlagTimestampEntity>()
                    .AddRange([
                        new FlagTimestampEntity { Id = 1, Anchor = _dueAnchor },
                        new FlagTimestampEntity { Id = 2, Anchor = _dueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        ((int)RetentionStrategy.SoftDelete).Should().Be(1);

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_flag_ts",
            [
                RowExpectation.SoftDeleted(
                    Row(1),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
                RowExpectation.SoftDeleted(
                    Row(2),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Ext_Service_Collection_Extensions_Add_Retirement_Step()
    {
        var outboxCapture = new OutboxStepCaptureStore();
        await using var scenario = await OracleScenario.CreateAsync<StepOutboxContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "retirement-steps",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context.Set<StepEntity>().Add(new StepEntity { Id = 1, Anchor = _dueAnchor });
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(outboxCapture);
                services.AddRetirementStep<StepEntity, OutboxStep>();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_step_rows",
            [RowExpectation.Purged(Row(1))]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_step_outbox",
            [
                RowExpectation.Present(
                    Row(1),
                    Columns(
                        ("EntityRowId", 1),
                        ("SweepId", result.SweepId),
                        ("Strategy", (int)RetentionStrategy.Purge),
                        ("At", _sweepAt)
                    )
                ),
            ]
        );

        // The outbox write belongs to the retiring batch's transaction: a second connection
        // saw none of it while the sweep was still running.
        outboxCapture.OutboxRowsVisibleMidSweep.Should().NotBeEmpty();
        outboxCapture
            .OutboxRowsVisibleMidSweep.Should()
            .OnlyContain(visible => visible == 0, "the step's write may not commit independently");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Anonymise_Update_Hook_Get_Assignments()
    {
        var capture = new StatementLogCapture(fixture);
        await using var scenario = await OracleScenario.CreateAsync<NullAnonymiseContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-null",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .Anonymise("AnonymisedAt", _ =>
                        [new ColumnAssignment.Set("DeletedBy", "cohort")]
                    ),
            async context =>
            {
                context
                    .Set<NullAnonymiseEntity>()
                    .Add(
                        new NullAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_anon_null",
            [
                RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "AnonymisedAt"),
                RowExpectation.Present(Row(1), Columns(("DeletedBy", "cohort"))),
            ]
        );

        // The hook's DeletedBy assignment landed in the same SQL UPDATE as the redaction and
        // the anonymised-at stamp.
        await AssertSingleUpdateStatementAsync(
            capture,
            "oracle_anon_null",
            "Email",
            "AnonymisedAt",
            "DeletedBy"
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Anonymise_Value_Factory_Create()
    {
        var staticCapture = new AnonymiseCaptureStore<StaticEmailFactory>();
        await using var scenario = await OracleScenario.CreateAsync<StaticFactoryContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-factory-static",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<StaticFactoryEntity>()
                    .Add(
                        new StaticFactoryEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(staticCapture);
                services.AddSingleton<StaticEmailFactory>();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        staticCapture.Captured.Should().HaveCount(1);
        var captured = staticCapture.Captured[0];
        captured.EntityType.Should().Be<StaticFactoryEntity>();
        captured.MemberName.Should().Be("Email");
        captured.OriginalValue.Should().BeNull();
        captured.Now.Should().Be(_sweepAt);
        captured.TenantId.Should().BeNull();

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_factory_static",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "static-redacted")),
                    "AnonymisedAt"
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Anonymise_Value_Factory_Execution_Mode()
    {
        var staticCapture = new AnonymiseCaptureStore<StaticEmailFactory>();
        var perRowCapture = new AnonymiseCaptureStore<PerRowEmailFactory>();
        await using var scenario = await OracleScenario.CreateAsync<MixedFactoryContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-factory-static",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                ),
                (
                    "anonymise-factory-per-row",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<StaticFactoryEntity>()
                    .AddRange([
                        new StaticFactoryEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        },
                        new StaticFactoryEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "b@example.com",
                        },
                    ]);
                context
                    .Set<PerRowFactoryEntity>()
                    .AddRange([
                        new PerRowFactoryEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "c@example.com",
                        },
                        new PerRowFactoryEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "d@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(staticCapture);
                services.AddSingleton(perRowCapture);
                services.AddSingleton<StaticEmailFactory>();
                services.AddSingleton<PerRowEmailFactory>();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        staticCapture.Captured.Should().HaveCount(1);
        perRowCapture.Captured.Should().HaveCount(2);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_factory_static",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "static-redacted")),
                    "AnonymisedAt"
                ),
                RowExpectation.Anonymised(
                    Row(2),
                    Columns(("Email", "static-redacted")),
                    "AnonymisedAt"
                ),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_factory_per_row",
            [
                RowExpectation.Anonymised(
                    Row(1),
                    Columns(("Email", "per-row-redacted")),
                    "AnonymisedAt"
                ),
                RowExpectation.Anonymised(
                    Row(2),
                    Columns(("Email", "per-row-redacted")),
                    "AnonymisedAt"
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Retention_Step_Execute_Async()
    {
        var outboxCapture = new OutboxStepCaptureStore();
        await using var scenario = await OracleScenario.CreateAsync<StepOutboxContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "retirement-steps",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<StepEntity>()
                    .AddRange([
                        new StepEntity { Id = 1, Anchor = _dueAnchor },
                        new StepEntity { Id = 2, Anchor = _dueAnchor },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(outboxCapture);
                services.AddRetirementStep<StepEntity, OutboxStep>();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_step_rows",
            [RowExpectation.Purged(Row(1)), RowExpectation.Purged(Row(2))]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_step_outbox",
            [
                RowExpectation.Present(
                    Columns(("EntityRowId", 1)),
                    Columns(
                        ("SweepId", result.SweepId),
                        ("Category", "retirement-steps"),
                        ("Strategy", (int)RetentionStrategy.Purge),
                        ("At", _sweepAt)
                    )
                ),
                RowExpectation.Present(
                    Columns(("EntityRowId", 2)),
                    Columns(
                        ("SweepId", result.SweepId),
                        ("Category", "retirement-steps"),
                        ("Strategy", (int)RetentionStrategy.Purge),
                        ("At", _sweepAt)
                    )
                ),
            ]
        );

        // The outbox writes belong to the retiring batch's transaction: a second connection
        // saw none of them while the sweep was still running.
        outboxCapture.OutboxRowsVisibleMidSweep.Should().NotBeEmpty();
        outboxCapture
            .OutboxRowsVisibleMidSweep.Should()
            .OnlyContain(visible => visible == 0, "the step's write may not commit independently");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Soft_Delete_Writer_Get_Assignments()
    {
        var writer = new CapturingSoftDeleteWriter("IsDeleted", "DeletedAt");
        var tenantId = Guid.Parse("44444444-4444-4444-4444-444444444444");
        var otherTenantId = Guid.Parse("55555555-5555-5555-5555-555555555555");

        await using var scenario = await OracleScenario.CreateAsync<FlagTimestampContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-flag-timestamp",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options => options.MultiTenant("TenantId").SoftDelete(writer),
            async context =>
            {
                context
                    .Set<FlagTimestampEntity>()
                    .AddRange([
                        new FlagTimestampEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            TenantId = tenantId,
                        },
                        new FlagTimestampEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            TenantId = otherTenantId,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(tenantId), _sweepAt)
        );

        writer.CapturedContexts.Should().HaveCount(1);
        var captured = writer.CapturedContexts[0];
        captured.EntityType.Should().Be<FlagTimestampEntity>();
        captured.Category.Should().Be("soft-delete-flag-timestamp");
        captured.TenantId.Should().Be(tenantId);
        captured.Now.Should().Be(_sweepAt);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_flag_ts",
            [
                RowExpectation.SoftDeleted(
                    Row(1),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
                RowExpectation.Present(
                    Row(2),
                    Columns(("TenantId", otherTenantId), ("IsDeleted", false))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Soft_Delete_Writer_Marker_Property_Name()
    {
        await using var scenario = await OracleScenario.CreateAsync<FlagTimestampContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-flag-timestamp",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt")),
            async context =>
            {
                context
                    .Set<FlagTimestampEntity>()
                    .AddRange([
                        new FlagTimestampEntity { Id = 1, Anchor = _dueAnchor },
                        new FlagTimestampEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            IsDeleted = true,
                            DeletedAt = _oldStamp,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        SoftDeleteWriters
            .FlagAndTimestamp("IsDeleted", "DeletedAt")
            .MarkerPropertyName.Should()
            .Be("IsDeleted");

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_flag_ts",
            [
                RowExpectation.SoftDeleted(
                    Row(1),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
                RowExpectation.Present(
                    Row(2),
                    Columns(("IsDeleted", true), ("DeletedAt", _oldStamp))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Soft_Delete_Custom_Writer()
    {
        await using var scenario = await OracleScenario.CreateAsync<CustomWriterContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-custom",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(
                        SoftDeleteWriters.Custom("ArchivedAt", context =>
                            [
                                new ColumnAssignment.Set("ArchivedAt", context.Now),
                                new ColumnAssignment.Set("DeletedBy", "cohort"),
                                new ColumnAssignment.Set("UpdatedAt", context.Now),
                                new ColumnAssignment.Increment("Version"),
                            ]
                        )
                    ),
            async context =>
            {
                context
                    .Set<CustomWriterEntity>()
                    .Add(
                        new CustomWriterEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Version = 1,
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_custom",
            [
                RowExpectation.SoftDeleted(Row(1), null, "ArchivedAt", _sweepAt.AddSeconds(-1)),
                RowExpectation.Present(
                    Row(1),
                    Columns(("DeletedBy", "cohort"), ("UpdatedAt", _sweepAt), ("Version", 2))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Soft_Delete_Flag_And_Timestamp()
    {
        await using var scenario = await OracleScenario.CreateAsync<FlagTimestampContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-flag-timestamp",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt", _ =>
                        [
                            new ColumnAssignment.Set("DeletedBy", "cohort"),
                            new ColumnAssignment.Increment("Version"),
                        ]
                    ),
            async context =>
            {
                context
                    .Set<FlagTimestampEntity>()
                    .Add(
                        new FlagTimestampEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Version = 1,
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_flag_ts",
            [
                RowExpectation.SoftDeleted(
                    Row(1),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
                RowExpectation.Present(Row(1), Columns(("DeletedBy", "cohort"), ("Version", 2))),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Soft_Delete_Timestamp_Only()
    {
        await using var scenario = await OracleScenario.CreateAsync<TimestampOnlyContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-timestamp-only",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options.SingleTenant().SoftDelete(SoftDeleteWriters.TimestampOnly("DeletedAt")),
            async context =>
            {
                context
                    .Set<TimestampOnlyEntity>()
                    .AddRange([
                        new TimestampOnlyEntity { Id = 1, Anchor = _dueAnchor },
                        new TimestampOnlyEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            DeletedAt = _oldStamp,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_ts_only",
            [
                RowExpectation.SoftDeleted(Row(1), null, "DeletedAt", _sweepAt.AddSeconds(-1)),
                RowExpectation.Present(Row(1), Columns(("IsDeleted", false))),
                RowExpectation.Present(
                    Row(2),
                    Columns(("IsDeleted", false), ("DeletedAt", _oldStamp))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Soft_Delete_Unconfigured_Refused()
    {
        await using var scenario = await OracleScenario.CreateAsync<RefusalContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "refusal-soft-delete",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                ("refusal-purge", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
                (
                    "refusal-anonymise",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<UnconfiguredSoftDeleteEntity>()
                    .AddRange([
                        new UnconfiguredSoftDeleteEntity { Id = 1, Anchor = _dueAnchor },
                        new UnconfiguredSoftDeleteEntity { Id = 2, Anchor = _dueAnchor },
                    ]);
                context
                    .Set<RefusalPurgeEntity>()
                    .Add(new RefusalPurgeEntity { Id = 1, Anchor = _dueAnchor });
                context
                    .Set<UnmarkedAnonymiseEntity>()
                    .Add(
                        new UnmarkedAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result
            .EntityFailures.Should()
            .Contain(failure =>
                failure.Contains(nameof(UnconfiguredSoftDeleteEntity), StringComparison.Ordinal)
            );
        result
            .EntityFailures.Should()
            .Contain(failure =>
                failure.Contains(nameof(UnmarkedAnonymiseEntity), StringComparison.Ordinal)
            );

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_refusal_sd",
            [
                RowExpectation.Present(Row(1), Columns(("IsDeleted", false))),
                RowExpectation.Present(Row(2), Columns(("IsDeleted", false))),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_refusal_purge",
            [RowExpectation.Purged(Row(1))]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_refusal_anon",
            [RowExpectation.Present(Row(1), Columns(("Email", "a@example.com")))]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Strategy_Anonymise()
    {
        var capture = new StatementLogCapture(fixture);
        await using var scenario = await OracleScenario.CreateAsync<NullAnonymiseContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-null",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .Anonymise("AnonymisedAt", _ => [new ColumnAssignment.Increment("Version")]),
            async context =>
            {
                context
                    .Set<NullAnonymiseEntity>()
                    .Add(
                        new NullAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                            Version = 1,
                        }
                    );
                await context.SaveChangesAsync();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_anon_null",
            [
                RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "AnonymisedAt"),
                RowExpectation.Present(Row(1), Columns(("Version", 2))),
            ]
        );

        // The redaction, the anonymised-at stamp, and the hook's Version increment all landed
        // in a single UPDATE.
        await AssertSingleUpdateStatementAsync(
            capture,
            "oracle_anon_null",
            "Email",
            "AnonymisedAt",
            "Version"
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Strategy_Soft_Delete()
    {
        await using var scenario = await OracleScenario.CreateAsync<FlagTimestampContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-flag-timestamp",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(
                        SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt", _ =>
                            [new ColumnAssignment.Set("DeletedBy", "cohort")]
                        )
                    ),
            async context =>
            {
                context
                    .Set<FlagTimestampEntity>()
                    .AddRange([
                        new FlagTimestampEntity { Id = 1, Anchor = _dueAnchor },
                        new FlagTimestampEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            IsDeleted = true,
                            DeletedAt = _oldStamp,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_flag_ts",
            [
                RowExpectation.SoftDeleted(
                    Row(1),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
                RowExpectation.Present(Row(1), Columns(("DeletedBy", "cohort"))),
                RowExpectation.Present(
                    Row(2),
                    Columns(("IsDeleted", true), ("DeletedAt", _oldStamp), ("DeletedBy", null))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Anonymise_Stamp()
    {
        var capture = new StatementLogCapture(fixture);
        await using var scenario = await OracleScenario.CreateAsync<AnonymiseStampContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "anonymise-stamp-marked",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                ),
                (
                    "anonymise-stamp-unmarked",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .Anonymise("AnonymisedAt", _ =>
                        [new ColumnAssignment.Set("DeletedBy", "cohort")]
                    ),
            async context =>
            {
                context
                    .Set<MarkedAnonymiseEntity>()
                    .Add(
                        new MarkedAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "a@example.com",
                        }
                    );
                context
                    .Set<UnmarkedAnonymiseEntity>()
                    .Add(
                        new UnmarkedAnonymiseEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "b@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_stamp_marked",
            [
                RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "RedactedAt"),
                RowExpectation.Present(Row(1), Columns(("DeletedBy", "cohort"))),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_stamp_unmarked",
            [RowExpectation.Present(Row(1), Columns(("Email", "b@example.com")))]
        );

        result
            .EntityFailures.Should()
            .Contain(failure =>
                failure.Contains(nameof(UnmarkedAnonymiseEntity), StringComparison.Ordinal)
            );

        // The [RetentionAnonymisedAt]-marked RedactedAt stamp and the hook's DeletedBy
        // assignment landed in the same SQL UPDATE as the redaction.
        await AssertSingleUpdateStatementAsync(
            capture,
            "oracle_stamp_marked",
            "Email",
            "RedactedAt",
            "DeletedBy"
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Retirement_Steps()
    {
        var outboxCapture = new OutboxStepCaptureStore();
        await using var scenario = await OracleScenario.CreateAsync<StepOutboxContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "retirement-steps",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<StepEntity>()
                    .AddRange([
                        new StepEntity { Id = 1, Anchor = _dueAnchor },
                        new StepEntity { Id = 2, Anchor = _dueAnchor },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(outboxCapture);
                services.AddRetirementStep<StepEntity, OutboxStep>();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_step_rows",
            [RowExpectation.Purged(Row(1)), RowExpectation.Purged(Row(2))]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_step_outbox",
            [
                RowExpectation.Present(
                    Columns(("EntityRowId", 1)),
                    Columns(("SweepId", result.SweepId))
                ),
                RowExpectation.Present(
                    Columns(("EntityRowId", 2)),
                    Columns(("SweepId", result.SweepId))
                ),
            ]
        );

        // The outbox writes belong to the retiring batch's transaction: a second connection
        // saw none of them while the sweep was still running.
        outboxCapture.OutboxRowsVisibleMidSweep.Should().NotBeEmpty();
        outboxCapture
            .OutboxRowsVisibleMidSweep.Should()
            .OnlyContain(visible => visible == 0, "the step's write may not commit independently");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Soft_Delete_Config()
    {
        await using var scenario = await OracleScenario.CreateAsync<ConfigRefusalContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "config-soft-delete",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                (
                    "config-refusal",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options => options.SingleTenant().SoftDeleteFlagAndTimestamp("Archived", "ArchivedAt"),
            async context =>
            {
                context
                    .Set<CustomNamesSoftDeleteEntity>()
                    .Add(new CustomNamesSoftDeleteEntity { Id = 1, Anchor = _dueAnchor });
                context
                    .Set<ConfigRefusalEntity>()
                    .Add(new ConfigRefusalEntity { Id = 1, Anchor = _dueAnchor });
                await context.SaveChangesAsync();
            }
        );

        var options = scenario.Scope.ServiceProvider.GetRequiredService<CohortOptions>();
        options.SoftDeleteWriter.Should().NotBeNull();
        options.SoftDeleteWriter!.MarkerPropertyName.Should().Be("Archived");

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_config_custom",
            [RowExpectation.SoftDeleted(Row(1), "Archived", "ArchivedAt", _sweepAt.AddSeconds(-1))]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_config_refusal",
            [RowExpectation.Present(Row(1), Columns(("IsDeleted", false)))]
        );

        result
            .EntityFailures.Should()
            .Contain(failure =>
                failure.Contains(nameof(ConfigRefusalEntity), StringComparison.Ordinal)
            );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Soft_Delete_In_Scope()
    {
        await using var scenario = await OracleScenario.CreateAsync<MixedScopeContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-flag-timestamp",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                (
                    "soft-delete-legacy",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt"),
            async context =>
            {
                context
                    .Set<FlagTimestampEntity>()
                    .AddRange([
                        new FlagTimestampEntity { Id = 1, Anchor = _dueAnchor },
                        new FlagTimestampEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            IsDeleted = true,
                            DeletedAt = _oldStamp,
                        },
                    ]);
                context
                    .Set<LegacySoftDeleteEntity>()
                    .Add(
                        new LegacySoftDeleteEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            IsDeleted = true,
                            DeletedAt = _oldStamp,
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_flag_ts",
            [
                RowExpectation.SoftDeleted(
                    Row(1),
                    "IsDeleted",
                    "DeletedAt",
                    _sweepAt.AddSeconds(-1)
                ),
                RowExpectation.Present(
                    Row(2),
                    Columns(("IsDeleted", true), ("DeletedAt", _oldStamp))
                ),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_legacy",
            [RowExpectation.Purged(Row(1))]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Soft_Delete_Timestamp_Only()
    {
        await using var scenario = await OracleScenario.CreateAsync<TimestampOnlyContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "soft-delete-timestamp-only",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                )
            ),
            options => options.SingleTenant().SoftDeleteTimestampOnly("DeletedAt"),
            async context =>
            {
                context
                    .Set<TimestampOnlyEntity>()
                    .AddRange([
                        new TimestampOnlyEntity { Id = 1, Anchor = _dueAnchor },
                        new TimestampOnlyEntity
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            DeletedAt = _oldStamp,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var options = scenario.Scope.ServiceProvider.GetRequiredService<CohortOptions>();
        options.SoftDeleteWriter.Should().NotBeNull();
        options.SoftDeleteWriter!.MarkerPropertyName.Should().Be("DeletedAt");

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sd_ts_only",
            [
                RowExpectation.SoftDeleted(Row(1), null, "DeletedAt", _sweepAt.AddSeconds(-1)),
                RowExpectation.Present(Row(1), Columns(("IsDeleted", false))),
                RowExpectation.Present(
                    Row(2),
                    Columns(("IsDeleted", false), ("DeletedAt", _oldStamp))
                ),
            ]
        );
    }

    // --- Shared scenario plumbing. ---

    private static void AssertPropertyLevelUsage<TAttribute>()
        where TAttribute : Attribute
    {
        var usage = typeof(TAttribute).GetCustomAttribute<AttributeUsageAttribute>();
        Assert.NotNull(usage);
        usage.ValidOn.Should().Be(AttributeTargets.Property);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();
    }

    // Locked expects pin hook assignments landing "in the same SQL UPDATE" as the
    // anonymisation: exactly one UPDATE statement may touch the entity's table, and it must
    // name every column that update is claimed to apply.
    private static async Task AssertSingleUpdateStatementAsync(
        StatementLogCapture capture,
        string table,
        params string[] columnNames
    )
    {
        var statements = await capture.ReadStatementsAsync();
        var updates = statements
            .Where(statement =>
                Regex.IsMatch(
                    statement,
                    @"(?<!\b(?:FOR|KEY)\s+)\bUPDATE\b",
                    RegexOptions.IgnoreCase
                ) && statement.Contains(table, StringComparison.Ordinal)
            )
            .ToList();

        updates.Should().HaveCount(1, $"{table} must be updated by exactly one SQL statement");
        foreach (var columnName in columnNames)
        {
            updates[0]
                .Should()
                .Contain($"\"{columnName}\"", $"{columnName} must be assigned in that UPDATE");
        }
    }

    // --- Scenario entities and contexts. ---

    [RetentionEntityId("10000000-0000-0000-0000-000000000001")]
    [Retain("soft-delete-flag-timestamp", "Anchor")]
    private sealed class FlagTimestampEntity
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }

        public string? DeletedBy { get; set; }

        public long Version { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000002")]
    [Retain("soft-delete-legacy", "Anchor")]
    private sealed class LegacySoftDeleteEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000003")]
    [Retain("soft-delete-timestamp-only", "Anchor")]
    private sealed class TimestampOnlyEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000004")]
    [Retain("soft-delete-custom", "Anchor")]
    private sealed class CustomWriterEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public DateTimeOffset? ArchivedAt { get; set; }

        public string? DeletedBy { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }

        public long Version { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000005")]
    [Retain("refusal-soft-delete", "Anchor")]
    private sealed class UnconfiguredSoftDeleteEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000006")]
    [Retain("refusal-purge", "Anchor")]
    private sealed class RefusalPurgeEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000007")]
    [Retain("refusal-anonymise", "Anchor")]
    private sealed class UnmarkedAnonymiseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000008")]
    [Retain("config-soft-delete", "Anchor")]
    private sealed class CustomNamesSoftDeleteEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool Archived { get; set; }

        public DateTimeOffset? ArchivedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000009")]
    [Retain("config-refusal", "Anchor")]
    private sealed class ConfigRefusalEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000010")]
    [Retain("anonymise-null", "Anchor")]
    private sealed class NullAnonymiseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }

        public long Version { get; set; }

        public string? DeletedBy { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000011")]
    [Retain("anonymise-empty-string", "Anchor")]
    private sealed class EmptyStringAnonymiseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.EmptyString)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000012")]
    [Retain("anonymise-fixed-literal", "Anchor")]
    private sealed class FixedLiteralAnonymiseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "redacted-literal")]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000013")]
    [Retain("anonymise-stamp-marked", "Anchor")]
    private sealed class MarkedAnonymiseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? RedactedAt { get; set; }

        public string? DeletedBy { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000014")]
    [Retain("anonymise-factory-static", "Anchor")]
    private sealed class StaticFactoryEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(StaticEmailFactory))]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000015")]
    [Retain("anonymise-factory-per-row", "Anchor")]
    private sealed class PerRowFactoryEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(PerRowEmailFactory))]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000016")]
    [Retain("anonymise-factory-with-original", "Anchor")]
    private sealed class WithOriginalFactoryEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(WithOriginalEmailFactory))]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000017")]
    [Retain("purge-only", "Anchor")]
    private sealed class PurgeEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("10000000-0000-0000-0000-000000000018")]
    [Retain("retirement-steps", "Anchor")]
    private sealed class StepEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class StepOutboxRow
    {
        public long Id { get; set; }

        public Guid SweepId { get; set; }

        public int EntityRowId { get; set; }

        public string Category { get; set; } = string.Empty;

        public int Strategy { get; set; }

        public DateTimeOffset At { get; set; }
    }

    private sealed class FlagTimestampContext(DbContextOptions<FlagTimestampContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<FlagTimestampEntity>(entity =>
            {
                entity.ToTable("oracle_sd_flag_ts");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class MixedScopeContext(DbContextOptions<MixedScopeContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<FlagTimestampEntity>(entity =>
            {
                entity.ToTable("oracle_sd_flag_ts");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<LegacySoftDeleteEntity>(entity =>
            {
                entity.ToTable("oracle_sd_legacy");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class TimestampOnlyContext(DbContextOptions<TimestampOnlyContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<TimestampOnlyEntity>(entity =>
            {
                entity.ToTable("oracle_sd_ts_only");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class CustomWriterContext(DbContextOptions<CustomWriterContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<CustomWriterEntity>(entity =>
            {
                entity.ToTable("oracle_sd_custom");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class RefusalContext(DbContextOptions<RefusalContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<UnconfiguredSoftDeleteEntity>(entity =>
            {
                entity.ToTable("oracle_refusal_sd");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<RefusalPurgeEntity>(entity =>
            {
                entity.ToTable("oracle_refusal_purge");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<UnmarkedAnonymiseEntity>(entity =>
            {
                entity.ToTable("oracle_refusal_anon");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class ConfigRefusalContext(DbContextOptions<ConfigRefusalContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<CustomNamesSoftDeleteEntity>(entity =>
            {
                entity.ToTable("oracle_config_custom");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<ConfigRefusalEntity>(entity =>
            {
                entity.ToTable("oracle_config_refusal");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class NullAnonymiseContext(DbContextOptions<NullAnonymiseContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<NullAnonymiseEntity>(entity =>
            {
                entity.ToTable("oracle_anon_null");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class EmptyStringAnonymiseContext(
        DbContextOptions<EmptyStringAnonymiseContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<EmptyStringAnonymiseEntity>(entity =>
            {
                entity.ToTable("oracle_anon_empty_string");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class FixedLiteralAnonymiseContext(
        DbContextOptions<FixedLiteralAnonymiseContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<FixedLiteralAnonymiseEntity>(entity =>
            {
                entity.ToTable("oracle_anon_fixed_literal");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class AnonymiseStampContext(DbContextOptions<AnonymiseStampContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<MarkedAnonymiseEntity>(entity =>
            {
                entity.ToTable("oracle_stamp_marked");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<UnmarkedAnonymiseEntity>(entity =>
            {
                entity.ToTable("oracle_stamp_unmarked");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class StaticFactoryContext(DbContextOptions<StaticFactoryContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<StaticFactoryEntity>(entity =>
            {
                entity.ToTable("oracle_factory_static");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class PerRowFactoryContext(DbContextOptions<PerRowFactoryContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<PerRowFactoryEntity>(entity =>
            {
                entity.ToTable("oracle_factory_per_row");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class WithOriginalFactoryContext(
        DbContextOptions<WithOriginalFactoryContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<WithOriginalFactoryEntity>(entity =>
            {
                entity.ToTable("oracle_factory_with_original");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class MixedFactoryContext(DbContextOptions<MixedFactoryContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<StaticFactoryEntity>(entity =>
            {
                entity.ToTable("oracle_factory_static");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<PerRowFactoryEntity>(entity =>
            {
                entity.ToTable("oracle_factory_per_row");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class PurgeContext(DbContextOptions<PurgeContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<PurgeEntity>(entity =>
            {
                entity.ToTable("oracle_purge");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class StepOutboxContext(DbContextOptions<StepOutboxContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            modelBuilder.Entity<StepEntity>(entity =>
            {
                entity.ToTable("oracle_step_rows");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<StepOutboxRow>(entity =>
            {
                entity.ToTable("oracle_step_outbox");
                entity.HasKey(e => e.Id);
            });
        }
    }

    // --- Test doubles. ---

    private sealed class CapturingSoftDeleteWriter(
        string markerPropertyName,
        string deletedAtPropertyName
    ) : ISoftDeleteWriter
    {
        public List<ColumnAssignmentContext> CapturedContexts { get; } = [];

        public string MarkerPropertyName => markerPropertyName;

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)
        {
            CapturedContexts.Add(context);
            return
            [
                new ColumnAssignment.Set(markerPropertyName, true),
                new ColumnAssignment.Set(deletedAtPropertyName, context.Now),
            ];
        }
    }

    private sealed class AnonymiseCaptureStore<TFactory>
        where TFactory : IAnonymiseValueFactory
    {
        public List<AnonymiseValueContext> Captured { get; } = [];
    }

    private sealed class StaticEmailFactory(AnonymiseCaptureStore<StaticEmailFactory> capture)
        : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context)
        {
            capture.Captured.Add(context);
            return "static-redacted";
        }
    }

    private sealed class PerRowEmailFactory(AnonymiseCaptureStore<PerRowEmailFactory> capture)
        : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context)
        {
            capture.Captured.Add(context);
            return "per-row-redacted";
        }
    }

    private sealed class WithOriginalEmailFactory(
        AnonymiseCaptureStore<WithOriginalEmailFactory> capture
    ) : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context)
        {
            capture.Captured.Add(context);
            return context.OriginalValue is string original
                ? original + "-echo"
                : "echo-missing-original";
        }
    }

    private sealed class OutboxStepCaptureStore
    {
        public List<long> OutboxRowsVisibleMidSweep { get; } = [];
    }

    // Writes the step's outbox row through the shared scoped context, then reads the outbox
    // table through a second connection. A write that commits independently of the retiring
    // batch's transaction is already visible to that second connection mid-sweep, while a
    // write inside the batch's transaction is not (PostgreSQL MVCC), so every recorded count
    // pins the in-transaction half of the retirement-step rows.
    private sealed class OutboxStep(StepOutboxContext context, OutboxStepCaptureStore capture)
        : IRetentionStep<StepEntity>
    {
        public async Task ExecuteAsync(
            StepEntity row,
            RetirementStepContext stepContext,
            CancellationToken cancellationToken = default
        )
        {
            context
                .Set<StepOutboxRow>()
                .Add(
                    new StepOutboxRow
                    {
                        SweepId = stepContext.SweepId,
                        EntityRowId = row.Id,
                        Category = stepContext.Category,
                        Strategy = (int)stepContext.Strategy,
                        At = stepContext.At,
                    }
                );
            await context.SaveChangesAsync(cancellationToken);

            await using var observer = new NpgsqlConnection(context.Database.GetConnectionString());
            await observer.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT COUNT(*) FROM oracle_step_outbox;",
                observer
            );
            var observed = await command.ExecuteScalarAsync(cancellationToken);
            if (observed is not long visible)
            {
                throw new InvalidOperationException(
                    "The mid-sweep outbox observation did not return a count."
                );
            }

            capture.OutboxRowsVisibleMidSweep.Add(visible);
        }
    }
}
