using System.Reflection;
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
using Xunit;
using static Cohort.Tests.Support.TestSqlHelpers;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/sweep-purge.oracle.yaml (Decision D1). Test method names
// normalise (lowercase, alphanumeric only) to their row id (Decision D4). All rows are active and
// assert delivered behaviour. Every sweep scenario wires ConfigureCohortTables("cohort") into its
// host model so the cohort ledger tables exist for the sweep's run recording (Decision D2: the
// locked oracle files are never edited).
[Collection(PostgresCollection.Name)]
public sealed class SweepPurgeOracleTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _sweepAt.AddDays(-11);
    private static readonly DateTimeOffset _notDueAnchor = _sweepAt.AddDays(-9);

    // --- Active rows: delivered rule-provider port and value types. ---

    [Fact]
    public async Task Api_Port_Retention_Preview_Preview_Erasure_Async()
    {
        var capture = new StatementLogCapture(fixture);
        var stepCounter = new PreviewStepCounter();

        await using var scenario = await OracleScenario.CreateAsync<PreviewErasureContext>(
            fixture,
            RuleProvider(
                (
                    "preview-erasure",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.SoftDelete,
                        LegalMin: RetentionPeriod.FromYears(2)
                    )
                )
            ),
            options => options.SingleTenant().SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt"),
            seedAsync: async context =>
            {
                context
                    .Set<PreviewErasureEntity>()
                    .AddRange([
                        new PreviewErasureEntity
                        {
                            Id = 1,
                            Anchor = _sweepAt.AddYears(-3),
                            SubjectEmail = "gone@example.com",
                        },
                        new PreviewErasureEntity
                        {
                            Id = 2,
                            Anchor = _sweepAt.AddYears(-3),
                            SubjectEmail = "gone@example.com",
                        },
                        new PreviewErasureEntity
                        {
                            Id = 3,
                            Anchor = _sweepAt.AddYears(-1),
                            SubjectEmail = "gone@example.com",
                        },
                        new PreviewErasureEntity
                        {
                            Id = 4,
                            Anchor = _sweepAt.AddYears(-3),
                            SubjectEmail = "kept@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(stepCounter);
                services.AddRetirementStep<PreviewErasureEntity, PreviewRecordingErasureStep>();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(Guid.Parse("30000000-0000-0000-0000-000000000030"), null, 2),
            "erasure preview hold"
        );
        await scenario
            .Scope.ServiceProvider.GetRequiredService<IRetentionReadiness>()
            .EnsureReadyAsync();

        var statementsBefore = await capture.ReadStatementsAsync();
        var preview = scenario.Scope.ServiceProvider.GetRequiredService<IRetentionPreview>();
        var result = await preview.PreviewErasureAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("preview-email", "gone@example.com"),
                at: _sweepAt
            )
        );
        var statementsAfter = await capture.ReadStatementsAsync();
        var previewStatements = statementsAfter.Skip(statementsBefore.Count).ToList();

        result.EntityFailures.Should().BeEmpty();
        result.Caveats.Should().NotBeEmpty();

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(PreviewErasureEntity))
            .Subject;
        count.Strategy.Should().Be(RetentionStrategy.Purge);
        count.WouldAffect.Should().Be(1);
        count.HeldCount.Should().Be(1);
        count.CurrentlyBlockedCount.Should().Be(0);
        count.SkippedCount.Should().Be(0);
        count.NullAnchorCount.Should().Be(0);
        count.RetainedCount.Should().Be(1);

        stepCounter.Invocations.Should().Be(0, "preview must never invoke retirement steps");
        previewStatements
            .Should()
            .NotContain(sql =>
                sql.Contains("FOR UPDATE", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("DELETE ", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("UPDATE ", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("INSERT ", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("SAVEPOINT", StringComparison.OrdinalIgnoreCase)
            );

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_preview_erasure",
            [
                PresentRow(
                    Row(1),
                    Columns(("SubjectEmail", "gone@example.com"), ("IsDeleted", false))
                ),
                PresentRow(
                    Row(2),
                    Columns(("SubjectEmail", "gone@example.com"), ("IsDeleted", false))
                ),
                PresentRow(
                    Row(3),
                    Columns(("SubjectEmail", "gone@example.com"), ("IsDeleted", false))
                ),
                PresentRow(
                    Row(4),
                    Columns(("SubjectEmail", "kept@example.com"), ("IsDeleted", false))
                ),
            ],
            strictRowCount: true
        );
        (await CountRowsAsync(scenario.Database.AdminConnectionString, "cohort.retention_runs"))
            .Should()
            .Be(0);
        (await CountRowsAsync(scenario.Database.AdminConnectionString, "cohort.retention_run_rows"))
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Api_Port_Retention_Preview_Preview_Sweep_Async()
    {
        var capture = new StatementLogCapture(fixture);
        var stepCounter = new PreviewStepCounter();

        await using var scenario = await OracleScenario.CreateAsync<PreviewSweepContext>(
            fixture,
            RuleProvider(
                (
                    "preview-parent",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "preview-child",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            seedAsync: async context =>
            {
                context
                    .Set<PreviewParentEntity>()
                    .AddRange([
                        new PreviewParentEntity { Id = 1, Anchor = _dueAnchor },
                        new PreviewParentEntity { Id = 2, Anchor = _dueAnchor },
                        new PreviewParentEntity { Id = 3, Anchor = _dueAnchor },
                        new PreviewParentEntity { Id = 4, Anchor = _notDueAnchor },
                        new PreviewParentEntity { Id = 5, Anchor = null },
                    ]);
                context
                    .Set<PreviewChildEntity>()
                    .Add(
                        new PreviewChildEntity
                        {
                            Id = 101,
                            ParentId = 3,
                            Anchor = _notDueAnchor,
                        }
                    );
                await context.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.AddSingleton(stepCounter);
                services.AddRetirementStep<PreviewParentEntity, PreviewRecordingParentStep>();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(Guid.Parse("30000000-0000-0000-0000-000000000028"), null, 2),
            "sweep preview hold"
        );
        await scenario
            .Scope.ServiceProvider.GetRequiredService<IRetentionReadiness>()
            .EnsureReadyAsync();

        var statementsBefore = await capture.ReadStatementsAsync();
        var preview = scenario.Scope.ServiceProvider.GetRequiredService<IRetentionPreview>();
        var result = await preview.PreviewSweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        var statementsAfter = await capture.ReadStatementsAsync();
        var previewStatements = statementsAfter.Skip(statementsBefore.Count).ToList();

        result.EntityFailures.Should().BeEmpty();
        result.Caveats.Should().HaveCountGreaterThanOrEqualTo(2);

        var parentCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(PreviewParentEntity))
            .Subject;
        parentCount.Strategy.Should().Be(RetentionStrategy.Purge);
        parentCount.WouldAffect.Should().Be(1);
        parentCount.HeldCount.Should().Be(1);
        parentCount.CurrentlyBlockedCount.Should().Be(1);
        parentCount.SkippedCount.Should().Be(0);
        parentCount.NullAnchorCount.Should().Be(1);
        parentCount.RetainedCount.Should().Be(1);

        var childCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(PreviewChildEntity))
            .Subject;
        childCount.WouldAffect.Should().Be(0);
        childCount.RetainedCount.Should().Be(1);

        stepCounter.Invocations.Should().Be(0, "preview must never invoke retirement steps");
        previewStatements
            .Should()
            .NotContain(sql =>
                sql.Contains("FOR UPDATE", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("DELETE ", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("UPDATE ", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("INSERT ", StringComparison.OrdinalIgnoreCase)
                || sql.Contains("SAVEPOINT", StringComparison.OrdinalIgnoreCase)
            );

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_preview_parents",
            [
                PresentRow(Row(1)),
                PresentRow(Row(2)),
                PresentRow(Row(3)),
                PresentRow(Row(4)),
                PresentRow(Row(5)),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_preview_children",
            [PresentRow(Row(101))],
            strictRowCount: true
        );
        (await CountRowsAsync(scenario.Database.AdminConnectionString, "cohort.retention_runs"))
            .Should()
            .Be(0);
        (await CountRowsAsync(scenario.Database.AdminConnectionString, "cohort.retention_run_rows"))
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Api_Port_Retention_Rule_Provider_Resolve_Async()
    {
        var resolveMethod = typeof(IRetentionRuleProvider).GetMethod(
            nameof(IRetentionRuleProvider.ResolveAsync)
        );
        resolveMethod.Should().NotBeNull();
        resolveMethod!.ReturnType.Should().Be<Task<RetentionRule?>>();

        var nullabilityContext = new NullabilityInfoContext();
        var returnNullability = nullabilityContext.Create(resolveMethod.ReturnParameter);
        returnNullability.GenericTypeArguments.Should().ContainSingle();
        returnNullability.GenericTypeArguments[0].ReadState.Should().Be(NullabilityState.Nullable);

        var parameters = resolveMethod.GetParameters();
        parameters.Should().HaveCount(2);
        parameters[0].ParameterType.Should().Be<RetentionResolutionContext>();
        parameters[1].ParameterType.Should().Be<CancellationToken>();
        parameters[1].HasDefaultValue.Should().BeTrue();

        var provider = new StaticRuleProvider(
            new Dictionary<string, RetentionRule?>
            {
                ["appointments"] = new(
                    RetentionPeriod.FromMonths(6),
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(90)
                ),
            }
        );
        var tenantId = new Guid("11111111-2222-3333-4444-555555555555");
        var sourceTags = new Dictionary<string, string>
        {
            ["tier"] = "regulated",
            ["region"] = "eu",
        };
        var tenant = new TenantContext(tenantId, "UK", sourceTags);
        var equalTenant = new TenantContext(
            tenantId,
            "UK",
            new Dictionary<string, string> { ["region"] = "eu", ["tier"] = "regulated" }
        );
        var differentTagsTenant = new TenantContext(
            tenantId,
            "UK",
            new Dictionary<string, string> { ["tier"] = "standard", ["region"] = "eu" }
        );
        var caseInsensitiveSameCaseTenant = new TenantContext(
            tenantId,
            "UK",
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["tier"] = "regulated",
                ["region"] = "eu",
            }
        );
        var caseInsensitiveDifferentCaseTenant = new TenantContext(
            tenantId,
            "UK",
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["TIER"] = "regulated",
                ["region"] = "eu",
            }
        );
        tenant.Should().Be(equalTenant);
        tenant.GetHashCode().Should().Be(equalTenant.GetHashCode());
        tenant.Should().NotBe(differentTagsTenant);
        tenant.Equals(caseInsensitiveSameCaseTenant).Should().BeTrue();
        caseInsensitiveSameCaseTenant.Equals(tenant).Should().BeTrue();
        tenant.GetHashCode().Should().Be(caseInsensitiveSameCaseTenant.GetHashCode());
        tenant.Equals(caseInsensitiveDifferentCaseTenant).Should().BeFalse();
        caseInsensitiveDifferentCaseTenant.Equals(tenant).Should().BeFalse();

        // Mutating the caller's source dictionary after construction must not affect Tags or hash.
        var hashBeforeMutation = tenant.GetHashCode();
        sourceTags["tier"] = "mutated";
        sourceTags["added"] = "value";
        tenant.Tags.Should().HaveCount(2);
        tenant.Tags["tier"].Should().Be("regulated");
        tenant.Should().Be(equalTenant);
        tenant.GetHashCode().Should().Be(hashBeforeMutation);

        var now = new DateTimeOffset(2026, 6, 30, 12, 0, 0, TimeSpan.Zero);

        await using var scenario = await CreateScenarioAsync<RuleProviderPortContext>(
            provider,
            o => o.MultiTenant("TenantId"),
            async ctx =>
            {
                ctx.Set<RuleProviderAppointmentEntity>()
                    .AddRange(
                        new RuleProviderAppointmentEntity
                        {
                            Id = 1,
                            TenantId = tenantId,
                            Anchor = now.AddMonths(-7),
                        },
                        new RuleProviderAppointmentEntity
                        {
                            Id = 2,
                            TenantId = tenantId,
                            Anchor = now.AddMonths(-2),
                        }
                    );
                ctx.Set<RuleProviderUnresolvedEntity>()
                    .Add(
                        new RuleProviderUnresolvedEntity
                        {
                            Id = 1,
                            TenantId = tenantId,
                            Anchor = now.AddYears(-5),
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Tenanted(tenant, at: now));

        result
            .EntityFailures.Should()
            .ContainSingle(f => f.Contains("unknown", StringComparison.Ordinal));
        provider.ReceivedContexts.Should().HaveCount(2);
        provider
            .ReceivedContexts.Select(c => c.Category)
            .Should()
            .BeEquivalentTo(["appointments", "unknown"]);
        provider
            .ReceivedContexts.Should()
            .OnlyContain(c => c.Tenant == equalTenant && c.Now == now);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_rule_appointments",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_rule_unresolved",
            [PresentRow(Row(1))],
            strictRowCount: true
        );
    }

    [Fact]
    public void Api_Type_Retention_Period_From_Days()
    {
        var period = RetentionPeriod.FromDays(5);

        period.Years.Should().Be(0);
        period.Months.Should().Be(0);
        period.Days.Should().Be(5);
    }

    [Fact]
    public void Api_Type_Retention_Period_From_Months()
    {
        var period = RetentionPeriod.FromMonths(3);

        period.Years.Should().Be(0);
        period.Months.Should().Be(3);
        period.Days.Should().Be(0);
    }

    [Fact]
    public void Api_Type_Retention_Period_From_Years()
    {
        var period = RetentionPeriod.FromYears(7);

        period.Years.Should().Be(7);
        period.Months.Should().Be(0);
        period.Days.Should().Be(0);
    }

    [Fact]
    public void Api_Type_Retention_Period_Zero()
    {
        var period = RetentionPeriod.Zero;

        period.Should().BeOfType<RetentionPeriod>();
        period.Years.Should().Be(0);
        period.Months.Should().Be(0);
        period.Days.Should().Be(0);
    }

    [Fact]
    public void Api_Type_Retention_Sweep_Request_Tenanted()
    {
        var tenant = new TenantContext(
            Guid.NewGuid(),
            "gb",
            new Dictionary<string, string> { ["region"] = "uk-south" }
        );

        var withAt = RetentionSweepRequest
            .Tenanted(tenant, _sweepAt)
            .Should()
            .BeOfType<RetentionSweepRequest.TenantedRequest>()
            .Subject;
        withAt.Tenant.Should().BeSameAs(tenant);
        withAt.At.Should().Be(_sweepAt);

        var withoutAt = RetentionSweepRequest
            .Tenanted(tenant)
            .Should()
            .BeOfType<RetentionSweepRequest.TenantedRequest>()
            .Subject;
        withoutAt.Tenant.Should().BeSameAs(tenant);
        withoutAt.At.Should().BeNull();
    }

    [Fact]
    public void Api_Type_Retention_Sweep_Request_Tenanted_Request()
    {
        var type = typeof(RetentionSweepRequest.TenantedRequest);
        type.IsNestedPublic.Should().BeTrue();
        type.IsSealed.Should().BeTrue();
        type.BaseType.Should().Be<RetentionSweepRequest>();
        type.GetConstructors(BindingFlags.Public | BindingFlags.Instance).Should().BeEmpty();

        var tenant = new TenantContext(
            Guid.NewGuid(),
            "gb",
            new Dictionary<string, string> { ["region"] = "uk-south" }
        );
        RetentionSweepRequest request = RetentionSweepRequest.Tenanted(tenant, _sweepAt);

        var matched = request switch
        {
            RetentionSweepRequest.TenantedRequest tenanted => tenanted,
            _ => null,
        };
        matched.Should().NotBeNull();
        matched!.Tenant.Should().Be(tenant);
        matched.At.Should().Be(_sweepAt);
    }

    [Fact]
    public void Api_Type_Retention_Sweep_Request_Untenanted()
    {
        var withAt = RetentionSweepRequest
            .Untenanted(_sweepAt)
            .Should()
            .BeOfType<RetentionSweepRequest.UntenantedRequest>()
            .Subject;
        withAt.At.Should().Be(_sweepAt);

        var withoutAt = RetentionSweepRequest
            .Untenanted()
            .Should()
            .BeOfType<RetentionSweepRequest.UntenantedRequest>()
            .Subject;
        withoutAt.At.Should().BeNull();
    }

    [Fact]
    public void Api_Type_Retention_Sweep_Request_Untenanted_Request()
    {
        var type = typeof(RetentionSweepRequest.UntenantedRequest);
        type.IsNestedPublic.Should().BeTrue();
        type.IsSealed.Should().BeTrue();
        type.BaseType.Should().Be<RetentionSweepRequest>();
        type.GetConstructors(BindingFlags.Public | BindingFlags.Instance).Should().BeEmpty();
        type.GetProperty("Tenant").Should().BeNull();

        RetentionSweepRequest request = RetentionSweepRequest.Untenanted(_sweepAt);

        var matched = request switch
        {
            RetentionSweepRequest.UntenantedRequest untenanted => untenanted,
            _ => null,
        };
        matched.Should().NotBeNull();
        matched!.At.Should().Be(_sweepAt);
    }

    // --- Active rows: delivered Purge sweep execution, mapping shapes, and rulings. ---

    [Fact]
    public async Task Api_Port_Retention_Sweep_Execute_Async()
    {
        await using var scenario = await CreateScenarioAsync<SweepPortContext>(
            RuleProvider(
                (
                    "sweep-port",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<SweepPortEntity>()
                    .Add(new SweepPortEntity { Id = 1, Anchor = DateTimeOffset.UtcNow.AddDays(1) });
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted());

        result.SweepId.Should().NotBe(Guid.Empty);
        result.StartedAt.Should().NotBe(default(DateTimeOffset));
        result.CompletedAt.Should().BeOnOrAfter(result.StartedAt);
        result.EntityFailures.Should().BeEmpty();
    }

    [Fact]
    public async Task Cap_Ef_Plain()
    {
        await using var scenario = await CreateScenarioAsync<PlainContext>(
            RuleProvider(
                (
                    "sweep-plain",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<PlainEntity>()
                    .AddRange([
                        new PlainEntity { Id = 1, Anchor = _dueAnchor },
                        new PlainEntity { Id = 2, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(PlainEntity) && count.Affected == 1);
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_plain",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Composite_Pk()
    {
        // The two due/kept pairs below collide under any naive joined key text
        // ("a|b" + "2" and "a" + "b|2" both flatten to "a|b|2"), so exact row matching can only
        // work when composite keys are encoded as a structured whole (cohort_key_text).
        await using var scenario = await CreateScenarioAsync<CompositePkContext>(
            RuleProvider(
                (
                    "sweep-composite",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<CompositePkEntity>()
                    .AddRange([
                        new CompositePkEntity
                        {
                            PartCode = "a|b",
                            BatchCode = "2",
                            Anchor = _dueAnchor,
                        },
                        new CompositePkEntity
                        {
                            PartCode = "a",
                            BatchCode = "b|2",
                            Anchor = _notDueAnchor,
                        },
                        new CompositePkEntity
                        {
                            PartCode = "z",
                            BatchCode = "9",
                            Anchor = _notDueAnchor,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_composite_pk",
            [
                RowExpectation.Purged(Columns(("PartCode", "a|b"), ("BatchCode", "2"))),
                PresentRow(Columns(("PartCode", "a"), ("BatchCode", "b|2"))),
                PresentRow(Columns(("PartCode", "z"), ("BatchCode", "9"))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Global_Query_Filter()
    {
        await using var scenario = await CreateScenarioAsync<FilteredContext>(
            RuleProvider(
                (
                    "sweep-filtered",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FilteredEntity>()
                    .AddRange([
                        new FilteredEntity
                        {
                            Id = 1,
                            IsHidden = true,
                            Anchor = _dueAnchor,
                        },
                        new FilteredEntity
                        {
                            Id = 2,
                            IsHidden = false,
                            Anchor = _dueAnchor,
                        },
                        new FilteredEntity
                        {
                            Id = 3,
                            IsHidden = true,
                            Anchor = _notDueAnchor,
                        },
                        new FilteredEntity
                        {
                            Id = 4,
                            IsHidden = false,
                            Anchor = _notDueAnchor,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // Both due rows purge even though row 1 is hidden by the host's query filter.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_filtered",
            [
                RowExpectation.Purged(Row(1)),
                RowExpectation.Purged(Row(2)),
                PresentRow(Row(3)),
                PresentRow(Row(4)),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Non_Public_Schema()
    {
        await using var scenario = await CreateScenarioAsync<ArchivedContext>(
            RuleProvider(
                (
                    "sweep-archived",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<ArchivedItemEntity>()
                    .AddRange([
                        new ArchivedItemEntity { Id = 1, Anchor = _dueAnchor },
                        new ArchivedItemEntity { Id = 2, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();

                // A same-named table in the public schema must not be touched by the sweep.
                await ExecuteSqlAsync(
                    context,
                    """
                    CREATE TABLE public.oracle_sweep_archived_items (
                        "Id" integer PRIMARY KEY,
                        "Anchor" timestamptz NOT NULL
                    );
                    INSERT INTO public.oracle_sweep_archived_items ("Id", "Anchor")
                    VALUES (1, '2026-06-19T00:00:00+00:00');
                    """
                );
            },
            prepareDatabaseAsync: async database =>
            {
                await ExecuteSqlAsync(
                    database.MigratorConnectionString,
                    "CREATE SCHEMA IF NOT EXISTS archive;"
                );
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "archive.oracle_sweep_archived_items",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_archived_items",
            [PresentRow(Row(1))]
        );
    }

    [Fact]
    public async Task Cap_Ef_Owned_Inline()
    {
        await using var scenario = await CreateScenarioAsync<InlineOwnedContext>(
            RuleProvider(
                (
                    "sweep-owned-inline",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<InlineOwnerEntity>()
                    .AddRange([
                        new InlineOwnerEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Details = new InlineDetails { City = "Leeds", Postcode = "LS1" },
                        },
                        new InlineOwnerEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Details = new InlineDetails { City = "York", Postcode = "YO1" },
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_owned_inline",
            [
                RowExpectation.Purged(Row(1)),
                PresentRow(Row(2), Columns(("Details_City", "York"), ("Details_Postcode", "YO1"))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Owned_Json()
    {
        await using var scenario = await CreateScenarioAsync<JsonOwnedContext>(
            RuleProvider(
                (
                    "sweep-owned-json",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<JsonOwnerEntity>()
                    .AddRange([
                        new JsonOwnerEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Payload = new JsonPayload { Kind = "due", Rank = 1 },
                        },
                        new JsonOwnerEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Payload = new JsonPayload { Kind = "kept", Rank = 2 },
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_owned_json",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2), Columns())],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Partitioned_Table()
    {
        await using var scenario = await CreateScenarioAsync<PartitionedContext>(
            RuleProvider(
                (
                    "sweep-partitioned",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                // Replace EnsureCreated's plain table with a declaratively partitioned one that
                // has due rows in more than one partition. The not-due row anchors after the
                // 10-day cutoff (asOf 2026-06-30 minus 10 days is 2026-06-20, inclusive).
                await ExecuteSqlAsync(
                    context,
                    """
                    DROP TABLE public.oracle_sweep_partitioned;
                    CREATE TABLE public.oracle_sweep_partitioned (
                        "Id" integer NOT NULL,
                        "Anchor" timestamptz NOT NULL,
                        "Payload" text NOT NULL,
                        PRIMARY KEY ("Id", "Anchor")
                    ) PARTITION BY RANGE ("Anchor");
                    CREATE TABLE public.oracle_sweep_partitioned_2025
                        PARTITION OF public.oracle_sweep_partitioned
                        FOR VALUES FROM ('2025-01-01T00:00:00+00:00')
                            TO ('2026-01-01T00:00:00+00:00');
                    CREATE TABLE public.oracle_sweep_partitioned_2026
                        PARTITION OF public.oracle_sweep_partitioned
                        FOR VALUES FROM ('2026-01-01T00:00:00+00:00')
                            TO ('2027-01-01T00:00:00+00:00');

                    INSERT INTO public.oracle_sweep_partitioned ("Id", "Anchor", "Payload")
                    VALUES
                        (1, '2025-06-01T00:00:00+00:00', 'due-in-2025-partition'),
                        (2, '2026-01-05T00:00:00+00:00', 'due-in-2026-partition'),
                        (3, '2026-06-21T00:00:00+00:00', 'not-due');
                    """
                );
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_partitioned",
            [RowExpectation.Purged(Row(1)), RowExpectation.Purged(Row(2)), PresentRow(Row(3))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Table_Splitting()
    {
        await using var scenario = await CreateScenarioAsync<TableSplitContext>(
            RuleProvider(
                (
                    "sweep-split",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<SplitOrderEntity>()
                    .AddRange([
                        new SplitOrderEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            TotalCents = 1000,
                            Extension = new SplitOrderExtensionEntity
                            {
                                Id = 1,
                                Notes = "due-order-notes",
                            },
                        },
                        new SplitOrderEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            TotalCents = 2000,
                            Extension = new SplitOrderExtensionEntity
                            {
                                Id = 2,
                                Notes = "kept-order-notes",
                            },
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // One physical row delete per purged order: the kept order's split-table columns survive.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_split_orders",
            [
                RowExpectation.Purged(Row(1)),
                PresentRow(Row(2), Columns(("TotalCents", 2000), ("Notes", "kept-order-notes"))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Tpc_Abstract_Base()
    {
        await using var scenario = await CreateScenarioAsync<TpcBaseContext>(
            RuleProvider(
                (
                    "sweep-tpc-base",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TpcAlphaEntity>()
                    .AddRange([
                        new TpcAlphaEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            AlphaTag = "due-a",
                        },
                        new TpcAlphaEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            AlphaTag = "kept-a",
                        },
                    ]);
                context
                    .Set<TpcBetaEntity>()
                    .AddRange([
                        new TpcBetaEntity
                        {
                            Id = 11,
                            Anchor = _dueAnchor,
                            BetaTag = "due-b",
                        },
                        new TpcBetaEntity
                        {
                            Id = 12,
                            Anchor = _notDueAnchor,
                            BetaTag = "kept-b",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpc_alpha",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpc_beta",
            [RowExpectation.Purged(Row(11)), PresentRow(Row(12))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Tpc_Concrete()
    {
        await using var scenario = await CreateScenarioAsync<TpcConcreteContext>(
            RuleProvider(
                (
                    "sweep-tpc-x",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TpcXEntity>()
                    .AddRange([
                        new TpcXEntity { Id = 1, Anchor = _dueAnchor },
                        new TpcXEntity { Id = 2, Anchor = _notDueAnchor },
                    ]);
                context
                    .Set<TpcYEntity>()
                    .AddRange([
                        new TpcYEntity { Id = 11, Anchor = _dueAnchor },
                        new TpcYEntity { Id = 12, Anchor = _notDueAnchor },
                    ]);
                context
                    .Set<TpcZEntity>()
                    .AddRange([
                        new TpcZEntity { Id = 21, Anchor = _dueAnchor },
                        new TpcZEntity { Id = 22, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpc_x",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpc_y",
            [PresentRow(Row(11)), PresentRow(Row(12))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpc_z",
            [PresentRow(Row(21)), PresentRow(Row(22))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Tph_Base()
    {
        await using var scenario = await CreateScenarioAsync<TphBaseContext>(
            RuleProvider(
                (
                    "sweep-tph-base",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TphAnimalEntity>()
                    .AddRange([
                        new TphCatEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            WhiskerColour = "grey",
                        },
                        new TphCatEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            WhiskerColour = "white",
                        },
                        new TphDogEntity
                        {
                            Id = 11,
                            Anchor = _dueAnchor,
                            Breed = "poodle",
                        },
                        new TphDogEntity
                        {
                            Id = 12,
                            Anchor = _notDueAnchor,
                            Breed = "beagle",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tph_animals",
            [
                RowExpectation.Purged(Row(1)),
                PresentRow(Row(2), Columns(("Kind", "cat"), ("WhiskerColour", "white"))),
                RowExpectation.Purged(Row(11)),
                PresentRow(Row(12), Columns(("Kind", "dog"), ("Breed", "beagle"))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Tph_Subtype()
    {
        await using var scenario = await CreateScenarioAsync<TphSubtypeContext>(
            RuleProvider(
                (
                    "sweep-tph-sparrow",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TphBirdEntity>()
                    .AddRange([
                        new TphSparrowEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Song = "due-song",
                        },
                        new TphSparrowEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Song = "kept-song",
                        },
                        new TphOwlEntity
                        {
                            Id = 11,
                            Anchor = _dueAnchor,
                            WingSpan = 90,
                        },
                        new TphOwlEntity
                        {
                            Id = 12,
                            Anchor = _notDueAnchor,
                            WingSpan = 110,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tph_birds",
            [
                RowExpectation.Purged(Row(1)),
                PresentRow(Row(2), Columns(("Kind", "sparrow"), ("Song", "kept-song"))),
                PresentRow(Row(11), Columns(("Kind", "owl"), ("WingSpan", 90))),
                PresentRow(Row(12), Columns(("Kind", "owl"), ("WingSpan", 110))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Tph_Both()
    {
        const string vehicleEntityId = "30000000-0000-0000-0000-000000000014";
        const string truckEntityId = "30000000-0000-0000-0000-000000000015";
        var pastBoth = _sweepAt.AddDays(-40);
        var between = _sweepAt.AddDays(-20);

        await using var scenario = await CreateScenarioAsync<TphBothContext>(
            RuleProvider(
                (
                    "sweep-tph-vehicle",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "sweep-tph-truck",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TphVehicleEntity>()
                    .AddRange([
                        new TphCarEntity
                        {
                            Id = 1,
                            Anchor = pastBoth,
                            Plate = "car-past-both",
                        },
                        new TphCarEntity
                        {
                            Id = 2,
                            Anchor = between,
                            Plate = "car-between",
                        },
                        new TphCarEntity
                        {
                            Id = 3,
                            Anchor = _notDueAnchor,
                            Plate = "car-not-due",
                        },
                        new TphTruckEntity
                        {
                            Id = 4,
                            Anchor = pastBoth,
                            Tonnage = 12,
                        },
                        new TphTruckEntity
                        {
                            Id = 5,
                            Anchor = between,
                            Tonnage = 7,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // Base-only rows follow the base's period; subtype rows follow the subtype's period
        // (row 5 sits past the base cutoff but inside the subtype's, and must survive), and no
        // row is processed twice.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tph_vehicles",
            [
                RowExpectation.Purged(Row(1)),
                RowExpectation.Purged(Row(2)),
                PresentRow(Row(3)),
                RowExpectation.Purged(Row(4)),
                PresentRow(Row(5)),
            ],
            strictRowCount: true
        );

        var judgement = await scenario.LedgerJudge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(
                result.SweepId,
                TenantId: null,
                "sweep",
                "completed",
                [
                    new ExpectedEntitySummary(
                        vehicleEntityId,
                        "sweep-tph-vehicle",
                        "purge",
                        Affected: 2,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["1", "2"]
                    ),
                    new ExpectedEntitySummary(
                        truckEntityId,
                        "sweep-tph-truck",
                        "purge",
                        Affected: 1,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["4"]
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    [Fact]
    public async Task Cap_Ef_Tpt_Base()
    {
        await using var scenario = await CreateScenarioAsync<TptBaseContext>(
            RuleProvider(
                (
                    "sweep-tpt-document",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TptInvoiceEntity>()
                    .AddRange([
                        new TptInvoiceEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Reference = "INV-001",
                        },
                        new TptInvoiceEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Reference = "INV-002",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // A due TPT row disappears from both the base table and its joined table.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpt_documents",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpt_invoices",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Tpt_Both()
    {
        const string personEntityId = "30000000-0000-0000-0000-000000000017";
        const string employeeEntityId = "30000000-0000-0000-0000-000000000018";
        var pastBoth = _sweepAt.AddDays(-40);
        var between = _sweepAt.AddDays(-20);

        await using var scenario = await CreateScenarioAsync<TptBothContext>(
            RuleProvider(
                (
                    "sweep-tpt-person",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "sweep-tpt-employee",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TptPersonEntity>()
                    .AddRange([
                        new TptCustomerEntity
                        {
                            Id = 1,
                            Anchor = pastBoth,
                            Account = "customer-past-both",
                        },
                        new TptCustomerEntity
                        {
                            Id = 2,
                            Anchor = between,
                            Account = "customer-between",
                        },
                        new TptEmployeeEntity
                        {
                            Id = 3,
                            Anchor = pastBoth,
                            Badge = "emp-past-both",
                        },
                        new TptEmployeeEntity
                        {
                            Id = 4,
                            Anchor = between,
                            Badge = "emp-between",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        // Base-only rows (customers) follow the base's period; employee rows follow the
        // subtype's period and disappear from both tables when due, with row 4 surviving past
        // the base cutoff but inside the subtype's; no row is processed twice.
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpt_people",
            [
                RowExpectation.Purged(Row(1)),
                RowExpectation.Purged(Row(2)),
                RowExpectation.Purged(Row(3)),
                PresentRow(Row(4)),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpt_employees",
            [RowExpectation.Purged(Row(3)), PresentRow(Row(4))],
            strictRowCount: true
        );

        var judgement = await scenario.LedgerJudge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(
                result.SweepId,
                TenantId: null,
                "sweep",
                "completed",
                [
                    new ExpectedEntitySummary(
                        personEntityId,
                        "sweep-tpt-person",
                        "purge",
                        Affected: 2,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["1", "2"]
                    ),
                    new ExpectedEntitySummary(
                        employeeEntityId,
                        "sweep-tpt-employee",
                        "purge",
                        Affected: 1,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["3"]
                    ),
                ]
            )
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    [Fact]
    public async Task Cap_Ef_Tpt_Subtype()
    {
        await using var scenario = await CreateScenarioAsync<TptSubtypeContext>(
            RuleProvider(
                (
                    "sweep-tpt-tree",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<TptPlantEntity>()
                    .AddRange([
                        new TptTreeEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Species = "oak",
                        },
                        new TptTreeEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Species = "ash",
                        },
                        new TptMossEntity
                        {
                            Id = 11,
                            Anchor = _dueAnchor,
                            Cushion = "due-moss",
                        },
                        new TptMossEntity
                        {
                            Id = 12,
                            Anchor = _notDueAnchor,
                            Cushion = "kept-moss",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpt_plants",
            [
                RowExpectation.Purged(Row(1)),
                PresentRow(Row(2)),
                PresentRow(Row(11)),
                PresentRow(Row(12)),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_tpt_trees",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Ef_Value_Converter()
    {
        await using var scenario = await CreateScenarioAsync<ConvertedContext>(
            RuleProvider(
                (
                    "sweep-converted",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<ConvertedEntity>()
                    .AddRange([
                        new ConvertedEntity { Sku = new SkuCode("SKU-DUE"), Anchor = _dueAnchor },
                        new ConvertedEntity
                        {
                            Sku = new SkuCode("SKU-KEPT"),
                            Anchor = _notDueAnchor,
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_converted",
            [
                RowExpectation.Purged(Columns(("Sku", "SKU-DUE"))),
                PresentRow(Columns(("Sku", "SKU-KEPT"))),
            ],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Strategy_No_Rule()
    {
        await using var scenario = await CreateScenarioAsync<NoRuleContext>(
            RuleProvider(
                (
                    "sweep-ruled",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                ("sweep-unruled", null)
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context.Set<UnruledEntity>().Add(new UnruledEntity { Id = 1, Anchor = _dueAnchor });
                context
                    .Set<RuledEntity>()
                    .AddRange([
                        new RuledEntity { Id = 11, Anchor = _dueAnchor },
                        new RuledEntity { Id = 12, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result.EntityFailures.Should().HaveCount(1);
        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(RuledEntity) && count.Affected == 1);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_unruled",
            [PresentRow(Row(1))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_ruled",
            [RowExpectation.Purged(Row(11)), PresentRow(Row(12))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Cap_Strategy_Purge()
    {
        await using var scenario = await CreateScenarioAsync<StrategyPurgeContext>(
            RuleProvider(
                (
                    "sweep-purge-strategy",
                    new RetentionRule(
                        RetentionPeriod.FromDays(10),
                        RetentionStrategy.Purge,
                        RetentionPeriod.FromDays(30)
                    )
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<StrategyPurgeEntity>()
                    .AddRange([
                        new StrategyPurgeEntity { Id = 1, Anchor = _sweepAt.AddDays(-40) },
                        new StrategyPurgeEntity { Id = 2, Anchor = _sweepAt.AddDays(-20) },
                        new StrategyPurgeEntity { Id = 3, Anchor = _sweepAt.AddDays(-5) },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result
            .Counts.Should()
            .Contain(count =>
                count.EntityType == typeof(StrategyPurgeEntity) && count.Affected == 1
            );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_strategy_purge",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2)), PresentRow(Row(3))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Ruling_Calendar_Boundary()
    {
        var boundary = new DateTimeOffset(2025, 2, 28, 0, 0, 0, TimeSpan.Zero);
        var afterBoundary = new DateTimeOffset(2025, 3, 1, 0, 0, 0, TimeSpan.Zero);
        var leapBoundary = new DateTimeOffset(2024, 2, 29, 0, 0, 0, TimeSpan.Zero);
        var leapAfter = new DateTimeOffset(2024, 3, 1, 0, 0, 0, TimeSpan.Zero);
        var tenDayBoundary = new DateTimeOffset(2025, 12, 31, 0, 0, 0, TimeSpan.Zero);
        var tenDayAfter = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var zeroAsOf = new DateTimeOffset(2026, 1, 10, 0, 0, 0, TimeSpan.Zero);
        var monthAsOf = new DateTimeOffset(2025, 3, 31, 0, 0, 0, TimeSpan.Zero);
        var leapAsOf = new DateTimeOffset(2024, 3, 31, 0, 0, 0, TimeSpan.Zero);
        var tenDayAsOf = new DateTimeOffset(2026, 1, 10, 0, 0, 0, TimeSpan.Zero);
        var legalMinAsOf = new DateTimeOffset(2026, 1, 20, 0, 0, 0, TimeSpan.Zero);
        // 2025-03-31T23:30:00Z is 2025-04-01T00:30:00+01:00 (BST) in Europe/London — one calendar
        // day ahead of UTC. Subtracting 1 month in Europe/London lands on 2025-03-01T00:30:00Z
        // (GMT, crossing the March 30 BST transition), whereas UTC clamps to 2025-02-28T23:30:00Z.
        var londonBstAsOf = new DateTimeOffset(2025, 3, 31, 23, 30, 0, TimeSpan.Zero);
        var londonDueAnchor = new DateTimeOffset(2025, 3, 1, 0, 0, 0, TimeSpan.Zero);
        var londonNotDueAnchor = new DateTimeOffset(2025, 3, 1, 1, 0, 0, TimeSpan.Zero);

        var scenarios = new (
            string Name,
            string TimeZone,
            RetentionRule Rule,
            DateTimeOffset AsOf,
            (int Id, DateTimeOffset Anchor, bool ExpectPurged)[] Rows
        )[]
        {
            (
                "month-end-clamp",
                "UTC",
                new RetentionRule(RetentionPeriod.FromMonths(1), RetentionStrategy.Purge),
                monthAsOf,
                [(1, boundary, true), (2, afterBoundary, false)]
            ),
            (
                "month-leap-clamp",
                "UTC",
                new RetentionRule(RetentionPeriod.FromMonths(1), RetentionStrategy.Purge),
                leapAsOf,
                [(1, leapBoundary, true), (2, leapAfter, false)]
            ),
            (
                "ten-day",
                "UTC",
                new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge),
                tenDayAsOf,
                [(1, tenDayBoundary, true), (2, tenDayAfter, false)]
            ),
            (
                "zero-period",
                "UTC",
                new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
                zeroAsOf,
                [(1, zeroAsOf, true), (2, zeroAsOf.AddDays(1), false)]
            ),
            (
                "legal-min",
                "UTC",
                new RetentionRule(
                    RetentionPeriod.FromDays(10),
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                ),
                legalMinAsOf,
                // Row 1 is past the period cutoff but inside the legal-minimum cutoff: kept.
                // Row 2 is past both cutoffs: purged.
                [(1, legalMinAsOf.AddDays(-15), false), (2, legalMinAsOf.AddDays(-50), true)]
            ),
            (
                "london-bst-dst-boundary",
                "Europe/London",
                new RetentionRule(RetentionPeriod.FromMonths(1), RetentionStrategy.Purge),
                londonBstAsOf,
                [(1, londonDueAnchor, true), (2, londonNotDueAnchor, false)]
            ),
        };

        foreach (var (_, timeZone, rule, asOf, rows) in scenarios)
        {
            await using var scenario = await CreateScenarioAsync<CalendarBoundaryContext>(
                new StaticRuleProvider(("sweep-cal-boundary", rule)),
                options => options.SingleTenant().TimeZone(timeZone),
                async context =>
                {
                    context
                        .Set<CalendarBoundaryEntity>()
                        .AddRange(
                            rows.Select(row => new CalendarBoundaryEntity
                            {
                                Id = row.Id,
                                Anchor = row.Anchor,
                            })
                        );
                    await context.SaveChangesAsync();
                }
            );

            await scenario.SweepAsync(RetentionSweepRequest.Untenanted(asOf));

            await AssertTableStateAsync(
                scenario.Judge,
                "oracle_sweep_cal_boundary",
                [
                    .. rows.Select(row =>
                        row.ExpectPurged
                            ? RowExpectation.Purged(Row(row.Id))
                            : PresentRow(Row(row.Id))
                    ),
                ],
                strictRowCount: true
            );
        }
    }

    [Fact]
    public async Task Ruling_Missing_Rule_And_Anchor()
    {
        await using var scenario = await CreateScenarioAsync<MissingRuleContext>(
            RuleProvider(
                (
                    "sweep-anchored",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                ("sweep-unruled", null)
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context.Set<UnruledEntity>().Add(new UnruledEntity { Id = 1, Anchor = _dueAnchor });
                context
                    .Set<AnchorRuleEntity>()
                    .AddRange([
                        new AnchorRuleEntity { Id = 10, Anchor = null },
                        new AnchorRuleEntity { Id = 11, Anchor = _dueAnchor },
                        new AnchorRuleEntity { Id = 12, Anchor = _notDueAnchor },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result.EntityFailures.Should().HaveCount(1);
        var anchoredCount = result
            .Counts.Should()
            .ContainSingle(count => count.EntityType == typeof(AnchorRuleEntity))
            .Subject;
        anchoredCount.Affected.Should().Be(1);
        anchoredCount.NullAnchorCount.Should().Be(1);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_unruled",
            [PresentRow(Row(1))],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_anchored",
            [PresentRow(Row(10)), RowExpectation.Purged(Row(11)), PresentRow(Row(12))],
            strictRowCount: true
        );
    }

    [Fact]
    public async Task Ruling_Owned_Entity_Types()
    {
        await using var scenario = await CreateScenarioAsync<OwnedTypesContext>(
            RuleProvider(
                (
                    "sweep-owned-inline",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                ),
                (
                    "sweep-owned-json",
                    new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<InlineOwnerEntity>()
                    .AddRange([
                        new InlineOwnerEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Details = new InlineDetails { City = "Leeds", Postcode = "LS1" },
                        },
                        new InlineOwnerEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Details = new InlineDetails { City = "York", Postcode = "YO1" },
                        },
                    ]);
                context
                    .Set<JsonOwnerEntity>()
                    .AddRange([
                        new JsonOwnerEntity
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Payload = new JsonPayload { Kind = "due", Rank = 1 },
                        },
                        new JsonOwnerEntity
                        {
                            Id = 2,
                            Anchor = _notDueAnchor,
                            Payload = new JsonPayload { Kind = "kept", Rank = 2 },
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.SweepAsync(RetentionSweepRequest.Untenanted(_sweepAt));

        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(InlineOwnerEntity) && count.Affected == 1);
        result
            .Counts.Should()
            .Contain(count => count.EntityType == typeof(JsonOwnerEntity) && count.Affected == 1);

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_ruling_owned_inline",
            [
                RowExpectation.Purged(Row(1)),
                PresentRow(Row(2), Columns(("Details_City", "York"), ("Details_Postcode", "YO1"))),
            ],
            strictRowCount: true
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_sweep_ruling_owned_json",
            [RowExpectation.Purged(Row(1)), PresentRow(Row(2), Columns())],
            strictRowCount: true
        );
    }

    // --- Helpers. ---

    private Task<OracleScenario<TContext>> CreateScenarioAsync<TContext>(
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Func<TContext, Task> seedAsync,
        Func<TestPostgresDatabase, Task>? prepareDatabaseAsync = null
    )
        where TContext : DbContext =>
        OracleScenario.CreateAsync(
            fixture,
            ruleProvider,
            configureOptions,
            seedAsync: seedAsync,
            prepareDatabaseAsync: prepareDatabaseAsync
        );

    private static StaticRuleProvider RuleProvider(
        params (string Category, RetentionRule? Rule)[] rules
    ) => new(rules);

    private static RowExpectation PresentRow(
        Dictionary<string, object?> keyValues,
        Dictionary<string, object?>? expectedColumns = null
    ) => RowExpectation.Present(keyValues, expectedColumns ?? Columns());

    // --- Scenario entities and contexts. ---

    [RetentionEntityId("30000000-0000-0000-0000-000000000001")]
    [Retain("sweep-port", "Anchor")]
    private sealed class SweepPortEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class SweepPortContext(DbContextOptions<SweepPortContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SweepPortEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_port_rows");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000002")]
    [Retain("sweep-plain", "Anchor")]
    private sealed class PlainEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class PlainContext(DbContextOptions<PlainContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PlainEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_plain");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000003")]
    [Retain("sweep-composite", "Anchor")]
    private sealed class CompositePkEntity
    {
        public string PartCode { get; set; } = string.Empty;

        public string BatchCode { get; set; } = string.Empty;

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class CompositePkContext(DbContextOptions<CompositePkContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<CompositePkEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_composite_pk");
                entity.HasKey(e => new { e.PartCode, e.BatchCode });
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000004")]
    [Retain("sweep-filtered", "Anchor")]
    private sealed class FilteredEntity
    {
        public int Id { get; set; }

        public bool IsHidden { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FilteredContext(DbContextOptions<FilteredContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FilteredEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_filtered");
                entity.HasKey(e => e.Id);
                entity.HasQueryFilter(e => !e.IsHidden);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000005")]
    [Retain("sweep-archived", "Anchor")]
    private sealed class ArchivedItemEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class ArchivedContext(DbContextOptions<ArchivedContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ArchivedItemEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_archived_items", "archive");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000006")]
    [Retain("sweep-owned-inline", "Anchor")]
    private sealed class InlineOwnerEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public InlineDetails Details { get; set; } = new();
    }

    private sealed class InlineDetails
    {
        public string City { get; set; } = string.Empty;

        public string Postcode { get; set; } = string.Empty;
    }

    private sealed class InlineOwnedContext(DbContextOptions<InlineOwnedContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<InlineOwnerEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_owned_inline");
                entity.HasKey(e => e.Id);
                entity.OwnsOne(e => e.Details);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000007")]
    [Retain("sweep-owned-json", "Anchor")]
    private sealed class JsonOwnerEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public JsonPayload Payload { get; set; } = new();
    }

    private sealed class JsonPayload
    {
        public string Kind { get; set; } = string.Empty;

        public int Rank { get; set; }
    }

    private sealed class JsonOwnedContext(DbContextOptions<JsonOwnedContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<JsonOwnerEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_owned_json");
                entity.HasKey(e => e.Id);
                entity.OwnsOne(e => e.Payload, owned => owned.ToJson());
            });
        }
    }

    // Both owned shapes in one host model for ruling-owned-entity-types.
    private sealed class OwnedTypesContext(DbContextOptions<OwnedTypesContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<InlineOwnerEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_ruling_owned_inline");
                entity.HasKey(e => e.Id);
                entity.OwnsOne(e => e.Details);
            });
            modelBuilder.Entity<JsonOwnerEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_ruling_owned_json");
                entity.HasKey(e => e.Id);
                entity.OwnsOne(e => e.Payload, owned => owned.ToJson());
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000008")]
    [Retain("sweep-partitioned", "Anchor")]
    private sealed class PartitionedEventEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public string Payload { get; set; } = string.Empty;
    }

    private sealed class PartitionedContext(DbContextOptions<PartitionedContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PartitionedEventEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_partitioned");
                entity.HasKey(e => new { e.Id, e.Anchor });
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000009")]
    [Retain("sweep-split", "Anchor")]
    private sealed class SplitOrderEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        public int TotalCents { get; set; }

        public SplitOrderExtensionEntity Extension { get; set; } = null!;
    }

    private sealed class SplitOrderExtensionEntity
    {
        public int Id { get; set; }

        public string Notes { get; set; } = string.Empty;
    }

    private sealed class TableSplitContext(DbContextOptions<TableSplitContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SplitOrderEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_split_orders");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.TotalCents).HasColumnName("TotalCents");
                entity
                    .HasOne(e => e.Extension)
                    .WithOne()
                    .HasForeignKey<SplitOrderExtensionEntity>(e => e.Id);
            });
            modelBuilder.Entity<SplitOrderExtensionEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_split_orders");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Notes).HasColumnName("Notes");
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000010")]
    [Retain("sweep-tpc-base", "Anchor")]
    private abstract class TpcBaseEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TpcAlphaEntity : TpcBaseEntity
    {
        public string AlphaTag { get; set; } = string.Empty;
    }

    private sealed class TpcBetaEntity : TpcBaseEntity
    {
        public string BetaTag { get; set; } = string.Empty;
    }

    private sealed class TpcBaseContext(DbContextOptions<TpcBaseContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TpcBaseEntity>(entity =>
            {
                entity.UseTpcMappingStrategy();
            });
            modelBuilder.Entity<TpcAlphaEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpc_alpha");
                entity.Property(e => e.AlphaTag);
            });
            modelBuilder.Entity<TpcBetaEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpc_beta");
                entity.Property(e => e.BetaTag);
            });
        }
    }

    private abstract class TpcRootEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000011")]
    [Retain("sweep-tpc-x", "Anchor")]
    private sealed class TpcXEntity : TpcRootEntity { }

    private sealed class TpcYEntity : TpcRootEntity
    {
        public string YTag { get; set; } = string.Empty;
    }

    private sealed class TpcZEntity : TpcRootEntity
    {
        public string ZTag { get; set; } = string.Empty;
    }

    private sealed class TpcConcreteContext(DbContextOptions<TpcConcreteContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TpcRootEntity>(entity =>
            {
                entity.UseTpcMappingStrategy();
            });
            modelBuilder.Entity<TpcXEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpc_x");
            });
            modelBuilder.Entity<TpcYEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpc_y");
                entity.Property(e => e.YTag);
            });
            modelBuilder.Entity<TpcZEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpc_z");
                entity.Property(e => e.ZTag);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000012")]
    [Retain("sweep-tph-base", "Anchor")]
    private abstract class TphAnimalEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TphCatEntity : TphAnimalEntity
    {
        public string WhiskerColour { get; set; } = string.Empty;
    }

    private sealed class TphDogEntity : TphAnimalEntity
    {
        public string Breed { get; set; } = string.Empty;
    }

    private sealed class TphBaseContext(DbContextOptions<TphBaseContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphAnimalEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tph_animals");
                entity
                    .HasDiscriminator<string>("Kind")
                    .HasValue<TphCatEntity>("cat")
                    .HasValue<TphDogEntity>("dog");
            });
        }
    }

    private abstract class TphBirdEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000013")]
    [Retain("sweep-tph-sparrow", "Anchor")]
    private sealed class TphSparrowEntity : TphBirdEntity
    {
        public string Song { get; set; } = string.Empty;
    }

    private sealed class TphOwlEntity : TphBirdEntity
    {
        public int WingSpan { get; set; }
    }

    private sealed class TphSubtypeContext(DbContextOptions<TphSubtypeContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphBirdEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tph_birds");
                entity
                    .HasDiscriminator<string>("Kind")
                    .HasValue<TphSparrowEntity>("sparrow")
                    .HasValue<TphOwlEntity>("owl");
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000014")]
    [Retain("sweep-tph-vehicle", "Anchor")]
    private abstract class TphVehicleEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TphCarEntity : TphVehicleEntity
    {
        public string Plate { get; set; } = string.Empty;
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000015")]
    [Retain("sweep-tph-truck", "Anchor")]
    private sealed class TphTruckEntity : TphVehicleEntity
    {
        public int Tonnage { get; set; }
    }

    private sealed class TphBothContext(DbContextOptions<TphBothContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphVehicleEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tph_vehicles");
                entity
                    .HasDiscriminator<string>("Kind")
                    .HasValue<TphCarEntity>("car")
                    .HasValue<TphTruckEntity>("truck");
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000016")]
    [Retain("sweep-tpt-document", "Anchor")]
    private abstract class TptDocumentEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TptInvoiceEntity : TptDocumentEntity
    {
        public string Reference { get; set; } = string.Empty;
    }

    private sealed class TptBaseContext(DbContextOptions<TptBaseContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptDocumentEntity>(entity =>
            {
                entity.UseTptMappingStrategy();
                entity.ToTable("oracle_sweep_tpt_documents");
            });
            modelBuilder.Entity<TptInvoiceEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpt_invoices");
                entity.Property(e => e.Reference);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000017")]
    [Retain("sweep-tpt-person", "Anchor")]
    private abstract class TptPersonEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TptCustomerEntity : TptPersonEntity
    {
        public string Account { get; set; } = string.Empty;
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000018")]
    [Retain("sweep-tpt-employee", "Anchor")]
    private sealed class TptEmployeeEntity : TptPersonEntity
    {
        public string Badge { get; set; } = string.Empty;
    }

    private sealed class TptBothContext(DbContextOptions<TptBothContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptPersonEntity>(entity =>
            {
                entity.UseTptMappingStrategy();
                entity.ToTable("oracle_sweep_tpt_people");
            });
            modelBuilder.Entity<TptEmployeeEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpt_employees");
                entity.Property(e => e.Badge);
            });
            modelBuilder.Entity<TptCustomerEntity>(entity =>
            {
                entity.Property(e => e.Account);
            });
        }
    }

    private abstract class TptPlantEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000019")]
    [Retain("sweep-tpt-tree", "Anchor")]
    private sealed class TptTreeEntity : TptPlantEntity
    {
        public string Species { get; set; } = string.Empty;
    }

    private sealed class TptMossEntity : TptPlantEntity
    {
        public string Cushion { get; set; } = string.Empty;
    }

    private sealed class TptSubtypeContext(DbContextOptions<TptSubtypeContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptPlantEntity>(entity =>
            {
                entity.UseTptMappingStrategy();
                entity.ToTable("oracle_sweep_tpt_plants");
            });
            modelBuilder.Entity<TptTreeEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_tpt_trees");
                entity.Property(e => e.Species);
            });
            modelBuilder.Entity<TptMossEntity>(entity =>
            {
                entity.Property(e => e.Cushion);
            });
        }
    }

    private readonly record struct SkuCode(string Value);

    [RetentionEntityId("30000000-0000-0000-0000-000000000020")]
    [Retain("sweep-converted", "Anchor")]
    private sealed class ConvertedEntity
    {
        public SkuCode Sku { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class ConvertedContext(DbContextOptions<ConvertedContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ConvertedEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_converted");
                entity.HasKey(e => e.Sku);
                entity
                    .Property(e => e.Sku)
                    .HasConversion(code => code.Value, value => new SkuCode(value));
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000021")]
    [Retain("sweep-purge-strategy", "Anchor")]
    private sealed class StrategyPurgeEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class StrategyPurgeContext(DbContextOptions<StrategyPurgeContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<StrategyPurgeEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_strategy_purge");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000022")]
    [Retain("sweep-unruled", "Anchor")]
    private sealed class UnruledEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000023")]
    [Retain("sweep-ruled", "Anchor")]
    private sealed class RuledEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class NoRuleContext(DbContextOptions<NoRuleContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<UnruledEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_unruled");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<RuledEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_ruled");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000024")]
    [Retain("sweep-anchored", "Anchor")]
    private sealed class AnchorRuleEntity
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class MissingRuleContext(DbContextOptions<MissingRuleContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<UnruledEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_unruled");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<AnchorRuleEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_anchored");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000025")]
    [Retain("sweep-cal-boundary", "Anchor")]
    private sealed class CalendarBoundaryEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class CalendarBoundaryContext(DbContextOptions<CalendarBoundaryContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<CalendarBoundaryEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_cal_boundary");
                entity.HasKey(e => e.Id);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000026")]
    [Retain("appointments", "Anchor")]
    private sealed class RuleProviderAppointmentEntity
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000027")]
    [Retain("unknown", "Anchor")]
    private sealed class RuleProviderUnresolvedEntity
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class RuleProviderPortContext(DbContextOptions<RuleProviderPortContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<RuleProviderAppointmentEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_rule_appointments");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<RuleProviderUnresolvedEntity>(entity =>
            {
                entity.ToTable("oracle_sweep_rule_unresolved");
                entity.HasKey(e => e.Id);
            });
        }
    }

    // Shared host-model wiring for every sweep scenario: Cohort's internal ledger tables are
    // mapped into the host model exactly as a real host wires them, so the sweep can record runs.
    private abstract class SweepDbContextBase(DbContextOptions options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort");
            MapEntities(modelBuilder);
        }

        protected abstract void MapEntities(ModelBuilder modelBuilder);
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000028")]
    [Retain("preview-parent", "Anchor")]
    private sealed class PreviewParentEntity
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000029")]
    [Retain("preview-child", "Anchor")]
    private sealed class PreviewChildEntity
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class PreviewSweepContext(DbContextOptions<PreviewSweepContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PreviewParentEntity>(entity =>
            {
                entity.ToTable("oracle_preview_parents");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<PreviewChildEntity>(entity =>
            {
                entity.ToTable("oracle_preview_children");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne<PreviewParentEntity>()
                    .WithMany()
                    .HasForeignKey(e => e.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000030")]
    [Retain("preview-erasure", "Anchor")]
    private sealed class PreviewErasureEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("preview-email")]
        public string SubjectEmail { get; set; } = string.Empty;

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    private sealed class PreviewErasureContext(DbContextOptions<PreviewErasureContext> options)
        : SweepDbContextBase(options)
    {
        protected override void MapEntities(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PreviewErasureEntity>(entity =>
            {
                entity.ToTable("oracle_preview_erasure");
                entity.HasKey(e => e.Id);
            });
        }
    }

    private sealed class PreviewStepCounter
    {
        public int Invocations { get; set; }
    }

    private sealed class PreviewRecordingParentStep(PreviewStepCounter counter)
        : IRetentionStep<PreviewParentEntity>
    {
        public Task ExecuteAsync(
            PreviewParentEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            counter.Invocations++;
            return Task.CompletedTask;
        }
    }

    private sealed class PreviewRecordingErasureStep(PreviewStepCounter counter)
        : IRetentionStep<PreviewErasureEntity>
    {
        public Task ExecuteAsync(
            PreviewErasureEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            counter.Invocations++;
            return Task.CompletedTask;
        }
    }
}
