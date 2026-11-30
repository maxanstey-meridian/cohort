using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class RetentionErasureTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _erasureAt = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _anchor = _erasureAt.AddDays(-10);

    [Fact]
    public async Task ExecuteAsync_validates_request_before_touching_database()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.SoftDelete)
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.SoftDelete)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt")
                    .Anonymise("AnonymisedAt")
        );

        var nullAct = () => scenario.Erasure.ExecuteAsync(null!);
        await nullAct.Should().ThrowAsync<ArgumentNullException>();

        var emptyKindAct = () =>
            scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("", "gone@example.com"))
            );
        await emptyKindAct.Should().ThrowAsync<ArgumentException>();

        var whitespaceKindAct = () =>
            scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("   ", "gone@example.com"))
            );
        await whitespaceKindAct.Should().ThrowAsync<ArgumentException>();

        var invalidTransactionAct = () =>
            scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("email", "gone@example.com"),
                    transaction: (ErasureTransaction)999
                )
            );
        await invalidTransactionAct.Should().ThrowAsync<ArgumentOutOfRangeException>();

        var emptyTenantAct = () =>
            scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(Guid.Empty),
                    ErasureScope.For("email", "gone@example.com")
                )
            );
        await emptyTenantAct.Should().ThrowAsync<InvalidOperationException>();

        (await CountRowsAsync(scenario.Database.AdminConnectionString, "public.retention_runs"))
            .Should()
            .Be(0, "invalid requests must fail before writing any ledger row");
    }

    [Fact]
    public async Task ExecuteAsync_rejects_empty_tenant_id_on_MultiTenant_before_touching_database()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureTenantedContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-tenanted",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.MultiTenant("TenantId")
        );

        var emptyTenantAct = () =>
            scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(Guid.Empty),
                    ErasureScope.For("email", "gone@example.com")
                )
            );
        await emptyTenantAct.Should().ThrowAsync<ArgumentException>();

        (await CountRowsAsync(scenario.Database.AdminConnectionString, "public.retention_runs"))
            .Should()
            .Be(0, "invalid requests must fail before writing any ledger row");
    }

    [Fact]
    public async Task ExecuteAsync_sets_Complete_false_when_row_is_held()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .Add(
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "held@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(Guid.Parse("30000000-0000-0000-0000-000000000001"), null, 1),
            "legal hold"
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "held@example.com"),
                at: _erasureAt
            )
        );

        result.Complete.Should().BeFalse();
        result.EntityFailures.Should().BeEmpty();
        var plainCount = result.Counts.Single(c => c.EntityType == typeof(PlainCustomer));
        plainCount.Affected.Should().Be(0);
        plainCount.HeldCount.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsync_sets_Complete_false_when_row_is_blocked_by_foreign_key()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureFkContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-parent",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<FkParent>()
                    .Add(
                        new FkParent
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "blocked@example.com",
                        }
                    );
                context.Set<FkRestrictChild>().Add(new FkRestrictChild { Id = 100, ParentId = 1 });
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "blocked@example.com"),
                at: _erasureAt
            )
        );

        result.Complete.Should().BeFalse();
        result.EntityFailures.Should().BeEmpty();
        var parentCount = result.Counts.Single(c => c.EntityType == typeof(FkParent));
        parentCount.Affected.Should().Be(0);
        parentCount.BlockedCount.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsync_sets_Complete_false_when_row_is_protected_by_positive_LegalMin()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(
                        RetentionPeriod.Zero,
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromYears(6)
                    )
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .Add(
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "retained@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "retained@example.com"),
                at: _erasureAt
            )
        );

        result.Complete.Should().BeFalse();
        result.EntityFailures.Should().BeEmpty();
        var plainCount = result.Counts.Single(c => c.EntityType == typeof(PlainCustomer));
        plainCount.Affected.Should().Be(0);
        plainCount.RetainedCount.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsync_retains_null_anchor_rows_under_positive_LegalMin_and_erases_under_Zero_LegalMin()
    {
        await using var positiveScenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(
                        RetentionPeriod.Zero,
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromYears(6)
                    )
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .Add(
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = null,
                            Email = "open-null-anchor@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        var positiveResult = await positiveScenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "open-null-anchor@example.com"),
                at: _erasureAt
            )
        );

        positiveResult.Complete.Should().BeFalse();
        positiveResult.EntityFailures.Should().BeEmpty();
        var positiveCount = positiveResult.Counts.Single(c =>
            c.EntityType == typeof(PlainCustomer)
        );
        positiveCount.Affected.Should().Be(0);
        positiveCount.RetainedCount.Should().Be(1);
        positiveCount.NullAnchorCount.Should().Be(0);
        await TestSqlHelpers.AssertTableStateAsync(
            positiveScenario.Judge,
            "es_plain_customers",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("Email", "open-null-anchor@example.com"))
                ),
            ]
        );

        await using var zeroScenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(
                        RetentionPeriod.Zero,
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.Zero
                    )
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .Add(
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = null,
                            Email = "open-zero-legalmin@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        var zeroResult = await zeroScenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "open-zero-legalmin@example.com"),
                at: _erasureAt
            )
        );

        zeroResult.Complete.Should().BeTrue();
        zeroResult.EntityFailures.Should().BeEmpty();
        var zeroCount = zeroResult.Counts.Single(c => c.EntityType == typeof(PlainCustomer));
        zeroCount.Affected.Should().Be(1);
        zeroCount.RetainedCount.Should().Be(0);
        zeroCount.NullAnchorCount.Should().Be(0);
        await TestSqlHelpers.AssertTableStateAsync(
            zeroScenario.Judge,
            "es_plain_customers",
            [RowExpectation.Purged(TestSqlHelpers.Row(1))]
        );
    }

    [Fact]
    public async Task ExecuteAsync_sets_Complete_false_when_row_is_skipped_by_lock_contention()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .Add(
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "locked@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        await using var lockConn = new NpgsqlConnection(scenario.Database.AdminConnectionString);
        await lockConn.OpenAsync();
        await using var lockTx = await lockConn.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                "SELECT 1 FROM public.es_plain_customers WHERE \"Id\" = 1 FOR UPDATE;",
                lockConn,
                lockTx
            )
        )
        {
            await lockCmd.ExecuteScalarAsync();
        }

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "locked@example.com"),
                at: _erasureAt
            )
        );

        await lockTx.RollbackAsync();

        result.Complete.Should().BeFalse();
        result.EntityFailures.Should().BeEmpty();
        var plainCount = result.Counts.Single(c => c.EntityType == typeof(PlainCustomer));
        plainCount.Affected.Should().Be(0);
        plainCount.SkippedCount.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsync_sets_Complete_false_when_entity_is_deferred_by_lock_timeout()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .Anonymise("AnonymisedAt")
                    .LockTimeout(TimeSpan.FromMilliseconds(100)),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .Add(
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "deferred@example.com",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        // Prime readiness before holding an ACCESS EXCLUSIVE lock on es_plain_customers.
        await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "unmatched@example.com"),
                at: _erasureAt
            )
        );

        await using var blockerConn = new NpgsqlConnection(scenario.Database.AdminConnectionString);
        await blockerConn.OpenAsync();
        await using var blockerTx = await blockerConn.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                "LOCK TABLE public.es_plain_customers IN ACCESS EXCLUSIVE MODE;",
                blockerConn,
                blockerTx
            )
        )
        {
            await lockCmd.ExecuteNonQueryAsync();
        }

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "deferred@example.com"),
                at: _erasureAt
            )
        );

        await blockerTx.RollbackAsync();

        result.Complete.Should().BeFalse();
        result.EntityFailures.Should().BeEmpty();
        var plainCount = result.Counts.Single(c => c.EntityType == typeof(PlainCustomer));
        plainCount.Affected.Should().Be(0);
        plainCount.DeferredCount.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsync_sets_Complete_false_when_rule_is_missing_or_anonymise_marker_is_misconfigured()
    {
        // Missing rule for erasure-svc-plain while erasure-svc-anon still succeeds.
        await using (
            var missingRuleScenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
                fixture,
                new StaticRuleProvider(
                    (
                        "erasure-svc-anon",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    )
                ),
                options => options.SingleTenant().Anonymise("AnonymisedAt"),
                async context =>
                {
                    context
                        .Set<PlainCustomer>()
                        .Add(
                            new PlainCustomer
                            {
                                Id = 1,
                                Anchor = _anchor,
                                Email = "missing@example.com",
                            }
                        );
                    context
                        .Set<AnonymisedAudit>()
                        .Add(
                            new AnonymisedAudit
                            {
                                Id = 10,
                                Anchor = _anchor,
                                SubjectEmail = "missing@example.com",
                                Secret = "value",
                            }
                        );
                    await context.SaveChangesAsync();
                }
            )
        )
        {
            var result = await missingRuleScenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("email", "missing@example.com"),
                    at: _erasureAt
                )
            );

            result.Complete.Should().BeFalse();
            result
                .EntityFailures.Should()
                .ContainSingle(f => f.Contains("erasure-svc-plain", StringComparison.Ordinal));
            result
                .Counts.Single(c => c.EntityType == typeof(AnonymisedAudit))
                .Affected.Should()
                .Be(1);
        }

        // Misconfigured anonymise marker (no global Anonymise(...) configured for AnonymisedAudit).
        await using (
            var misconfiguredScenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
                fixture,
                new StaticRuleProvider(
                    (
                        "erasure-svc-plain",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    ),
                    (
                        "erasure-svc-anon",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    )
                ),
                options => options.SingleTenant(),
                async context =>
                {
                    context
                        .Set<AnonymisedAudit>()
                        .Add(
                            new AnonymisedAudit
                            {
                                Id = 10,
                                Anchor = _anchor,
                                SubjectEmail = "misconfig@example.com",
                                Secret = "value",
                            }
                        );
                    await context.SaveChangesAsync();
                }
            )
        )
        {
            var result = await misconfiguredScenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("email", "misconfig@example.com"),
                    at: _erasureAt
                )
            );

            result.Complete.Should().BeFalse();
            result.EntityFailures.Should().NotBeEmpty();
        }
    }

    [Fact]
    public async Task ExecuteAsync_erases_unmarked_derived_subtype_with_ErasureSubject_in_TPH()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureUnmarkedTphContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "es-tph-unmarked",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<UnmarkedTphBase>()
                    .AddRange([
                        new UnmarkedTphBase { Id = 1, Anchor = _anchor },
                        new UnmarkedTphSubjectChild
                        {
                            Id = 2,
                            Anchor = _anchor,
                            ContactEmail = "gone@example.com",
                        },
                        new UnmarkedTphSubjectChild
                        {
                            Id = 3,
                            Anchor = _anchor,
                            ContactEmail = "kept@example.com",
                        },
                        new UnmarkedTphSiblingChild
                        {
                            Id = 4,
                            Anchor = _anchor,
                            Tag = "sibling",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "gone@example.com"),
                at: _erasureAt
            )
        );

        result.Complete.Should().BeTrue();
        result.EntityFailures.Should().BeEmpty();
        result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(UnmarkedTphBase))
            .Which.Affected.Should()
            .Be(1);

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tph_unmarked",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("ContactEmail", null))
                ),
                RowExpectation.Purged(TestSqlHelpers.Row(2)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(3),
                    TestSqlHelpers.Columns(("ContactEmail", "kept@example.com"))
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(4),
                    TestSqlHelpers.Columns(("Tag", "sibling"))
                ),
            ]
        );
    }

    [Fact]
    public async Task ExecuteAsync_erases_unmarked_derived_subtype_with_ErasureSubject_in_TPT()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureUnmarkedTptContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "es-tpt-unmarked",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<UnmarkedTptBase>()
                    .AddRange([
                        new UnmarkedTptSubjectChild
                        {
                            Id = 1,
                            Anchor = _anchor,
                            ContactEmail = "gone@example.com",
                        },
                        new UnmarkedTptSubjectChild
                        {
                            Id = 2,
                            Anchor = _anchor,
                            ContactEmail = "kept@example.com",
                        },
                        new UnmarkedTptSiblingChild
                        {
                            Id = 3,
                            Anchor = _anchor,
                            Label = "untouched-sibling",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "gone@example.com"),
                at: _erasureAt
            )
        );

        result.Complete.Should().BeTrue();
        result.EntityFailures.Should().BeEmpty();
        result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(UnmarkedTptBase))
            .Which.Affected.Should()
            .Be(1);

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tpt_unmarked_base",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(TestSqlHelpers.Row(2), TestSqlHelpers.Columns(("Id", 2))),
                RowExpectation.Present(TestSqlHelpers.Row(3), TestSqlHelpers.Columns(("Id", 3))),
            ]
        );
        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tpt_unmarked_subject",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("ContactEmail", "kept@example.com"))
                ),
            ]
        );
        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tpt_unmarked_sibling",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(3),
                    TestSqlHelpers.Columns(("Label", "untouched-sibling"))
                ),
            ]
        );
    }

    [Fact]
    public async Task ExecuteAsync_erases_unmarked_derived_subtype_with_ErasureSubject_in_TPC()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureUnmarkedTpcContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "es-tpc-unmarked",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            async context =>
            {
                context
                    .Set<UnmarkedTpcWithSubject>()
                    .AddRange([
                        new UnmarkedTpcWithSubject
                        {
                            Id = 1,
                            Anchor = _anchor,
                            ContactEmail = "gone@example.com",
                        },
                        new UnmarkedTpcWithSubject
                        {
                            Id = 2,
                            Anchor = _anchor,
                            ContactEmail = "kept@example.com",
                        },
                    ]);
                context
                    .Set<UnmarkedTpcWithoutSubject>()
                    .Add(
                        new UnmarkedTpcWithoutSubject
                        {
                            Id = 3,
                            Anchor = _anchor,
                            Note = "no-subject-column",
                        }
                    );
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("email", "gone@example.com"),
                at: _erasureAt
            )
        );

        result.Complete.Should().BeTrue();
        result.EntityFailures.Should().BeEmpty();
        result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(UnmarkedTpcBase))
            .Which.Affected.Should()
            .Be(1);

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tpc_unmarked_with_subject",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("ContactEmail", "kept@example.com"))
                ),
            ]
        );
        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tpc_unmarked_without_subject",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(3),
                    TestSqlHelpers.Columns(("Note", "no-subject-column"))
                ),
            ]
        );
    }

    [Fact]
    public async Task ExecuteAsync_with_Owned_transaction_rejects_active_caller_tx_and_leaves_caller_tx_committable()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureBasicContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-plain",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                ),
                (
                    "erasure-svc-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .AddRange([
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "owned-in-tx@example.com",
                        },
                        new PlainCustomer
                        {
                            Id = 2,
                            Anchor = _anchor,
                            Email = "kept@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        await using (var callerTx = await scenario.Context.Database.BeginTransactionAsync())
        {
            scenario
                .Context.Set<PlainCustomer>()
                .Add(
                    new PlainCustomer
                    {
                        Id = 3,
                        Anchor = _anchor,
                        Email = "caller-work@example.com",
                    }
                );
            await scenario.Context.SaveChangesAsync();

            var ownedInCallerTxAct = () =>
                scenario.Erasure.ExecuteAsync(
                    RetentionErasureRequest.Untenanted(
                        ErasureScope.For("email", "owned-in-tx@example.com"),
                        at: _erasureAt,
                        transaction: ErasureTransaction.Owned
                    )
                );

            await ownedInCallerTxAct
                .Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("*ErasureTransaction.Owned*");

            // Caller's transaction must remain intact and committable after Owned rejection.
            await callerTx.CommitAsync();
        }

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_plain_customers",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("Email", "owned-in-tx@example.com"))
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "kept@example.com"))
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(3),
                    TestSqlHelpers.Columns(("Email", "caller-work@example.com"))
                ),
            ]
        );
        (await CountRowsAsync(scenario.Database.AdminConnectionString, "public.retention_runs"))
            .Should()
            .Be(0);
    }

    private static async Task<long> CountRowsAsync(string connectionString, string qualifiedTable)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT COUNT(*) FROM {qualifiedTable};",
            connection
        );
        return Convert.ToInt64(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000001")]
    [Retain("erasure-svc-plain", "Anchor")]
    private sealed class PlainCustomer
    {
        public int Id { get; set; }
        public DateTimeOffset? Anchor { get; set; }

        [ErasureSubject("email")]
        public string Email { get; set; } = string.Empty;

        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000002")]
    [Retain("erasure-svc-anon", "Anchor")]
    private sealed class AnonymisedAudit
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("email")]
        public string SubjectEmail { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.Null)]
        public string? Secret { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class ErasureBasicContext(DbContextOptions<ErasureBasicContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<PlainCustomer>().ToTable("es_plain_customers").HasKey(e => e.Id);
            modelBuilder
                .Entity<AnonymisedAudit>()
                .ToTable("es_anonymised_audits")
                .HasKey(e => e.Id);
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000003")]
    [Retain("erasure-svc-parent", "Anchor")]
    private sealed class FkParent
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("email")]
        public string Email { get; set; } = string.Empty;
    }

    [ExemptFromRetention("Child row referencing FkParent under ON DELETE RESTRICT")]
    private sealed class FkRestrictChild
    {
        public int Id { get; set; }
        public int ParentId { get; set; }
    }

    private sealed class ErasureFkContext(DbContextOptions<ErasureFkContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<FkParent>().ToTable("es_fk_parents").HasKey(e => e.Id);
            modelBuilder
                .Entity<FkRestrictChild>()
                .ToTable("es_fk_restrict_children")
                .HasKey(e => e.Id);
            modelBuilder
                .Entity<FkRestrictChild>()
                .HasOne<FkParent>()
                .WithMany()
                .HasForeignKey(e => e.ParentId)
                .OnDelete(DeleteBehavior.Restrict);
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000004")]
    [Retain("erasure-svc-tenanted", "Anchor")]
    private sealed class TenantedCustomer
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("email")]
        public string Email { get; set; } = string.Empty;
    }

    private sealed class ErasureTenantedContext(DbContextOptions<ErasureTenantedContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder
                .Entity<TenantedCustomer>()
                .ToTable("es_tenanted_customers")
                .HasKey(e => e.Id);
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000005")]
    [Retain("es-tph-unmarked", "Anchor")]
    private class UnmarkedTphBase
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class UnmarkedTphSubjectChild : UnmarkedTphBase
    {
        [ErasureSubject("email")]
        public string ContactEmail { get; set; } = string.Empty;
    }

    private sealed class UnmarkedTphSiblingChild : UnmarkedTphBase
    {
        public string Tag { get; set; } = string.Empty;
    }

    private sealed class ErasureUnmarkedTphContext(
        DbContextOptions<ErasureUnmarkedTphContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<UnmarkedTphBase>().ToTable("es_tph_unmarked").HasKey(e => e.Id);
            modelBuilder.Entity<UnmarkedTphSubjectChild>();
            modelBuilder.Entity<UnmarkedTphSiblingChild>();
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000006")]
    [Retain("es-tpt-unmarked", "Anchor")]
    private abstract class UnmarkedTptBase
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class UnmarkedTptSubjectChild : UnmarkedTptBase
    {
        [ErasureSubject("email")]
        public string ContactEmail { get; set; } = string.Empty;
    }

    private sealed class UnmarkedTptSiblingChild : UnmarkedTptBase
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class ErasureUnmarkedTptContext(
        DbContextOptions<ErasureUnmarkedTptContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<UnmarkedTptBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("es_tpt_unmarked_base");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<UnmarkedTptSubjectChild>().ToTable("es_tpt_unmarked_subject");
            modelBuilder.Entity<UnmarkedTptSiblingChild>().ToTable("es_tpt_unmarked_sibling");
        }
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000007")]
    [Retain("es-tpc-unmarked", "Anchor")]
    private abstract class UnmarkedTpcBase
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class UnmarkedTpcWithSubject : UnmarkedTpcBase
    {
        [ErasureSubject("email")]
        public string ContactEmail { get; set; } = string.Empty;
    }

    private sealed class UnmarkedTpcWithoutSubject : UnmarkedTpcBase
    {
        public string Note { get; set; } = string.Empty;
    }

    private sealed class ErasureUnmarkedTpcContext(
        DbContextOptions<ErasureUnmarkedTpcContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<UnmarkedTpcBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<UnmarkedTpcWithSubject>().ToTable("es_tpc_unmarked_with_subject");
            modelBuilder
                .Entity<UnmarkedTpcWithoutSubject>()
                .ToTable("es_tpc_unmarked_without_subject");
        }
    }
}
