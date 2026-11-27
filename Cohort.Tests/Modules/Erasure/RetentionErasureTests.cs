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

namespace Cohort.Tests.Modules.Erasure;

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
    public async Task ExecuteAsync_strictly_purges_soft_delete_and_anonymises_marked_entities_and_echoes_scope()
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
                    .Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<PlainCustomer>()
                    .AddRange([
                        new PlainCustomer
                        {
                            Id = 1,
                            Anchor = _anchor,
                            Email = "gone@example.com",
                        },
                        new PlainCustomer
                        {
                            Id = 2,
                            Anchor = _anchor,
                            Email = "kept@example.com",
                        },
                    ]);
                context
                    .Set<AnonymisedAudit>()
                    .AddRange([
                        new AnonymisedAudit
                        {
                            Id = 10,
                            Anchor = _anchor,
                            SubjectEmail = "gone@example.com",
                            Secret = "top-secret",
                        },
                        new AnonymisedAudit
                        {
                            Id = 11,
                            Anchor = _anchor,
                            SubjectEmail = "kept@example.com",
                            Secret = "still-kept",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var scope = ErasureScope.For("email", "gone@example.com");
        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(scope, at: _erasureAt)
        );

        result.Complete.Should().BeTrue();
        result.Scope.Should().Be(scope);
        result.EntityFailures.Should().BeEmpty();
        result.Counts.Should().HaveCount(2);

        var plainCount = result.Counts.Single(c => c.EntityType == typeof(PlainCustomer));
        plainCount.Strategy.Should().Be(RetentionStrategy.Purge);
        plainCount.Affected.Should().Be(1);

        var anonCount = result.Counts.Single(c => c.EntityType == typeof(AnonymisedAudit));
        anonCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        anonCount.Affected.Should().Be(1);

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_plain_customers",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "kept@example.com"), ("IsDeleted", false))
                ),
            ]
        );
        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_anonymised_audits",
            [
                RowExpectation.Anonymised(
                    TestSqlHelpers.Row(10),
                    TestSqlHelpers.Columns(("Secret", null)),
                    "AnonymisedAt"
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(11),
                    TestSqlHelpers.Columns(("Secret", "still-kept"))
                ),
            ]
        );

        var ledger = await scenario.LedgerJudge.VerifyRunAsync(
            "public",
            new ExpectedRetentionRun(
                result.SweepId,
                TenantId: null,
                RunKind: "erasure",
                Status: "completed",
                RequireCompletedAt: true,
                EntitySummaries:
                [
                    new ExpectedEntitySummary(
                        "30000000-0000-0000-0000-000000000001",
                        "erasure-svc-plain",
                        "purge",
                        Affected: 1
                    ),
                    new ExpectedEntitySummary(
                        "30000000-0000-0000-0000-000000000002",
                        "erasure-svc-anon",
                        "anonymise",
                        Affected: 1
                    ),
                ]
            )
        );
        ledger.IsMatch.Should().BeTrue(ledger.FormatDiagnostics());
        (await CountRunRowsAsync(scenario.Database.AdminConnectionString, result.SweepId))
            .Should()
            .Be(0);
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
    public async Task ExecuteAsync_with_Caller_transaction_enforces_active_tx_and_commits_or_rolls_back_atomically()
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
                            Email = "caller@example.com",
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

        // No active transaction -> throws InvalidOperationException, 0 rows touched, 0 ledger rows.
        var noTxAct = () =>
            scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("email", "caller@example.com"),
                    at: _erasureAt,
                    transaction: ErasureTransaction.Caller
                )
            );
        await noTxAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*ErasureTransaction.Caller*");

        (await CountRowsAsync(scenario.Database.AdminConnectionString, "public.es_plain_customers"))
            .Should()
            .Be(2);
        (await CountRowsAsync(scenario.Database.AdminConnectionString, "public.retention_runs"))
            .Should()
            .Be(0);

        // Rollback -> erased row and ledger row both roll back.
        Guid rolledBackRunId;
        await using (var tx = await scenario.Context.Database.BeginTransactionAsync())
        {
            var rolledBack = await scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("email", "caller@example.com"),
                    at: _erasureAt,
                    transaction: ErasureTransaction.Caller
                )
            );
            rolledBack.Complete.Should().BeTrue();
            rolledBackRunId = rolledBack.SweepId;
            await tx.RollbackAsync();
        }

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_plain_customers",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("Email", "caller@example.com"))
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "kept@example.com"))
                ),
            ]
        );
        (await RunExistsAsync(scenario.Database.AdminConnectionString, rolledBackRunId))
            .Should()
            .BeFalse();

        // Commit -> erased row and count-only ledger row persist with 0 retention_run_rows.
        Guid committedRunId;
        await using (var tx = await scenario.Context.Database.BeginTransactionAsync())
        {
            var committed = await scenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("email", "caller@example.com"),
                    at: _erasureAt,
                    transaction: ErasureTransaction.Caller
                )
            );
            committed.Complete.Should().BeTrue();
            committedRunId = committed.SweepId;
            await tx.CommitAsync();
        }

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_plain_customers",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "kept@example.com"))
                ),
            ]
        );
        var ledger = await scenario.LedgerJudge.VerifyRunAsync(
            "public",
            new ExpectedRetentionRun(
                committedRunId,
                TenantId: null,
                RunKind: "erasure",
                Status: "completed",
                RequireCompletedAt: true,
                EntitySummaries:
                [
                    new ExpectedEntitySummary(
                        "30000000-0000-0000-0000-000000000001",
                        "erasure-svc-plain",
                        "purge",
                        Affected: 1
                    ),
                    new ExpectedEntitySummary(
                        "30000000-0000-0000-0000-000000000002",
                        "erasure-svc-anon",
                        "anonymise",
                        Affected: 0
                    ),
                ]
            )
        );
        ledger.IsMatch.Should().BeTrue(ledger.FormatDiagnostics());
        (await CountRunRowsAsync(scenario.Database.AdminConnectionString, committedRunId))
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task ExecuteAsync_Tenanted_erases_only_target_tenant_rows()
    {
        var tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var tenantB = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");

        await using var scenario = await OracleScenario.CreateAsync<ErasureTenantedContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-svc-tenanted",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.MultiTenant("TenantId"),
            async context =>
            {
                context
                    .Set<TenantedCustomer>()
                    .AddRange([
                        new TenantedCustomer
                        {
                            Id = 1,
                            TenantId = tenantA,
                            Anchor = _anchor,
                            Email = "shared@example.com",
                        },
                        new TenantedCustomer
                        {
                            Id = 2,
                            TenantId = tenantB,
                            Anchor = _anchor,
                            Email = "shared@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var scope = ErasureScope.For("email", "shared@example.com");
        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Tenanted(new TenantContext(tenantA), scope, at: _erasureAt)
        );

        result.Complete.Should().BeTrue();
        result.Scope.Should().Be(scope);
        result.Counts.Single().Affected.Should().Be(1);

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "es_tenanted_customers",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "shared@example.com"))
                ),
            ]
        );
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

    private static async Task<long> CountRunRowsAsync(string connectionString, Guid runId)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT COUNT(*) FROM public.retention_run_rows WHERE run_id = @runId;",
            connection
        );
        command.Parameters.AddWithValue("runId", runId);
        return Convert.ToInt64(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    private static async Task<bool> RunExistsAsync(string connectionString, Guid runId)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM public.retention_runs WHERE run_id = @runId);",
            connection
        );
        command.Parameters.AddWithValue("runId", runId);
        return (bool)(await command.ExecuteScalarAsync())!;
    }

    [RetentionEntityId("30000000-0000-0000-0000-000000000001")]
    [Retain("erasure-svc-plain", "Anchor")]
    private sealed class PlainCustomer
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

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
