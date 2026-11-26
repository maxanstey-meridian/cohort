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
using Npgsql;
using Xunit;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/erasure.oracle.yaml (Decision D1). Test method names
// normalise (lowercase, alphanumeric only) to their row id (Decision D4). Active rows assert
// delivered behaviour; shortfall rows carry [Trait("OracleStatus", "shortfall")] (Decision D3),
// assert the locked expect, and fail plainly against today's Phase 0 stubs.
[Collection(PostgresCollection.Name)]
public sealed class ErasureOracleTests(PostgresContainerFixture fixture)
{
    private const string ProbeConnectionString =
        "Host=localhost;Port=5432;Database=cohort_erasure_probe;Username=probe;Password=probe";

    private static readonly DateTimeOffset _erasureAt = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _erasureAt.AddDays(-30);

    // The locked ErasureResult surface: run metadata and per-table counts only, so no erased
    // row key can ever travel on it (ruling-erasure-strict).
    private static readonly string[] _erasureResultPropertyNames =
    [
        "SweepId",
        "StartedAt",
        "CompletedAt",
        "Scope",
        "Counts",
        "EntityFailures",
        "Complete",
    ];

    private static readonly string[] _erasureRequestCaseNames =
    [
        "TenantedRequest",
        "UntenantedRequest",
    ];

    // --- Active rows: delivered attribute, enum members, scope, and request factories. ---

    [Fact]
    public void Api_Attr_Erasure_Subject()
    {
        var usage = typeof(ErasureSubjectAttribute).GetCustomAttribute<AttributeUsageAttribute>();
        Assert.NotNull(usage);
        usage.ValidOn.Should().Be(AttributeTargets.Property);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();
        typeof(ErasureSubjectAttribute).IsSealed.Should().BeTrue();

        var attribute = new ErasureSubjectAttribute("email");
        attribute.Kind.Should().Be("email", "the attribute stores the supplied kind verbatim");

        // Null, empty, and whitespace kinds are stored verbatim without throwing; readiness
        // validation owns refusing them (ruling-erasure-subject-kind).
        new ErasureSubjectAttribute("").Kind.Should().Be("");
        new ErasureSubjectAttribute("   ").Kind.Should().Be("   ");
        new ErasureSubjectAttribute(null!).Kind.Should().BeNull();

        var kindProperty = typeof(ErasureSubjectAttribute).GetProperty(
            nameof(ErasureSubjectAttribute.Kind)
        );
        Assert.NotNull(kindProperty);
        kindProperty.CanWrite.Should().BeFalse();
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Enum_Erasure_Transaction_Caller()
    {
        // Commit run: Cohort executes inside the caller's active PostgreSQL transaction without
        // committing it early; once the caller commits, erased rows and ledger updates persist.
        await using (
            var commitScenario = await OracleScenario.CreateAsync<ErasurePortContext>(
                fixture,
                new StaticRuleProvider(
                    (
                        "erasure-port-plain",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    ),
                    (
                        "erasure-port-anonymise",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    )
                ),
                options => options.SingleTenant().Anonymise("AnonymisedAt"),
                seedAsync: SeedPortCustomerAsync
            )
        )
        {
            await using var transaction =
                await commitScenario.Context.Database.BeginTransactionAsync();

            var result = await commitScenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("oracle-port-email", "gone@example.com"),
                    at: _erasureAt,
                    transaction: ErasureTransaction.Caller
                )
            );

            // Before the caller commits, a separate connection must still see the subject row.
            await TestSqlHelpers.AssertTableStateAsync(
                commitScenario.Judge,
                "oracle_erasure_port_customers",
                [
                    RowExpectation.Present(
                        TestSqlHelpers.Row(1),
                        TestSqlHelpers.Columns(("Email", "gone@example.com"))
                    ),
                    RowExpectation.Present(
                        TestSqlHelpers.Row(2),
                        TestSqlHelpers.Columns(("Email", "kept@example.com"))
                    ),
                ]
            );

            await transaction.CommitAsync();

            await TestSqlHelpers.AssertTableStateAsync(
                commitScenario.Judge,
                "oracle_erasure_port_customers",
                [
                    RowExpectation.Purged(TestSqlHelpers.Row(1)),
                    RowExpectation.Present(
                        TestSqlHelpers.Row(2),
                        TestSqlHelpers.Columns(("Email", "kept@example.com"))
                    ),
                ]
            );

            var commitLedger = await commitScenario.LedgerJudge.VerifyRunAsync(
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
                            "20000000-0000-0000-0000-000000000001",
                            "erasure-port-plain",
                            "purge",
                            Affected: 1
                        ),
                        new ExpectedEntitySummary(
                            "20000000-0000-0000-0000-000000000002",
                            "erasure-port-anonymise",
                            "anonymise",
                            Affected: 0
                        ),
                    ]
                )
            );
            commitLedger.IsMatch.Should().BeTrue(commitLedger.FormatDiagnostics());
        }

        // Rollback run: when the caller rolls back its transaction, both the erased rows and the
        // ledger updates are rolled back atomically.
        await using (
            var rollbackScenario = await OracleScenario.CreateAsync<ErasurePortContext>(
                fixture,
                new StaticRuleProvider(
                    (
                        "erasure-port-plain",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    ),
                    (
                        "erasure-port-anonymise",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                    )
                ),
                options => options.SingleTenant().Anonymise("AnonymisedAt"),
                seedAsync: SeedPortCustomerAsync
            )
        )
        {
            await using var transaction =
                await rollbackScenario.Context.Database.BeginTransactionAsync();

            var result = await rollbackScenario.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("oracle-port-email", "gone@example.com"),
                    at: _erasureAt,
                    transaction: ErasureTransaction.Caller
                )
            );

            await transaction.RollbackAsync();

            await TestSqlHelpers.AssertTableStateAsync(
                rollbackScenario.Judge,
                "oracle_erasure_port_customers",
                [
                    RowExpectation.Present(
                        TestSqlHelpers.Row(1),
                        TestSqlHelpers.Columns(("Email", "gone@example.com"))
                    ),
                    RowExpectation.Present(
                        TestSqlHelpers.Row(2),
                        TestSqlHelpers.Columns(("Email", "kept@example.com"))
                    ),
                ]
            );

            var runExists = await RetentionRunExistsAsync(
                rollbackScenario.Database.AdminConnectionString,
                result.SweepId
            );
            runExists
                .Should()
                .BeFalse(
                    "rolling back the caller's transaction must also roll back the erasure ledger row"
                );
        }
    }

    [Fact]
    public void Api_Enum_Erasure_Transaction_Owned()
    {
        string[] expectedMembers = ["Owned", "Caller"];

        Enum.GetNames<ErasureTransaction>()
            .Should()
            .BeEquivalentTo(expectedMembers, "the locked enum exposes exactly these members");

        Enum.TryParse<ErasureTransaction>(nameof(ErasureTransaction.Owned), out var owned)
            .Should()
            .BeTrue("Owned is a member of the public ErasureTransaction enum");
        owned
            .Should()
            .Be(
                ErasureTransaction.Owned,
                "Owned names an erasure run where Cohort opens, commits, and rolls back its own database transaction per batch"
            );
    }

    [Fact]
    public void Api_Type_Erasure_Scope_For()
    {
        typeof(ErasureScope)
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Should()
            .BeEmpty("the private-constructor record has no other public way to construct one");

        var subject = "gone@example.com";
        ErasureScope scope = ErasureScope.For("email", subject);
        scope.Kind.Should().Be("email", "the scope carries the supplied subject kind");
        scope
            .Subject.Should()
            .Be(subject, "the scope carries the subject identifier value to match");
    }

    [Fact]
    public void Api_Type_Retention_Erasure_Request_Tenanted()
    {
        AssertClosedRequestShape();

        var tenantId = Guid.NewGuid();
        var tenant = new TenantContext(tenantId);
        var scope = ErasureScope.For("email", "gone@example.com");

        RetentionErasureRequest.TenantedRequest request = RetentionErasureRequest.Tenanted(
            tenant,
            scope,
            _erasureAt,
            ErasureTransaction.Caller
        );
        request.Tenant.Should().Be(tenant, "the TenantedRequest carries the supplied tenant");
        request.Scope.Should().Be(scope, "the TenantedRequest carries the supplied ErasureScope");
        request.At.Should().Be(_erasureAt, "the TenantedRequest carries the supplied At timestamp");
        request
            .Transaction.Should()
            .Be(
                ErasureTransaction.Caller,
                "the TenantedRequest carries the supplied Transaction mode"
            );
    }

    [Fact]
    public void Api_Type_Retention_Erasure_Request_Tenanted_Request()
    {
        var caseType = typeof(RetentionErasureRequest.TenantedRequest);
        caseType.IsNestedPublic.Should().BeTrue();
        caseType.IsSealed.Should().BeTrue();
        caseType.BaseType.Should().Be<RetentionErasureRequest>();
        caseType
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Should()
            .BeEmpty("TenantedRequest is constructible only via RetentionErasureRequest.Tenanted");

        var tenant = new TenantContext(Guid.NewGuid());
        var scope = ErasureScope.For("email", "gone@example.com");
        RetentionErasureRequest request = RetentionErasureRequest.Tenanted(
            tenant,
            scope,
            _erasureAt,
            ErasureTransaction.Caller
        );

        var matched = request.Should().BeOfType<RetentionErasureRequest.TenantedRequest>().Which;
        matched.Tenant.Should().Be(tenant);
        matched.Scope.Should().Be(scope);
        matched.At.Should().Be(_erasureAt);
        matched.Transaction.Should().Be(ErasureTransaction.Caller);
    }

    [Fact]
    public void Api_Type_Retention_Erasure_Request_Untenanted()
    {
        AssertClosedRequestShape();

        var scope = ErasureScope.For("email", "gone@example.com");

        RetentionErasureRequest.UntenantedRequest request = RetentionErasureRequest.Untenanted(
            scope,
            _erasureAt,
            ErasureTransaction.Owned
        );
        request.Scope.Should().Be(scope, "the UntenantedRequest carries the supplied ErasureScope");
        request
            .At.Should()
            .Be(_erasureAt, "the UntenantedRequest carries the supplied At timestamp");
        request
            .Transaction.Should()
            .Be(
                ErasureTransaction.Owned,
                "the UntenantedRequest carries the supplied Transaction mode"
            );

        var defaulted = RetentionErasureRequest.Untenanted(scope);
        defaulted.Scope.Should().Be(scope);
        defaulted.At.Should().BeNull("the At timestamp is optional");
        defaulted
            .Transaction.Should()
            .Be(
                ErasureTransaction.Owned,
                "the Transaction mode defaults to ErasureTransaction.Owned"
            );
    }

    [Fact]
    public void Api_Type_Retention_Erasure_Request_Untenanted_Request()
    {
        var caseType = typeof(RetentionErasureRequest.UntenantedRequest);
        caseType.IsNestedPublic.Should().BeTrue();
        caseType.IsSealed.Should().BeTrue();
        caseType.BaseType.Should().Be<RetentionErasureRequest>();
        caseType
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Should()
            .BeEmpty(
                "UntenantedRequest is constructible only via RetentionErasureRequest.Untenanted"
            );
        caseType
            .GetProperty("Tenant")
            .Should()
            .BeNull("UntenantedRequest exposes no Tenant property");

        var scope = ErasureScope.For("email", "gone@example.com");
        RetentionErasureRequest request = RetentionErasureRequest.Untenanted(
            scope,
            _erasureAt,
            ErasureTransaction.Caller
        );

        var matched = request.Should().BeOfType<RetentionErasureRequest.UntenantedRequest>().Which;
        matched.Scope.Should().Be(scope);
        matched.At.Should().Be(_erasureAt);
        matched.Transaction.Should().Be(ErasureTransaction.Caller);
    }

    // --- Shortfall rows: locked expects that today's Phase 0 stubs do not deliver yet. ---

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Retention_Erasure_Execute_Async()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasurePortContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-port-plain",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                ),
                (
                    "erasure-port-anonymise",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            async context =>
            {
                context
                    .Set<ErasurePortCustomer>()
                    .AddRange([
                        new ErasurePortCustomer
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "gone@example.com",
                        },
                        new ErasurePortCustomer
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "kept@example.com",
                        },
                    ]);
                context
                    .Set<ErasurePortAudit>()
                    .AddRange([
                        new ErasurePortAudit
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            SubjectEmail = "gone@example.com",
                            Email = "secret-a",
                        },
                        new ErasurePortAudit
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            SubjectEmail = "kept@example.com",
                            Email = "secret-b",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var requestScope = ErasureScope.For("oracle-port-email", "gone@example.com");
        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(requestScope, at: _erasureAt)
        );

        result
            .Complete.Should()
            .BeTrue("erasure completes without holds, skips, blocks, or failures");
        result
            .Scope.Should()
            .Be(requestScope, "the result echoes the requested data-subject scope");

        CountFor(result, typeof(ErasurePortCustomer))
            .Affected.Should()
            .Be(1, "the subject row in the plain retained entity is erased");
        CountFor(result, typeof(ErasurePortAudit))
            .Affected.Should()
            .Be(1, "the subject row in the entity with anonymise members is erased and anonymised");

        typeof(ErasureResult)
            .GetProperties()
            .Select(property => property.Name)
            .Should()
            .BeEquivalentTo(
                _erasureResultPropertyNames,
                "ErasureResult carries only run metadata and per-table counts, never any erased row keys"
            );

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_port_customers",
            [
                RowExpectation.Purged(TestSqlHelpers.Row(1)),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "kept@example.com"))
                ),
            ]
        );
        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_port_audits",
            [
                RowExpectation.Anonymised(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("Email", null)),
                    "AnonymisedAt"
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(
                        ("Email", "secret-b"),
                        ("SubjectEmail", "kept@example.com")
                    )
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Erasure_Strict()
    {
        await using var scenario = await OracleScenario.CreateAsync<ErasureStrictContext>(
            fixture,
            new StaticRuleProvider(
                (
                    "erasure-strict-soft-delete",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                (
                    "erasure-strict-anonymise",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                (
                    "erasure-strict-legal-min",
                    new RetentionRule(
                        RetentionPeriod.Zero,
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromYears(6)
                    )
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
                    .Set<ErasureStrictSoftDeleteRow>()
                    .AddRange([
                        new ErasureStrictSoftDeleteRow
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "gone@example.com",
                        },
                        new ErasureStrictSoftDeleteRow
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "kept@example.com",
                        },
                    ]);
                context
                    .Set<ErasureStrictAnonymiseRow>()
                    .AddRange([
                        new ErasureStrictAnonymiseRow
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            SubjectEmail = "gone@example.com",
                            Email = "secret-a",
                        },
                        new ErasureStrictAnonymiseRow
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            SubjectEmail = "kept@example.com",
                            Email = "secret-b",
                        },
                    ]);
                context
                    .Set<ErasureStrictLegalMinRow>()
                    .AddRange([
                        new ErasureStrictLegalMinRow
                        {
                            Id = 1,
                            Anchor = _dueAnchor,
                            Email = "gone@example.com",
                        },
                        new ErasureStrictLegalMinRow
                        {
                            Id = 2,
                            Anchor = _dueAnchor,
                            Email = "kept@example.com",
                        },
                    ]);
                await context.SaveChangesAsync();
            }
        );

        var result = await scenario.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("oracle-strict-email", "gone@example.com"),
                at: _erasureAt
            )
        );

        CountFor(result, typeof(ErasureStrictSoftDeleteRow))
            .Affected.Should()
            .Be(
                1,
                "erasure never soft-deletes: the subject row is purged even though the entity's retention rule uses RetentionStrategy.SoftDelete"
            );
        CountFor(result, typeof(ErasureStrictAnonymiseRow))
            .Affected.Should()
            .Be(
                1,
                "the entity with anonymise members has its subject row anonymised, not soft-deleted"
            );
        CountFor(result, typeof(ErasureStrictLegalMinRow))
            .Affected.Should()
            .Be(
                0,
                "a matching row still within a positive RetentionRule.LegalMin period is protected from erasure"
            );

        typeof(ErasureResult)
            .GetProperties()
            .Select(property => property.Name)
            .Should()
            .BeEquivalentTo(
                _erasureResultPropertyNames,
                "the erasure ledger records only per-table counts without storing erased row keys"
            );

        var ledgerJudgement = await scenario.LedgerJudge.VerifyRunAsync(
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
                        "20000000-0000-0000-0000-000000000003",
                        "erasure-strict-soft-delete",
                        "purge",
                        Affected: 1
                    ),
                    new ExpectedEntitySummary(
                        "20000000-0000-0000-0000-000000000004",
                        "erasure-strict-anonymise",
                        "anonymise",
                        Affected: 1
                    ),
                    new ExpectedEntitySummary(
                        "20000000-0000-0000-0000-000000000006",
                        "erasure-strict-legal-min",
                        "purge",
                        Affected: 0
                    ),
                ]
            )
        );
        ledgerJudgement.IsMatch.Should().BeTrue(ledgerJudgement.FormatDiagnostics());

        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_strict_soft_delete",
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
            "oracle_erasure_strict_anonymise",
            [
                RowExpectation.Anonymised(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("Email", null)),
                    "AnonymisedAt"
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "secret-b"))
                ),
            ]
        );
        await TestSqlHelpers.AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_strict_legal_min",
            [
                RowExpectation.Present(
                    TestSqlHelpers.Row(1),
                    TestSqlHelpers.Columns(("Email", "gone@example.com"))
                ),
                RowExpectation.Present(
                    TestSqlHelpers.Row(2),
                    TestSqlHelpers.Columns(("Email", "kept@example.com"))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Erasure_Subject_Kind()
    {
        new ErasureSubjectAttribute("email").Kind.Should().Be("email");
        new ErasureSubjectAttribute("").Kind.Should().Be("");
        new ErasureSubjectAttribute("   ").Kind.Should().Be("   ");
        new ErasureSubjectAttribute(null!).Kind.Should().BeNull();

        var services = new ServiceCollection();
        services.AddDbContext<ErasureSubjectKindContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );
        services.AddCohort<ErasureSubjectKindContext>(o => o.SingleTenant());
        services.AddSingleton<IRetentionRuleProvider>(new StaticRuleProvider());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        var act = () => sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
        var exception = (await act.Should().ThrowAsync<CohortReadinessException>()).Which;

        exception
            .Errors.Should()
            .Contain(
                error => error.Contains("ErasureSubjectKindEntity", StringComparison.Ordinal),
                "readiness must name the entity whose [ErasureSubject] kind is whitespace-only"
            );
    }

    // --- Shared scenario plumbing. ---

    private static void AssertClosedRequestShape()
    {
        typeof(RetentionErasureRequest)
            .IsAbstract.Should()
            .BeTrue("the request is a closed public abstract record");
        typeof(RetentionErasureRequest)
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Should()
            .BeEmpty("the abstract record is closed to external construction");

        var cases = typeof(RetentionErasureRequest).GetNestedTypes(
            BindingFlags.Public | BindingFlags.NonPublic
        );
        cases
            .Select(caseType => caseType.Name)
            .Should()
            .BeEquivalentTo(
                _erasureRequestCaseNames,
                "the only cases are the nested sealed records TenantedRequest and UntenantedRequest"
            );
        cases.Should().OnlyContain(caseType => caseType.IsSealed);
    }

    private static async Task SeedPortCustomerAsync(ErasurePortContext context)
    {
        context
            .Set<ErasurePortCustomer>()
            .AddRange([
                new ErasurePortCustomer
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    Email = "gone@example.com",
                },
                new ErasurePortCustomer
                {
                    Id = 2,
                    Anchor = _dueAnchor,
                    Email = "kept@example.com",
                },
            ]);
        await context.SaveChangesAsync();
    }

    private static async Task<bool> RetentionRunExistsAsync(
        string adminConnectionString,
        Guid runId
    )
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM public.retention_runs WHERE run_id = @runId);",
            connection
        );
        command.Parameters.AddWithValue("runId", runId);
        return (bool)(await command.ExecuteScalarAsync())!;
    }

    private static EntitySweepCount CountFor(ErasureResult result, Type entityType)
    {
        var counts = result.Counts.FirstOrDefault(count => count.EntityType == entityType);
        counts.Should().NotBeNull($"the erasure result reports counts for {entityType.Name}");
        return counts!;
    }

    // --- Scenario entities and contexts. ---

    [RetentionEntityId("20000000-0000-0000-0000-000000000001")]
    [Retain("erasure-port-plain", "Anchor")]
    private sealed class ErasurePortCustomer
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("oracle-port-email")]
        public string Email { get; set; } = string.Empty;
    }

    [RetentionEntityId("20000000-0000-0000-0000-000000000002")]
    [Retain("erasure-port-anonymise", "Anchor")]
    private sealed class ErasurePortAudit
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("oracle-port-email")]
        public string SubjectEmail { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("20000000-0000-0000-0000-000000000003")]
    [Retain("erasure-strict-soft-delete", "Anchor")]
    private sealed class ErasureStrictSoftDeleteRow
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("oracle-strict-email")]
        public string Email { get; set; } = string.Empty;

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId("20000000-0000-0000-0000-000000000004")]
    [Retain("erasure-strict-anonymise", "Anchor")]
    private sealed class ErasureStrictAnonymiseRow
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("oracle-strict-email")]
        public string SubjectEmail { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("20000000-0000-0000-0000-000000000006")]
    [Retain("erasure-strict-legal-min", "Anchor")]
    private sealed class ErasureStrictLegalMinRow
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("oracle-strict-email")]
        public string Email { get; set; } = string.Empty;
    }

    [RetentionEntityId("20000000-0000-0000-0000-000000000005")]
    [Retain("erasure-subject-kind", "Anchor")]
    private sealed class ErasureSubjectKindEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [ErasureSubject("   ")]
        public string SubjectKey { get; set; } = string.Empty;
    }

    private sealed class ErasurePortContext(DbContextOptions<ErasurePortContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ErasurePortCustomer>(entity =>
            {
                entity.ToTable("oracle_erasure_port_customers");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<ErasurePortAudit>(entity =>
            {
                entity.ToTable("oracle_erasure_port_audits");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class ErasureStrictContext(DbContextOptions<ErasureStrictContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ErasureStrictSoftDeleteRow>(entity =>
            {
                entity.ToTable("oracle_erasure_strict_soft_delete");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<ErasureStrictAnonymiseRow>(entity =>
            {
                entity.ToTable("oracle_erasure_strict_anonymise");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<ErasureStrictLegalMinRow>(entity =>
            {
                entity.ToTable("oracle_erasure_strict_legal_min");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class ErasureSubjectKindContext(
        DbContextOptions<ErasureSubjectKindContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ErasureSubjectKindEntity>();
            modelBuilder.ConfigureCohortTables();
        }
    }
}
