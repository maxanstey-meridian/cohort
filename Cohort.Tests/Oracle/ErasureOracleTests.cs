using System.Reflection;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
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
    public void Api_Enum_Erasure_Transaction_Caller()
    {
        string[] expectedMembers = ["Owned", "Caller"];

        Enum.GetNames<ErasureTransaction>()
            .Should()
            .BeEquivalentTo(expectedMembers, "the locked enum exposes exactly these members");

        Enum.TryParse<ErasureTransaction>(nameof(ErasureTransaction.Caller), out var caller)
            .Should()
            .BeTrue("Caller is a member of the public ErasureTransaction enum");
        caller
            .Should()
            .Be(
                ErasureTransaction.Caller,
                "Caller names an erasure run that executes inside the caller's active database transaction using savepoints as needed"
            );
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

    // --- Shortfall rows: locked expects that today's Phase 0 stubs do not deliver yet. ---

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Retention_Erasure_Execute_Async()
    {
        await using var scenario = await CreateScenarioAsync<ErasurePortContext>(
            RuleProvider(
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

        var erasure = scenario.Scope.ServiceProvider.GetRequiredService<IRetentionErasure>();
        var requestScope = ErasureScope.For("oracle-port-email", "gone@example.com");
        var result = await erasure.ExecuteAsync(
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

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_port_customers",
            [
                RowExpectation.Purged(Row(1)),
                RowExpectation.Present(Row(2), Columns(("Email", "kept@example.com"))),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_port_audits",
            [
                RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "AnonymisedAt"),
                RowExpectation.Present(
                    Row(2),
                    Columns(("Email", "secret-b"), ("SubjectEmail", "kept@example.com"))
                ),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Erasure_Strict()
    {
        await using var scenario = await CreateScenarioAsync<ErasureStrictContext>(
            RuleProvider(
                (
                    "erasure-strict-soft-delete",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                (
                    "erasure-strict-anonymise",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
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
                await context.SaveChangesAsync();
            }
        );

        var erasure = scenario.Scope.ServiceProvider.GetRequiredService<IRetentionErasure>();
        var result = await erasure.ExecuteAsync(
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
                        Affected: 1,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0
                    ),
                    new ExpectedEntitySummary(
                        "20000000-0000-0000-0000-000000000004",
                        "erasure-strict-anonymise",
                        "anonymise",
                        Affected: 1,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0
                    ),
                ]
            )
        );
        ledgerJudgement.IsMatch.Should().BeTrue(ledgerJudgement.FormatDiagnostics());

        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_strict_soft_delete",
            [
                RowExpectation.Purged(Row(1)),
                RowExpectation.Present(
                    Row(2),
                    Columns(("Email", "kept@example.com"), ("IsDeleted", false))
                ),
            ]
        );
        await AssertTableStateAsync(
            scenario.Judge,
            "oracle_erasure_strict_anonymise",
            [
                RowExpectation.Anonymised(Row(1), Columns(("Email", null)), "AnonymisedAt"),
                RowExpectation.Present(Row(2), Columns(("Email", "secret-b"))),
            ]
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public void Ruling_Erasure_Subject_Kind()
    {
        new ErasureSubjectAttribute("email").Kind.Should().Be("email");
        new ErasureSubjectAttribute("").Kind.Should().Be("");
        new ErasureSubjectAttribute("   ").Kind.Should().Be("   ");
        new ErasureSubjectAttribute(null!).Kind.Should().BeNull();

        var services = new ServiceCollection();
        services.AddDbContext<ErasureSubjectKindContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        var act = FluentActions.Invoking(() =>
            services.AddCohort<ErasureSubjectKindContext>(o => o.SingleTenant())
        );
        var exception = act.Should().Throw<CohortReadinessException>().Which;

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

    private static IRetentionRuleProvider RuleProvider(
        params (string Category, RetentionRule Rule)[] rules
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
        Func<TContext, Task> seedAsync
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
            await seedAsync(context);

            return new Scenario<TContext>(database, provider, scope.Value);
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
        IReadOnlyList<RowExpectation> expectations
    )
    {
        var judgement = await judge.VerifyAsync("public", table, expectations);
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    private static EntitySweepCount CountFor(ErasureResult result, Type entityType)
    {
        var counts = result.Counts.FirstOrDefault(count => count.EntityType == entityType);
        counts.Should().NotBeNull($"the erasure result reports counts for {entityType.Name}");
        return counts!;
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

    private sealed class Scenario<TContext> : IAsyncDisposable
        where TContext : DbContext
    {
        private readonly TestPostgresDatabase _database;
        private readonly ServiceProvider _provider;

        public Scenario(
            TestPostgresDatabase database,
            ServiceProvider provider,
            AsyncServiceScope scope
        )
        {
            _database = database;
            _provider = provider;
            Scope = scope;
            Judge = new TablePostStateJudge(database.AdminConnectionString);
            LedgerJudge = new LedgerJudge(database.AdminConnectionString);
        }

        public AsyncServiceScope Scope { get; }

        public TablePostStateJudge Judge { get; }

        public LedgerJudge LedgerJudge { get; }

        public async ValueTask DisposeAsync()
        {
            await Scope.DisposeAsync();
            await _provider.DisposeAsync();
            await _database.DisposeAsync();
        }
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
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class ErasureSubjectKindContext : DbContext
    {
        public ErasureSubjectKindContext() { }

        public ErasureSubjectKindContext(DbContextOptions<ErasureSubjectKindContext> options)
            : base(options) { }

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            if (!optionsBuilder.IsConfigured)
            {
                optionsBuilder.UseNpgsql();
            }
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.Entity<ErasureSubjectKindEntity>();
    }
}
