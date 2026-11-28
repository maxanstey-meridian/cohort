using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Holds.Infrastructure;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Infrastructure;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class PostgresAnonymiseBatchStoreTests(PostgresContainerFixture postgres)
{
    private static readonly Guid _builtInEntityId = Guid.Parse(
        "a4000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _factoryEntityId = Guid.Parse(
        "a4000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _tptBaseEntityId = Guid.Parse(
        "a4000000-0000-0000-0000-000000000003"
    );

    [Fact]
    public async Task ExecuteEntityAsync_AppliesBuiltInRedactionsHookAndStamp_InSingleAtomicUpdate_AndSkipsAlreadyAnonymised()
    {
        var asOf = new DateTimeOffset(2026, 5, 1, 12, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-30);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);
        await InstallRejectHistoryRewriteTriggerAsync(
            context,
            "anon_builtin_records",
            "anonymised_at"
        );

        var alreadyAt = new DateTimeOffset(2026, 2, 1, 8, 0, 0, TimeSpan.Zero);
        context.BuiltInRecords.AddRange(
            // Due -> anonymise.
            new BuiltInRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                Email = "alice@example.com",
                Phone = "555-0101",
                DisplayName = "Alice",
                Version = 1,
            },
            // Due -> anonymise.
            new BuiltInRecord
            {
                Id = 2,
                AnchorAt = cutoff,
                Email = "bob@example.com",
                Phone = "555-0102",
                DisplayName = "Bob",
                Version = 3,
            },
            // Already anonymised -> must be skipped without tripping trigger or re-stamping.
            new BuiltInRecord
            {
                Id = 3,
                AnchorAt = cutoff.AddDays(-20),
                Email = null,
                Phone = "",
                DisplayName = "[REDACTED]",
                AnonymisedAt = alreadyAt,
                AuditTag = "prior-tag",
                Version = 7,
            },
            // Not due -> retained.
            new BuiltInRecord
            {
                Id = 4,
                AnchorAt = cutoff.AddSeconds(1),
                Email = "carol@example.com",
                Phone = "555-0104",
                DisplayName = "Carol",
                Version = 1,
            },
            // Null anchor -> NullAnchorCount.
            new BuiltInRecord
            {
                Id = 5,
                AnchorAt = null,
                Email = "dave@example.com",
                Phone = "555-0105",
                DisplayName = "Dave",
                Version = 1,
            },
            // Already anonymised with NULL anchor -> must NOT be counted in NullAnchorCount.
            new BuiltInRecord
            {
                Id = 6,
                AnchorAt = null,
                Email = null,
                Phone = "",
                DisplayName = "[REDACTED]",
                AnonymisedAt = alreadyAt,
                Version = 2,
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entityMeta = registry.Entities.Single(e => e.EntityType == typeof(BuiltInRecord));

        var store = CreateStore(context, options);

        var workItem = new AnonymiseEntityWorkItem(
            entityMeta,
            cutoff,
            DateOnly.FromDateTime(cutoff.UtcDateTime),
            nameof(BuiltInRecord.AnonymisedAt),
            [
                new ColumnAssignment.Set(nameof(BuiltInRecord.AuditTag), "hook-applied"),
                new ColumnAssignment.Increment(nameof(BuiltInRecord.Version), 2),
            ],
            TimeZoneInfo.Utc,
            new Dictionary<Type, IAnonymiseValueFactory>()
        );

        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            workItem
        );

        count.Strategy.Should().Be(RetentionStrategy.Anonymise);
        count.Affected.Should().Be(2);
        count.HeldCount.Should().Be(0);
        count.SkippedCount.Should().Be(0);
        count.NullAnchorCount.Should().Be(1);
        count.RetainedCount.Should().Be(1);
        count.DeferredCount.Should().Be(0);
        count.BlockedCount.Should().Be(0);

        // Exactly 1 SQL UPDATE statement fired for the batch.
        var updateStatementCount = await ReadStatementTriggerCountAsync(
            context,
            "anon_builtin_records"
        );
        updateStatementCount.Should().Be(1);

        var rows = await context.BuiltInRecords.AsNoTracking().OrderBy(r => r.Id).ToListAsync();
        rows[0].Email.Should().BeNull();
        rows[0].Phone.Should().BeEmpty();
        rows[0].DisplayName.Should().Be("[REDACTED]");
        rows[0].AnonymisedAt.Should().Be(asOf);
        rows[0].AuditTag.Should().Be("hook-applied");
        rows[0].Version.Should().Be(3);

        rows[1].Email.Should().BeNull();
        rows[1].Phone.Should().BeEmpty();
        rows[1].DisplayName.Should().Be("[REDACTED]");
        rows[1].AnonymisedAt.Should().Be(asOf);
        rows[1].AuditTag.Should().Be("hook-applied");
        rows[1].Version.Should().Be(5);

        // Already-anonymised row completely untouched.
        rows[2].AnonymisedAt.Should().Be(alreadyAt);
        rows[2].AuditTag.Should().Be("prior-tag");
        rows[2].Version.Should().Be(7);

        // Not-due and null-anchor rows untouched.
        rows[3].Email.Should().Be("carol@example.com");
        rows[3].AnonymisedAt.Should().BeNull();
        rows[4].Email.Should().Be("dave@example.com");
        rows[4].AnonymisedAt.Should().BeNull();

        // retention_run_rows logged for retired keys only.
        var loggedKeys = await ReadLoggedRecordKeysAsync(context, runId, _builtInEntityId);
        loggedKeys.Should().BeEquivalentTo(["1", "2"]);

        // Re-running immediately skips already-anonymised rows and does not trip the trigger.
        var runId2 = await InsertRunRowAsync(context, asOf.AddHours(1));
        var rerunCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId2,
            tenantId: null,
            asOf.AddHours(1),
            workItem
        );
        rerunCount.Affected.Should().Be(0);
        rerunCount.NullAnchorCount.Should().Be(1);
        rerunCount.RetainedCount.Should().Be(1);
        (await ReadStatementTriggerCountAsync(context, "anon_builtin_records")).Should().Be(1);
    }

    [Fact]
    public async Task ExecuteEntityAsync_ExecutesAllFactoryModesWithValueConverter_EnforcesSingleUpdateAndHoldSafety()
    {
        var asOf = new DateTimeOffset(2026, 6, 15, 9, 30, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-14);
        var tenantId = Guid.Parse("11111111-1111-1111-1111-111111111111");

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);
        await InstallRejectHistoryRewriteTriggerAsync(
            context,
            "anon_factory_records",
            "anonymised_at"
        );

        context.FactoryRecords.AddRange(
            // Held row -> must not be updated AND must not invoke factories.
            new FactoryRecord
            {
                Id = 1,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-10),
                BatchToken = "orig-batch-1",
                PerRowAlias = "orig-alias-1",
                WrappedSecret = new SecretCode("SECRET-HELD"),
                OptionalScore = 99,
                HookTarget = "keep",
                Version = 1,
            },
            // Unheld row 2 -> anonymise (batch 1).
            new FactoryRecord
            {
                Id = 2,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-8),
                BatchToken = "orig-batch-2",
                PerRowAlias = "orig-alias-2",
                WrappedSecret = new SecretCode("ALPHA"),
                OptionalScore = 42,
                HookTarget = "before-2",
                Version = 2,
            },
            // Unheld row 3 with NULL WrappedSecret -> anonymise (batch 2, NULL original value).
            new FactoryRecord
            {
                Id = 3,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-6),
                BatchToken = "orig-batch-3",
                PerRowAlias = "orig-alias-3",
                WrappedSecret = null,
                OptionalScore = 7,
                HookTarget = "before-3",
                Version = 4,
            },
            // Unheld row 4 -> anonymise (batch 2).
            new FactoryRecord
            {
                Id = 4,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-4),
                BatchToken = "orig-batch-4",
                PerRowAlias = "orig-alias-4",
                WrappedSecret = new SecretCode("BETA"),
                OptionalScore = 15,
                HookTarget = "before-4",
                Version = 6,
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        await InsertHoldAsync(context, _factoryEntityId, "1", tenantId, asOf);
        var runId = await InsertRunRowAsync(context, asOf);

        var staticFactory = new RecordingStaticFactory();
        var perRowFactory = new RecordingPerRowFactory();
        var originalValueFactory = new RecordingOriginalValueFactory();
        var nullScoreFactory = new AlwaysNullIntFactory();

        var services = new ServiceCollection();
        services.AddSingleton(staticFactory);
        services.AddSingleton(perRowFactory);
        services.AddSingleton(originalValueFactory);
        services.AddSingleton(nullScoreFactory);
        using var provider = services.BuildServiceProvider();

        var options = new CohortOptionsBuilder()
            .MultiTenant(nameof(FactoryRecord.TenantId))
            .BatchSize(2)
            .Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entityMeta = registry.Entities.Single(e => e.EntityType == typeof(FactoryRecord));

        var store = CreateStore(context, options);

        // Hook also overrides HookTarget (which has [Anonymise(FixedLiteral)]) to verify
        // last-writer-wins deduplication without PostgreSQL 42601.
        var workItem = new AnonymiseEntityWorkItem(
            entityMeta,
            cutoff,
            DateOnly.FromDateTime(cutoff.UtcDateTime),
            nameof(FactoryRecord.AnonymisedAt),
            [
                new ColumnAssignment.Set(nameof(FactoryRecord.HookTarget), "hook-override"),
                new ColumnAssignment.Increment(nameof(FactoryRecord.Version), 1),
            ],
            TimeZoneInfo.Utc,
            new Dictionary<Type, IAnonymiseValueFactory>
            {
                [typeof(RecordingStaticFactory)] = staticFactory,
                [typeof(RecordingPerRowFactory)] = perRowFactory,
                [typeof(RecordingOriginalValueFactory)] = originalValueFactory,
                [typeof(AlwaysNullIntFactory)] = nullScoreFactory,
            }
        );

        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId,
            asOf,
            workItem
        );

        count.Strategy.Should().Be(RetentionStrategy.Anonymise);
        count.Affected.Should().Be(3);
        count.HeldCount.Should().Be(1);
        count.BlockedCount.Should().Be(0);

        // Batch 1 (rows 1 & 2, 1 unheld) + Batch 2 (rows 3 & 4, 2 unheld) = 2 UPDATE statements.
        (await ReadStatementTriggerCountAsync(context, "anon_factory_records")).Should().Be(2);

        // Static factory invoked once per batch that has unheld rows (2 batches), never with
        // original value.
        staticFactory.Calls.Should().HaveCount(2);
        staticFactory
            .Calls.Should()
            .OnlyContain(c => c.OriginalValue == null && c.TenantId == tenantId);

        // PerRow factory invoked once per unheld row (3 times), never for held row.
        perRowFactory.Calls.Should().HaveCount(3);
        perRowFactory
            .Calls.Should()
            .OnlyContain(c => c.OriginalValue == null && c.TenantId == tenantId);

        // PerRowWithOriginalValue invoked 3 times with ValueConverter-decoded SecretCode
        // (and null for row 3).
        originalValueFactory.Calls.Should().HaveCount(3);
        originalValueFactory
            .Calls.Select(c => c.OriginalValue)
            .Should()
            .BeEquivalentTo(
                new object?[] { new SecretCode("ALPHA"), null, new SecretCode("BETA") }
            );

        // AlwaysNullIntFactory returned null for every row on an integer column
        // (tests ::integer cast in VALUES).
        nullScoreFactory.CallCount.Should().Be(3);

        var rows = await context.FactoryRecords.AsNoTracking().OrderBy(r => r.Id).ToListAsync();

        // Row 1 (held) completely untouched.
        rows[0].BatchToken.Should().Be("orig-batch-1");
        rows[0].PerRowAlias.Should().Be("orig-alias-1");
        rows[0].WrappedSecret.Should().Be(new SecretCode("SECRET-HELD"));
        rows[0].OptionalScore.Should().Be(99);
        rows[0].HookTarget.Should().Be("keep");
        rows[0].Version.Should().Be(1);
        rows[0].AnonymisedAt.Should().BeNull();

        // Rows 2, 3, 4 anonymised in place.
        rows[1].BatchToken.Should().Be("static-batch-1");
        rows[1].PerRowAlias.Should().Be("per-row-1");
        rows[1].WrappedSecret.Should().Be(new SecretCode("masked:ALPHA"));
        rows[1].OptionalScore.Should().BeNull();
        rows[1].HookTarget.Should().Be("hook-override");
        rows[1].Version.Should().Be(3);
        rows[1].AnonymisedAt.Should().Be(asOf);

        rows[2].BatchToken.Should().Be("static-batch-2");
        rows[2].PerRowAlias.Should().Be("per-row-2");
        rows[2].WrappedSecret.Should().Be(new SecretCode("masked:<null>"));
        rows[2].OptionalScore.Should().BeNull();
        rows[2].HookTarget.Should().Be("hook-override");
        rows[2].Version.Should().Be(5);
        rows[2].AnonymisedAt.Should().Be(asOf);

        rows[3].BatchToken.Should().Be("static-batch-2");
        rows[3].PerRowAlias.Should().Be("per-row-3");
        rows[3].WrappedSecret.Should().Be(new SecretCode("masked:BETA"));
        rows[3].OptionalScore.Should().BeNull();
        rows[3].HookTarget.Should().Be("hook-override");
        rows[3].Version.Should().Be(7);
        rows[3].AnonymisedAt.Should().Be(asOf);

        // When ALL locked rows are held, no factories (not even Static) are invoked.
        staticFactory.Calls.Clear();
        perRowFactory.Calls.Clear();
        originalValueFactory.Calls.Clear();
        var runId2 = await InsertRunRowAsync(context, asOf.AddHours(1));
        var allHeldCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId2,
            tenantId,
            asOf.AddHours(1),
            workItem
        );
        allHeldCount.Affected.Should().Be(0);
        allHeldCount.HeldCount.Should().Be(1);
        staticFactory.Calls.Should().BeEmpty();
        perRowFactory.Calls.Should().BeEmpty();
        originalValueFactory.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task ExecuteEntityAsync_HandlesTptAcrossAncestorAndOwningTables_WithExcludedSubtypeHoldAndSteps()
    {
        var asOf = new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-30);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.TptBases.AddRange(
            // Base row due -> anonymise.
            new TptAnonBase
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                BaseEmail = "base1@example.com",
            },
            // Base row held -> untouched.
            new TptAnonBase
            {
                Id = 2,
                AnchorAt = cutoff.AddDays(-5),
                BaseEmail = "base2-held@example.com",
            },
            // Excluded subtype (separately retained) -> untouched when sweeping TptAnonBase.
            new TptAnonExcludedChild
            {
                Id = 3,
                AnchorAt = cutoff.AddDays(-10),
                BaseEmail = "child3@example.com",
                ChildSecret = "top-secret-3",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        await InsertHoldAsync(context, _tptBaseEntityId, "2", tenantId: null, asOf);

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);

        var observedSteps =
            new List<(int Id, string? Email, DateTimeOffset? AnonAt, RetentionStrategy Strategy)>();
        var observedDbInStep = new List<(int Id, string? Email, DateTimeOffset? AnonAt)>();
        var step = new CapturingTptStep(context, observedSteps, observedDbInStep);
        var stepExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<TptAnonBase, CapturingTptStep>(step),
        ]);

        using var provider = new ServiceCollection().BuildServiceProvider();
        var store = CreateStore(context, options, stepExecutor);

        var baseMeta = registry.Entities.Single(e => e.EntityType == typeof(TptAnonBase));
        var baseCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(baseMeta, cutoff, asOf, options, provider)
        );

        baseCount.Affected.Should().Be(1);
        baseCount.HeldCount.Should().Be(1);
        baseCount.BlockedCount.Should().Be(0);

        // IRetentionStep<TEntity> receives pre-mutation values while the database already holds
        // the redacted values inside the same transaction.
        observedSteps.Should().ContainSingle();
        observedSteps[0].Should().Be((1, "base1@example.com", null, RetentionStrategy.Anonymise));
        observedDbInStep.Should().ContainSingle();
        observedDbInStep[0].Should().Be((1, null, asOf));

        // Now sweep the separately-retained TPT child: updates BOTH ancestor (BaseEmail,
        // AnonymisedAt) and owning child table (ChildSecret via PerRowWithOriginalValue factory).
        var childMeta = registry.Entities.Single(e => e.EntityType == typeof(TptAnonExcludedChild));
        var childFactory = new PrefixOriginalStringFactory("anon:");
        var childServices = new ServiceCollection();
        childServices.AddSingleton(childFactory);
        using var childProvider = childServices.BuildServiceProvider();
        var childStore = CreateStore(context, options);

        var childCount = await childStore.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(childMeta, cutoff, asOf, options, childProvider)
        );

        childCount.Affected.Should().Be(1);

        var reloadedChild = await context
            .TptExcludedChildren.AsNoTracking()
            .SingleAsync(c => c.Id == 3);
        reloadedChild.BaseEmail.Should().BeNull();
        reloadedChild.AnonymisedAt.Should().Be(asOf);
        reloadedChild.ChildSecret.Should().Be("anon:top-secret-3");

        var reloadedHeldBase = await context.TptBases.AsNoTracking().SingleAsync(b => b.Id == 2);
        reloadedHeldBase.BaseEmail.Should().Be("base2-held@example.com");
        reloadedHeldBase.AnonymisedAt.Should().BeNull();
    }

    [Fact]
    public async Task ExecuteEntityAsync_HandlesTpcAcrossConcreteTables_WithPerTableStepsAndAggregatedCounts()
    {
        var asOf = new DateTimeOffset(2026, 8, 1, 0, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-30);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.TpcAlphas.AddRange(
            new TpcAnonAlpha
            {
                Id = 10,
                AnchorAt = cutoff.AddDays(-5),
                Contact = "alpha-10",
                AlphaCode = "A10",
            },
            new TpcAnonAlpha
            {
                Id = 11,
                AnchorAt = cutoff.AddDays(5),
                Contact = "alpha-11-retained",
                AlphaCode = "A11",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        // Same PK value (10) in sibling TPC concrete table verifies ConcreteClrType isolation.
        context.TpcBetas.Add(
            new TpcAnonBeta
            {
                Id = 10,
                AnchorAt = cutoff.AddDays(-2),
                Contact = "beta-10",
                BetaCode = "B10",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var tpcMeta = registry.Entities.Single(e => e.EntityType == typeof(TpcAnonBase));

        var observedTypes = new List<(Type ConcreteType, int Id, string? Contact)>();
        var stepExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<TpcAnonBase, CapturingTpcStep>(
                new CapturingTpcStep(observedTypes)
            ),
        ]);

        var services = new ServiceCollection();
        services.AddSingleton(new PrefixOriginalStringFactory("tpc:"));
        using var provider = services.BuildServiceProvider();

        var store = CreateStore(context, options, stepExecutor);
        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(tpcMeta, cutoff, asOf, options, provider)
        );

        count.Strategy.Should().Be(RetentionStrategy.Anonymise);
        count.Affected.Should().Be(2);
        count.RetainedCount.Should().Be(1);
        count.BlockedCount.Should().Be(0);

        observedTypes
            .Should()
            .BeEquivalentTo([
                (typeof(TpcAnonAlpha), 10, "alpha-10"),
                (typeof(TpcAnonBeta), 10, "beta-10"),
            ]);

        var alpha10 = await context.TpcAlphas.AsNoTracking().SingleAsync(a => a.Id == 10);
        alpha10.Contact.Should().Be("tpc:alpha-10");
        alpha10.AnonymisedAt.Should().Be(asOf);

        var beta10 = await context.TpcBetas.AsNoTracking().SingleAsync(b => b.Id == 10);
        beta10.Contact.Should().Be("tpc:beta-10");
        beta10.AnonymisedAt.Should().Be(asOf);
    }

    [Fact]
    public async Task ExecuteEntityAsync_ScopesTphDiscriminatorAndAccountsForLockContentionSkippedCount()
    {
        var asOf = new DateTimeOffset(2026, 9, 1, 0, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-10);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.TphRoots.AddRange(
            new TphAnonRoot
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                Secret = "root-1",
            },
            new TphAnonRoot
            {
                Id = 2,
                AnchorAt = cutoff.AddDays(-5),
                Secret = "root-2-locked",
            },
            new TphAnonChild
            {
                Id = 3,
                AnchorAt = cutoff.AddDays(-5),
                Secret = "child-3-separate",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var rootMeta = registry.Entities.Single(e => e.EntityType == typeof(TphAnonRoot));

        // Hold an exclusive row lock on Id = 2 from a separate connection so SKIP LOCKED skips it.
        await using var lockerConn = new NpgsqlConnection(db.MigratorConnectionString);
        await lockerConn.OpenAsync();
        await using var lockerTx = await lockerConn.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                """SELECT 1 FROM "anon_tph_records" WHERE "Id" = 2 FOR UPDATE;""",
                lockerConn,
                lockerTx
            )
        )
        {
            await lockCmd.ExecuteScalarAsync();
        }

        using var provider = new ServiceCollection().BuildServiceProvider();
        var store = CreateStore(context, options);

        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(rootMeta, cutoff, asOf, options, provider)
        );

        await lockerTx.RollbackAsync();

        count.Strategy.Should().Be(RetentionStrategy.Anonymise);
        count.Affected.Should().Be(1);
        count.SkippedCount.Should().Be(1);
        count.BlockedCount.Should().Be(0);

        var rows = await context.TphRoots.AsNoTracking().OrderBy(r => r.Id).ToListAsync();
        rows[0].Secret.Should().BeNull();
        rows[0].AnonymisedAt.Should().Be(asOf);
        rows[1].Secret.Should().Be("root-2-locked");
        rows[1].AnonymisedAt.Should().BeNull();
        // Separate TPH child must be untouched when sweeping root.
        rows[2].Secret.Should().Be("child-3-separate");
        rows[2].AnonymisedAt.Should().BeNull();
    }

    [Fact]
    public async Task ExecuteEntityAsync_CoversFastPathWithSteps_StaticOnlyFactoryPath_AndEmptyPhysicalTablesFastReturn()
    {
        var asOf = new DateTimeOffset(2026, 10, 1, 12, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-7);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.BuiltInRecords.AddRange(
            new BuiltInRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-2),
                Email = "held@example.com",
                Phone = "555-1",
                DisplayName = "Held",
            },
            new BuiltInRecord
            {
                Id = 2,
                AnchorAt = cutoff.AddDays(-2),
                Email = "retire@example.com",
                Phone = "555-2",
                DisplayName = "Retire",
            }
        );

        context.StaticOnlyRecords.AddRange(
            new StaticOnlyRecord
            {
                Id = 10,
                AnchorAt = cutoff.AddDays(-3),
                Token = "orig-10",
            },
            new StaticOnlyRecord
            {
                Id = 11,
                AnchorAt = cutoff.AddDays(-3),
                Token = "orig-11",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        await InsertHoldAsync(context, _builtInEntityId, "1", tenantId: null, asOf);
        var runId = await InsertRunRowAsync(context, asOf);

        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);

        // 1. Fast path (!HasAnyFactories) WITH registered IRetentionStep<TEntity>.
        var stepOrder = new List<string>();
        var stepExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<BuiltInRecord, RecordingBuiltInStep>(
                new RecordingBuiltInStep("s1", stepOrder)
            ),
            new TypedRetentionStepExecutor<BuiltInRecord, RecordingBuiltInStep>(
                new RecordingBuiltInStep("s2", stepOrder)
            ),
        ]);

        var staticFactory = new RecordingStaticFactory();
        var services = new ServiceCollection();
        services.AddSingleton(staticFactory);
        using var provider = services.BuildServiceProvider();

        var store = CreateStore(context, options, stepExecutor);
        var builtInMeta = registry.Entities.Single(e => e.EntityType == typeof(BuiltInRecord));

        var fastPathCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(builtInMeta, cutoff, asOf, options, provider)
        );

        fastPathCount.Affected.Should().Be(1);
        fastPathCount.HeldCount.Should().Be(1);
        stepOrder.Should().Equal("s1:2:Retire", "s2:2:Retire");

        var updatedBuiltIn = await context
            .BuiltInRecords.AsNoTracking()
            .SingleAsync(r => r.Id == 2);
        updatedBuiltIn.DisplayName.Should().Be("[REDACTED]");
        updatedBuiltIn.Email.Should().BeNull();
        updatedBuiltIn.AnonymisedAt.Should().Be(asOf);

        // 2. Static-only factory path (HasAnyFactories == true, PerRowFactoryCount == 0).
        var staticMeta = registry.Entities.Single(e => e.EntityType == typeof(StaticOnlyRecord));
        var staticCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(staticMeta, cutoff, asOf, options, provider)
        );

        staticCount.Affected.Should().Be(2);
        staticFactory.Calls.Should().ContainSingle();
        var updatedStatic = await context
            .StaticOnlyRecords.AsNoTracking()
            .OrderBy(r => r.Id)
            .ToListAsync();
        updatedStatic.Select(r => r.Token).Should().Equal("static-batch-1", "static-batch-1");
        updatedStatic.Should().OnlyContain(r => r.AnonymisedAt == asOf);

        // 3. Empty PhysicalTables fast-return returns ZeroCount with Strategy = Anonymise.
        var emptyTablesMeta = builtInMeta with { PhysicalTables = [] };
        var emptyCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(emptyTablesMeta, cutoff, asOf, options, provider)
        );
        emptyCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        emptyCount.Affected.Should().Be(0);
        emptyCount.BlockedCount.Should().Be(0);
    }

    [Fact]
    public async Task ExecuteEntityAsync_DefersOnLockTimeout_AcrossSingleTableAndTptCountAndBatchPhases()
    {
        var asOf = new DateTimeOffset(2026, 11, 1, 12, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-10);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.BuiltInRecords.AddRange(
            new BuiltInRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                Email = "defer1@example.com",
                Phone = "555-0001",
                DisplayName = "Defer 1",
            },
            new BuiltInRecord
            {
                Id = 2,
                AnchorAt = cutoff.AddDays(-3),
                Email = "defer2@example.com",
                Phone = "555-0002",
                DisplayName = "Defer 2",
            }
        );
        context.TptBases.Add(
            new TptAnonBase
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-4),
                BaseEmail = "tpt-defer@example.com",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder()
            .SingleTenant()
            .BatchSize(10)
            .LockTimeout(TimeSpan.FromMilliseconds(50))
            .Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var builtInMeta = registry.Entities.Single(e => e.EntityType == typeof(BuiltInRecord));
        var tptMeta = registry.Entities.Single(e => e.EntityType == typeof(TptAnonBase));

        using var provider = new ServiceCollection().BuildServiceProvider();
        var store = CreateStore(context, options);

        var builtInWork = BuildWorkItem(builtInMeta, cutoff, asOf, options, provider);
        var tptWork = BuildWorkItem(tptMeta, cutoff, asOf, options, provider);

        // 1. Single-table non-due count phase hits 55P03 on ACCESS EXCLUSIVE target table lock.
        await using (var lockerConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await lockerConn.OpenAsync();
            await using var lockerTx = await lockerConn.BeginTransactionAsync();
            await using (
                var cmd = new NpgsqlCommand(
                    """LOCK TABLE "anon_builtin_records" IN ACCESS EXCLUSIVE MODE;""",
                    lockerConn,
                    lockerTx
                )
            )
            {
                await cmd.ExecuteNonQueryAsync();
            }

            var countDeferred = await store.ExecuteEntityAsync(
                CohortTableSchema.DefaultSchema,
                runId,
                tenantId: null,
                asOf,
                builtInWork
            );
            countDeferred.DeferredCount.Should().Be(1);
            countDeferred.Affected.Should().Be(0);

            await lockerTx.RollbackAsync();
        }

        // 2. Single-table batch Statement 2 hits 55P03 on retention_run_rows lock after Statement 1
        //    locks both due rows -> rolls back UPDATE and defers both rows.
        await using (var lockerConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await lockerConn.OpenAsync();
            await using var lockerTx = await lockerConn.BeginTransactionAsync();
            await using (
                var cmd = new NpgsqlCommand(
                    """LOCK TABLE "public"."retention_run_rows" IN ACCESS EXCLUSIVE MODE;""",
                    lockerConn,
                    lockerTx
                )
            )
            {
                await cmd.ExecuteNonQueryAsync();
            }

            var batchDeferred = await store.ExecuteEntityAsync(
                CohortTableSchema.DefaultSchema,
                runId,
                tenantId: null,
                asOf,
                builtInWork
            );
            batchDeferred.DeferredCount.Should().Be(1);
            batchDeferred.Affected.Should().Be(0);

            await lockerTx.RollbackAsync();
        }

        var builtInRows = await context
            .BuiltInRecords.AsNoTracking()
            .OrderBy(r => r.Id)
            .ToListAsync();
        builtInRows.Should().OnlyContain(r => r.AnonymisedAt == null && r.Email != null);

        // 3. TPT non-due count phase hits 55P03 on ACCESS EXCLUSIVE base table lock.
        await using (var lockerConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await lockerConn.OpenAsync();
            await using var lockerTx = await lockerConn.BeginTransactionAsync();
            await using (
                var cmd = new NpgsqlCommand(
                    """LOCK TABLE "anon_tpt_bases" IN ACCESS EXCLUSIVE MODE;""",
                    lockerConn,
                    lockerTx
                )
            )
            {
                await cmd.ExecuteNonQueryAsync();
            }

            var tptCountDeferred = await store.ExecuteEntityAsync(
                CohortTableSchema.DefaultSchema,
                runId,
                tenantId: null,
                asOf,
                tptWork
            );
            tptCountDeferred.DeferredCount.Should().Be(1);
            tptCountDeferred.Affected.Should().Be(0);

            await lockerTx.RollbackAsync();
        }

        // 4. TPT batch Statement 2 hits 55P03 on retention_run_rows lock after Statement 1 locks
        //    the due TPT row -> rolls back UPDATE and defers the row.
        await using (var lockerConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await lockerConn.OpenAsync();
            await using var lockerTx = await lockerConn.BeginTransactionAsync();
            await using (
                var cmd = new NpgsqlCommand(
                    """LOCK TABLE "public"."retention_run_rows" IN ACCESS EXCLUSIVE MODE;""",
                    lockerConn,
                    lockerTx
                )
            )
            {
                await cmd.ExecuteNonQueryAsync();
            }

            var tptBatchDeferred = await store.ExecuteEntityAsync(
                CohortTableSchema.DefaultSchema,
                runId,
                tenantId: null,
                asOf,
                tptWork
            );
            tptBatchDeferred.DeferredCount.Should().Be(1);
            tptBatchDeferred.Affected.Should().Be(0);

            await lockerTx.RollbackAsync();
        }

        var tptRow = await context.TptBases.AsNoTracking().SingleAsync(r => r.Id == 1);
        tptRow.AnonymisedAt.Should().BeNull();
        tptRow.BaseEmail.Should().Be("tpt-defer@example.com");
    }

    [Fact]
    public async Task ExecuteEntityAsync_InCallerTransaction_PreservesTransactionOnLockTimeout_AndRethrowsSerializationFailure()
    {
        var asOf = new DateTimeOffset(2026, 11, 2, 12, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-10);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.BuiltInRecords.AddRange(
            new BuiltInRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                Email = "tx1@example.com",
                Phone = "555-1001",
                DisplayName = "Tx 1",
            },
            new BuiltInRecord
            {
                Id = 2,
                AnchorAt = cutoff.AddDays(-3),
                Email = "tx2@example.com",
                Phone = "555-1002",
                DisplayName = "Tx 2",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder()
            .SingleTenant()
            .BatchSize(10)
            .LockTimeout(TimeSpan.FromMilliseconds(50))
            .Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var builtInMeta = registry.Entities.Single(e => e.EntityType == typeof(BuiltInRecord));

        using var provider = new ServiceCollection().BuildServiceProvider();
        var store = CreateStore(context, options);

        var workItem = BuildWorkItem(builtInMeta, cutoff, asOf, options, provider);

        // 1. Inside a caller-owned transaction, a 55P03 lock timeout rolls back only the Cohort
        //    savepoint, defers the batch, and leaves the caller transaction healthy to commit.
        await using (var callerTx = await context.Database.BeginTransactionAsync())
        {
            await using (var lockerConn = new NpgsqlConnection(db.MigratorConnectionString))
            {
                await lockerConn.OpenAsync();
                await using var lockerTx = await lockerConn.BeginTransactionAsync();
                await using (
                    var cmd = new NpgsqlCommand(
                        """LOCK TABLE "public"."retention_run_rows" IN ACCESS EXCLUSIVE MODE;""",
                        lockerConn,
                        lockerTx
                    )
                )
                {
                    await cmd.ExecuteNonQueryAsync();
                }

                var deferred = await store.ExecuteEntityAsync(
                    CohortTableSchema.DefaultSchema,
                    runId,
                    tenantId: null,
                    asOf,
                    workItem
                );
                deferred.DeferredCount.Should().Be(1);
                deferred.Affected.Should().Be(0);

                await lockerTx.RollbackAsync();
            }

            // Caller transaction must still accept queries and commit cleanly.
            var remaining = await context.BuiltInRecords.AsNoTracking().CountAsync();
            remaining.Should().Be(2);
            await callerTx.CommitAsync();
        }

        // 2. A 40001 serialization failure defers under an owned transaction, but rethrows under
        //    a caller-owned transaction because the caller must retry the whole transaction.
        await context.Database.ExecuteSqlRawAsync(
            """
            CREATE OR REPLACE FUNCTION raise_serialization_failure_for_test()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                RAISE EXCEPTION 'simulated serialization failure' USING ERRCODE = '40001';
            END;
            $$;

            CREATE TRIGGER trg_raise_40001
                BEFORE UPDATE ON "anon_builtin_records"
                FOR EACH ROW
                EXECUTE FUNCTION raise_serialization_failure_for_test();
            """
        );

        var ownedDeferred = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            workItem
        );
        ownedDeferred.DeferredCount.Should().Be(1);
        ownedDeferred.Affected.Should().Be(0);

        await using (var callerTx = await context.Database.BeginTransactionAsync())
        {
            var act = async () =>
                await store.ExecuteEntityAsync(
                    CohortTableSchema.DefaultSchema,
                    runId,
                    tenantId: null,
                    asOf,
                    workItem
                );

            var ex = await act.Should().ThrowAsync<PostgresException>();
            ex.Which.SqlState.Should().Be(PostgresErrorCodes.SerializationFailure);

            await callerTx.RollbackAsync();
        }
    }

    [Fact]
    public async Task ExecuteEntityAsync_PerRowWithOriginalValue_CoercesPostgresTemporalTypes_AndDateOnlyStampUsesBusinessTimeZone()
    {
        // 2026-06-01T23:30:00Z is 2026-06-02 00:30 in Europe/London (BST).
        var asOf = new DateTimeOffset(2026, 6, 1, 23, 30, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-30);
        var originalSeenAt = new DateTimeOffset(2025, 3, 14, 15, 20, 0, TimeSpan.Zero);
        var originalConvertedAt = new DateTimeOffset(2024, 11, 5, 9, 45, 0, TimeSpan.Zero);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.TemporalRecords.Add(
            new TemporalRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                LastSeenAt = originalSeenAt,
                ConvertedSeenAt = new WrappedTimestamp(originalConvertedAt),
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder()
            .SingleTenant()
            .BatchSize(10)
            .TimeZone("Europe/London")
            .Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entityMeta = registry.Entities.Single(e => e.EntityType == typeof(TemporalRecord));

        var dtoFactory = new TruncateDateTimeOffsetToYearFactory();
        var wrappedFactory = new TruncateWrappedTimestampToYearFactory();

        var services = new ServiceCollection();
        services.AddSingleton(dtoFactory);
        services.AddSingleton(wrappedFactory);
        using var provider = services.BuildServiceProvider();

        var store = CreateStore(context, options);
        var workItem = BuildWorkItem(
            entityMeta,
            cutoff,
            asOf,
            options,
            provider,
            cutoffDate: new DateOnly(2026, 5, 3)
        );

        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            workItem
        );

        count.Affected.Should().Be(1);

        dtoFactory.ObservedOriginalValues.Should().ContainSingle();
        dtoFactory.ObservedOriginalValues[0].Should().BeOfType<DateTimeOffset>();
        dtoFactory.ObservedOriginalValues[0].Should().Be(originalSeenAt);

        wrappedFactory.ObservedOriginalValues.Should().ContainSingle();
        wrappedFactory
            .ObservedOriginalValues[0]
            .Should()
            .Be(new WrappedTimestamp(originalConvertedAt));

        var updated = await context.TemporalRecords.AsNoTracking().SingleAsync(r => r.Id == 1);
        updated.LastSeenAt.Should().Be(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        updated
            .ConvertedSeenAt.Should()
            .Be(new WrappedTimestamp(new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero)));
        updated.AnonymisedOn.Should().Be(new DateOnly(2026, 6, 2));
    }

    [Fact]
    public void Constructor_WithInvalidTimeZone_DoesNotThrow()
    {
        var options = new CohortOptionsBuilder()
            .SingleTenant()
            .TimeZone("Not/A_Real_TimeZone")
            .Build();
        using var context = CreateDbContext("Host=localhost;Database=unused");

        var act = () => CreateStore(context, options);

        act.Should().NotThrow();
    }

    [Fact]
    public async Task ExecuteEntityAsync_WithNonUtcAsOf_SucceedsAcrossFastPathFactoryPathAndTpt()
    {
        var nonUtcAsOf = new DateTimeOffset(2026, 5, 1, 14, 0, 0, TimeSpan.FromHours(2));
        var expectedUtc = nonUtcAsOf.ToUniversalTime();
        var cutoff = expectedUtc.AddDays(-30);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.BuiltInRecords.Add(
            new BuiltInRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-1),
                Email = "fast@example.com",
                Phone = "555-0100",
                DisplayName = "Fast",
            }
        );
        context.StaticOnlyRecords.Add(
            new StaticOnlyRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-1),
                Token = "orig-token",
            }
        );
        context.TptBases.Add(
            new TptAnonBase
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-1),
                BaseEmail = "tpt@example.com",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, expectedUtc);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);

        var services = new ServiceCollection();
        services.AddSingleton(new RecordingStaticFactory());
        using var provider = services.BuildServiceProvider();
        var store = CreateStore(context, options);

        var builtInMeta = registry.Entities.Single(e => e.EntityType == typeof(BuiltInRecord));
        var builtInCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            nonUtcAsOf,
            BuildWorkItem(builtInMeta, cutoff, nonUtcAsOf, options, provider)
        );
        builtInCount.Affected.Should().Be(1);

        var factoryMeta = registry.Entities.Single(e => e.EntityType == typeof(StaticOnlyRecord));
        var factoryCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            nonUtcAsOf,
            BuildWorkItem(factoryMeta, cutoff, nonUtcAsOf, options, provider)
        );
        factoryCount.Affected.Should().Be(1);

        var tptMeta = registry.Entities.Single(e => e.EntityType == typeof(TptAnonBase));
        var tptCount = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            nonUtcAsOf,
            BuildWorkItem(tptMeta, cutoff, nonUtcAsOf, options, provider)
        );
        tptCount.Affected.Should().Be(1);

        var builtInRow = await context.BuiltInRecords.AsNoTracking().SingleAsync(r => r.Id == 1);
        builtInRow.Email.Should().BeNull();
        builtInRow.AnonymisedAt.Should().Be(expectedUtc);

        var factoryRow = await context.StaticOnlyRecords.AsNoTracking().SingleAsync(r => r.Id == 1);
        factoryRow.Token.Should().Be("static-batch-1");
        factoryRow.AnonymisedAt.Should().Be(expectedUtc);

        var tptRow = await context.TptBases.AsNoTracking().SingleAsync(r => r.Id == 1);
        tptRow.BaseEmail.Should().BeNull();
        tptRow.AnonymisedAt.Should().Be(expectedUtc);
    }

    [Fact]
    public async Task ExecuteEntityAsync_BeforeUpdateTriggerReturningNull_ExcludesSuppressedRows_AcrossSingleTableFactoryAndMultiTableTpt()
    {
        var asOf = new DateTimeOffset(2026, 12, 1, 10, 0, 0, TimeSpan.FromHours(2));
        var cutoff = asOf.ToUniversalTime().AddDays(-30);
        var tenantId = Guid.Parse("22222222-2222-2222-2222-222222222222");

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        // 1. SingleTable factory path with BEFORE UPDATE trigger returning NULL for Id = 1.
        context.FactoryRecords.AddRange(
            new FactoryRecord
            {
                Id = 1,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-5),
                BatchToken = "keep-token-1",
                PerRowAlias = "keep-alias-1",
                WrappedSecret = new SecretCode("KEEP-1"),
                OptionalScore = 10,
                HookTarget = "keep-1",
                Version = 1,
            },
            new FactoryRecord
            {
                Id = 2,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-5),
                BatchToken = "orig-token-2",
                PerRowAlias = "orig-alias-2",
                WrappedSecret = new SecretCode("RETIRE-2"),
                OptionalScore = 20,
                HookTarget = "orig-2",
                Version = 1,
            }
        );

        // 2. Multi-table TPT path (TptAnonExcludedChild updates BOTH anon_tpt_bases and
        //    anon_tpt_children) with BEFORE UPDATE trigger returning NULL on the SECOND updated
        //    table (anon_tpt_children) for Id = 10.
        context.TptExcludedChildren.AddRange(
            new TptAnonExcludedChild
            {
                Id = 10,
                AnchorAt = cutoff.AddDays(-5),
                BaseEmail = "suppressed10@example.com",
                ChildSecret = "suppressed-secret-10",
            },
            new TptAnonExcludedChild
            {
                Id = 11,
                AnchorAt = cutoff.AddDays(-5),
                BaseEmail = "confirmed11@example.com",
                ChildSecret = "confirmed-secret-11",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        await context.Database.ExecuteSqlRawAsync(
            """
            CREATE OR REPLACE FUNCTION suppress_factory_id_1()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF OLD."Id" = 1 THEN
                    RETURN NULL;
                END IF;
                RETURN NEW;
            END;
            $$;

            CREATE TRIGGER trg_suppress_factory_id_1
                BEFORE UPDATE ON "anon_factory_records"
                FOR EACH ROW
                EXECUTE FUNCTION suppress_factory_id_1();

            CREATE OR REPLACE FUNCTION suppress_tpt_child_id_10()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF OLD."Id" = 10 THEN
                    RETURN NULL;
                END IF;
                RETURN NEW;
            END;
            $$;

            CREATE TRIGGER trg_suppress_tpt_child_id_10
                BEFORE UPDATE ON "anon_tpt_children"
                FOR EACH ROW
                EXECUTE FUNCTION suppress_tpt_child_id_10();
            """
        );

        var runId = await InsertRunRowAsync(context, asOf.ToUniversalTime());
        var options = new CohortOptionsBuilder()
            .MultiTenant(nameof(FactoryRecord.TenantId))
            .BatchSize(10)
            .Build();
        var singleTenantOptions = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();

        var services = new ServiceCollection();
        services.AddSingleton(new RecordingStaticFactory());
        services.AddSingleton(new RecordingPerRowFactory());
        services.AddSingleton(new RecordingOriginalValueFactory());
        services.AddSingleton(new AlwaysNullIntFactory());
        services.AddSingleton(new PrefixOriginalStringFactory("anon:"));
        using var provider = services.BuildServiceProvider();

        var observedFactorySteps =
            new List<(int Id, string Alias, DateTimeOffset? AnonAt, TimeSpan AsOfOffset)>();
        var observedTptChildSteps =
            new List<(int Id, string? Email, string Secret, DateTimeOffset? AnonAt)>();
        var stepExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<FactoryRecord, CapturingFactoryStep>(
                new CapturingFactoryStep(observedFactorySteps)
            ),
            new TypedRetentionStepExecutor<TptAnonExcludedChild, CapturingTptChildStep>(
                new CapturingTptChildStep(observedTptChildSteps)
            ),
        ]);

        // Run SingleTable factory path.
        var mtRegistry = EfRetentionRegistry.Build(context.Model, options);
        var factoryMeta = mtRegistry.Entities.Single(e => e.EntityType == typeof(FactoryRecord));
        var mtStore = CreateStore(context, options, stepExecutor);
        var factoryCount = await mtStore.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId,
            asOf,
            BuildWorkItem(factoryMeta, cutoff, asOf, options, provider, tenantId)
        );

        factoryCount.Affected.Should().Be(1);
        (await ReadLoggedRecordKeysAsync(context, runId, _factoryEntityId)).Should().Equal("2");
        observedFactorySteps.Should().ContainSingle();
        observedFactorySteps[0].Should().Be((2, "orig-alias-2", null, TimeSpan.FromHours(2)));

        var factoryRows = await context
            .FactoryRecords.AsNoTracking()
            .OrderBy(r => r.Id)
            .ToListAsync();
        factoryRows[0].PerRowAlias.Should().Be("keep-alias-1");
        factoryRows[0].AnonymisedAt.Should().BeNull();
        factoryRows[1].PerRowAlias.Should().StartWith("per-row-");
        factoryRows[1].AnonymisedAt.Should().Be(asOf.ToUniversalTime());

        // Run multi-table TPT path.
        var stRegistry = EfRetentionRegistry.Build(context.Model, singleTenantOptions);
        var tptChildMeta = stRegistry.Entities.Single(e =>
            e.EntityType == typeof(TptAnonExcludedChild)
        );
        var stStore = CreateStore(context, singleTenantOptions, stepExecutor);
        var tptCount = await stStore.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(tptChildMeta, cutoff, asOf, singleTenantOptions, provider)
        );

        tptCount.Affected.Should().Be(1);
        (await ReadLoggedRecordKeysAsync(context, runId, tptChildMeta.EntityId))
            .Should()
            .Equal("11");
        observedTptChildSteps.Should().ContainSingle();
        observedTptChildSteps[0]
            .Should()
            .Be((11, "confirmed11@example.com", "confirmed-secret-11", null));

        // Suppressed TPT row (Id = 10) must be untouched on BOTH anon_tpt_bases (marker table)
        // AND anon_tpt_children (second updated table) — zero partial-table commits.
        var tptChildren = await context
            .TptExcludedChildren.AsNoTracking()
            .OrderBy(r => r.Id)
            .ToListAsync();
        tptChildren[0].Id.Should().Be(10);
        tptChildren[0].BaseEmail.Should().Be("suppressed10@example.com");
        tptChildren[0].AnonymisedAt.Should().BeNull();
        tptChildren[0].ChildSecret.Should().Be("suppressed-secret-10");

        tptChildren[1].Id.Should().Be(11);
        tptChildren[1].BaseEmail.Should().BeNull();
        tptChildren[1].AnonymisedAt.Should().Be(asOf.ToUniversalTime());
        tptChildren[1].ChildSecret.Should().Be("anon:confirmed-secret-11");
    }

    [Fact]
    public async Task ExecuteEntityAsync_HookOverriddenFactories_AreNeverInvoked_AcrossStaticPerRowAndOriginalValueModes()
    {
        var asOf = new DateTimeOffset(2026, 12, 5, 12, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-14);
        var tenantId = Guid.Parse("33333333-3333-3333-3333-333333333333");

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.FactoryRecords.AddRange(
            new FactoryRecord
            {
                Id = 1,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-5),
                BatchToken = "orig-1",
                PerRowAlias = "orig-alias-1",
                WrappedSecret = new SecretCode("ORIG-1"),
                OptionalScore = 10,
                HookTarget = "orig-hook-1",
                Version = 1,
            },
            new FactoryRecord
            {
                Id = 2,
                TenantId = tenantId,
                AnchorAt = cutoff.AddDays(-3),
                BatchToken = "orig-2",
                PerRowAlias = "orig-alias-2",
                WrappedSecret = new SecretCode("ORIG-2"),
                OptionalScore = 20,
                HookTarget = "orig-hook-2",
                Version = 1,
            }
        );
        context.TptExcludedChildren.Add(
            new TptAnonExcludedChild
            {
                Id = 100,
                AnchorAt = cutoff.AddDays(-5),
                BaseEmail = "tpt-hook@example.com",
                ChildSecret = "orig-tpt-secret",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var mtOptions = new CohortOptionsBuilder()
            .MultiTenant(nameof(FactoryRecord.TenantId))
            .BatchSize(10)
            .Build();
        var stOptions = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();

        var staticFactory = new RecordingStaticFactory();
        var perRowFactory = new RecordingPerRowFactory();
        var originalValueFactory = new RecordingOriginalValueFactory();
        var nullScoreFactory = new AlwaysNullIntFactory();
        var tptChildFactory = new CountingPrefixOriginalStringFactory("anon:");

        var services = new ServiceCollection();
        services.AddSingleton(staticFactory);
        services.AddSingleton(perRowFactory);
        services.AddSingleton(originalValueFactory);
        services.AddSingleton(nullScoreFactory);
        services.AddSingleton<PrefixOriginalStringFactory>(tptChildFactory);
        using var provider = services.BuildServiceProvider();

        var resolvedFactories = new Dictionary<Type, IAnonymiseValueFactory>
        {
            [typeof(RecordingStaticFactory)] = staticFactory,
            [typeof(RecordingPerRowFactory)] = perRowFactory,
            [typeof(RecordingOriginalValueFactory)] = originalValueFactory,
            [typeof(AlwaysNullIntFactory)] = nullScoreFactory,
            [typeof(PrefixOriginalStringFactory)] = tptChildFactory,
        };

        // SingleTable: hook overrides Static (BatchToken), PerRow (PerRowAlias), and
        // PerRowWithOriginalValue (WrappedSecret), leaving OptionalScore non-overridden.
        var mtRegistry = EfRetentionRegistry.Build(context.Model, mtOptions);
        var factoryMeta = mtRegistry.Entities.Single(e => e.EntityType == typeof(FactoryRecord));
        var mtStore = CreateStore(context, mtOptions);

        var count = await mtStore.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId,
            asOf,
            new AnonymiseEntityWorkItem(
                factoryMeta,
                cutoff,
                DateOnly.FromDateTime(cutoff.UtcDateTime),
                nameof(FactoryRecord.AnonymisedAt),
                [
                    new ColumnAssignment.Set(nameof(FactoryRecord.BatchToken), "hook-static"),
                    new ColumnAssignment.Set(nameof(FactoryRecord.PerRowAlias), "hook-perrow"),
                    new ColumnAssignment.Set(
                        nameof(FactoryRecord.WrappedSecret),
                        new SecretCode("HOOK-ORIG")
                    ),
                ],
                TimeZoneInfo.Utc,
                resolvedFactories
            )
        );

        count.Affected.Should().Be(2);
        staticFactory.Calls.Should().BeEmpty();
        perRowFactory.Calls.Should().BeEmpty();
        originalValueFactory.Calls.Should().BeEmpty();
        nullScoreFactory.CallCount.Should().Be(2);

        var factoryRows = await context
            .FactoryRecords.AsNoTracking()
            .OrderBy(r => r.Id)
            .ToListAsync();
        factoryRows
            .Should()
            .OnlyContain(r =>
                r.BatchToken == "hook-static"
                && r.PerRowAlias == "hook-perrow"
                && r.WrappedSecret == new SecretCode("HOOK-ORIG")
                && r.OptionalScore == null
                && r.AnonymisedAt == asOf
            );

        // TPT: hook overrides PerRowWithOriginalValue (ChildSecret) -> factory is never invoked.
        var stRegistry = EfRetentionRegistry.Build(context.Model, stOptions);
        var tptChildMeta = stRegistry.Entities.Single(e =>
            e.EntityType == typeof(TptAnonExcludedChild)
        );
        var stStore = CreateStore(context, stOptions);

        var tptCount = await stStore.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            new AnonymiseEntityWorkItem(
                tptChildMeta,
                cutoff,
                DateOnly.FromDateTime(cutoff.UtcDateTime),
                nameof(TptAnonBase.AnonymisedAt),
                [new ColumnAssignment.Set(nameof(TptAnonExcludedChild.ChildSecret), "hook-tpt")],
                TimeZoneInfo.Utc,
                resolvedFactories
            )
        );

        tptCount.Affected.Should().Be(1);
        tptChildFactory.CallCount.Should().Be(0);

        var tptRow = await context.TptExcludedChildren.AsNoTracking().SingleAsync(r => r.Id == 100);
        tptRow.BaseEmail.Should().BeNull();
        tptRow.ChildSecret.Should().Be("hook-tpt");
        tptRow.AnonymisedAt.Should().Be(asOf);
    }

    [Fact]
    public async Task ExecuteEntityAsync_FactoryReturningNullForArrayAndPrecisionQualifiedColumns_SucceedsEndToEnd()
    {
        var asOf = new DateTimeOffset(2026, 12, 10, 8, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-30);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);

        context.NullableTypedColumnsRecords.Add(
            new NullableTypedColumnsRecord
            {
                Id = 1,
                AnchorAt = cutoff.AddDays(-5),
                Tags = ["alpha", "beta"],
                ShortCode = "ABC-123",
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(10).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entityMeta = registry.Entities.Single(e =>
            e.EntityType == typeof(NullableTypedColumnsRecord)
        );

        var nullFactory = new AlwaysNullIntFactory();
        var store = CreateStore(context, options);

        // Missing pre-resolved factory throws InvalidOperationException instead of falling back.
        var missingFactoryAct = () =>
            store.ExecuteEntityAsync(
                CohortTableSchema.DefaultSchema,
                runId,
                tenantId: null,
                asOf,
                new AnonymiseEntityWorkItem(
                    entityMeta,
                    cutoff,
                    DateOnly.FromDateTime(cutoff.UtcDateTime),
                    nameof(NullableTypedColumnsRecord.AnonymisedAt),
                    [],
                    TimeZoneInfo.Utc,
                    new Dictionary<Type, IAnonymiseValueFactory>()
                )
            );
        await missingFactoryAct.Should().ThrowAsync<InvalidOperationException>();

        // Also exercises pre-resolved ResolvedFactories on AnonymiseEntityWorkItem.
        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            new AnonymiseEntityWorkItem(
                entityMeta,
                cutoff,
                DateOnly.FromDateTime(cutoff.UtcDateTime),
                nameof(NullableTypedColumnsRecord.AnonymisedAt),
                [],
                TimeZoneInfo.Utc,
                new Dictionary<Type, IAnonymiseValueFactory>
                {
                    [typeof(AlwaysNullIntFactory)] = nullFactory,
                }
            )
        );

        count.Affected.Should().Be(1);
        nullFactory.CallCount.Should().Be(2);

        var updated = await context
            .NullableTypedColumnsRecords.AsNoTracking()
            .SingleAsync(r => r.Id == 1);
        updated.Tags.Should().BeNull();
        updated.ShortCode.Should().BeNull();
        updated.AnonymisedAt.Should().Be(asOf);
    }

    [Fact]
    public async Task ExecuteEntityAsync_TptWithNoPerRowFactories_KeepsConfiguredBatchSizeAndChunksLargeCompositePkUpdates()
    {
        var asOf = new DateTimeOffset(2026, 12, 20, 12, 0, 0, TimeSpan.Zero);
        var cutoff = asOf.AddDays(-30);

        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await InitializeDatabaseAsync(context);
        await InstallRejectHistoryRewriteTriggerAsync(
            context,
            "anon_tpt_comp_bases",
            "anonymised_at"
        );

        // 4-column composite PK + 1 record_key = 5 parameters per row in VALUES.
        // 6,005 rows exceeds MaxParametersPerValuesMutationStatement (30,000), so:
        // - With batchSizeOverride == null (BatchSize = 12,000), all 6,005 rows lock in 1 batch
        //   (RecordingStaticFactory called once, NOT twice as when batch size shrank to 6,000).
        // - UpdateTptTableByPrimaryKeyValuesAsync chunks the VALUES update into 2 statements.
        const int rowCount = 6005;
        await context.Database.ExecuteSqlRawAsync(
            """
            INSERT INTO "anon_tpt_comp_bases" ("Key1", "Key2", "Key3", "Key4", "AnchorAt", "StaticToken")
            SELECT g, g, g, g, TIMESTAMPTZ '2026-10-01T00:00:00Z', 'orig'
            FROM generate_series(1, 6005) AS g;
            """
        );

        var runId = await InsertRunRowAsync(context, asOf);
        var options = new CohortOptionsBuilder().SingleTenant().BatchSize(12000).Build();
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entityMeta = registry.Entities.Single(e => e.EntityType == typeof(TptCompositePkBase));

        var staticFactory = new RecordingStaticFactory();
        var services = new ServiceCollection();
        services.AddSingleton(staticFactory);
        using var provider = services.BuildServiceProvider();

        var store = CreateStore(context, options);
        var count = await store.ExecuteEntityAsync(
            CohortTableSchema.DefaultSchema,
            runId,
            tenantId: null,
            asOf,
            BuildWorkItem(entityMeta, cutoff, asOf, options, provider)
        );

        count.Affected.Should().Be(rowCount);
        staticFactory.Calls.Should().ContainSingle();
        (await ReadStatementTriggerCountAsync(context, "anon_tpt_comp_bases")).Should().Be(2);

        var remainingNulls = await context
            .TptCompositeBases.AsNoTracking()
            .CountAsync(r => r.AnonymisedAt == null || r.StaticToken != "static-batch-1");
        remainingNulls.Should().Be(0);
    }

    private static AnonymiseEntityWorkItem BuildWorkItem(
        RetainedEntityMetadata entity,
        DateTimeOffset cutoffUtc,
        DateTimeOffset asOf,
        CohortOptions options,
        IServiceProvider serviceProvider,
        Guid? scopedTenantId = null,
        DateOnly? cutoffDate = null
    )
    {
        var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);
        var failures = new List<string>();
        var built = AnonymiseWorkItemBuilder.TryBuild(
            entity,
            cutoffUtc,
            cutoffDate ?? DateOnly.FromDateTime(cutoffUtc.UtcDateTime),
            scopedTenantId,
            asOf,
            timeZone,
            options,
            new ServiceProviderAnonymiseValueFactoryResolver(serviceProvider),
            failures,
            out var workItem
        );
        built.Should().BeTrue(string.Join("; ", failures));
        return workItem!;
    }

    private static PostgresAnonymiseBatchStore CreateStore(
        AnonymiseStoreTestDbContext context,
        CohortOptions options,
        RetentionStepBatchExecutor? stepExecutor = null
    ) =>
        new(
            new FakeDbContextAccessor(context),
            options,
            new HoldSqlContract(),
            stepExecutor ?? new RetentionStepBatchExecutor([])
        );

    private sealed class FakeDbContextAccessor(DbContext context) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => context;

        public IDbContextOptions? GetDbContextOptions() => null;
    }

    private static AnonymiseStoreTestDbContext CreateDbContext(string connectionString)
    {
        var builder = new DbContextOptionsBuilder<AnonymiseStoreTestDbContext>();
        builder.UseNpgsql(connectionString);
        return new AnonymiseStoreTestDbContext(builder.Options);
    }

    private static async Task InitializeDatabaseAsync(AnonymiseStoreTestDbContext context)
    {
        await context.Database.EnsureCreatedAsync();
        await using var conn = new NpgsqlConnection(context.Database.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CohortHoldGuardSql.BuildCreateHoldGuardFunctionsSql(CohortTableSchema.DefaultSchema),
            conn
        );
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task InstallRejectHistoryRewriteTriggerAsync(
        AnonymiseStoreTestDbContext context,
        string tableName,
        string anonymisedAtColumn
    )
    {
        var sql = $"""
            CREATE TABLE IF NOT EXISTS "anon_update_statement_log" (
                table_name text NOT NULL
            );

            CREATE OR REPLACE FUNCTION reject_history_rewrite_{tableName}()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF OLD."{anonymisedAtColumn}" IS NOT NULL THEN
                    RAISE EXCEPTION 'reject_history_rewrite: row already anonymised in {tableName}';
                END IF;
                RETURN NEW;
            END;
            $$;

            CREATE OR REPLACE FUNCTION log_update_statement_{tableName}()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                INSERT INTO "anon_update_statement_log" (table_name) VALUES ('{tableName}');
                RETURN NULL;
            END;
            $$;

            DROP TRIGGER IF EXISTS trg_reject_history_rewrite ON "{tableName}";
            CREATE TRIGGER trg_reject_history_rewrite
                BEFORE UPDATE ON "{tableName}"
                FOR EACH ROW
                EXECUTE FUNCTION reject_history_rewrite_{tableName}();

            DROP TRIGGER IF EXISTS trg_log_update_statement ON "{tableName}";
            CREATE TRIGGER trg_log_update_statement
                AFTER UPDATE ON "{tableName}"
                FOR EACH STATEMENT
                EXECUTE FUNCTION log_update_statement_{tableName}();
            """;

        await context.Database.ExecuteSqlRawAsync(sql);
    }

    private static async Task<long> ReadStatementTriggerCountAsync(
        AnonymiseStoreTestDbContext context,
        string tableName
    )
    {
        await using var conn = new NpgsqlConnection(context.Database.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """SELECT COUNT(*)::bigint FROM "anon_update_statement_log" WHERE table_name = @t;""",
            conn
        );
        cmd.Parameters.AddWithValue("t", tableName);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<Guid> InsertRunRowAsync(
        AnonymiseStoreTestDbContext context,
        DateTimeOffset startedAt
    )
    {
        var runId = Guid.NewGuid();
        await using var conn = new NpgsqlConnection(context.Database.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO "public"."retention_runs" (run_id, tenant_id, run_kind, status, started_at)
            VALUES (@runId, NULL, 'sweep', 'running', @startedAt);
            """,
            conn
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("startedAt", startedAt);
        await cmd.ExecuteNonQueryAsync();
        return runId;
    }

    private static async Task InsertHoldAsync(
        AnonymiseStoreTestDbContext context,
        Guid entityId,
        string recordKey,
        Guid? tenantId,
        DateTimeOffset createdAt
    )
    {
        await using var conn = new NpgsqlConnection(context.Database.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO "public"."retention_holds" (hold_id, entity_id, record_key, tenant_id, reason, created_at)
            VALUES (@holdId, @entityId, @recordKey, @tenantId, 'legal hold', @createdAt);
            """,
            conn
        );
        cmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
        cmd.Parameters.AddWithValue("entityId", entityId);
        cmd.Parameters.AddWithValue("recordKey", recordKey);
        cmd.Parameters.AddWithValue("tenantId", (object?)tenantId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("createdAt", createdAt);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<List<string>> ReadLoggedRecordKeysAsync(
        AnonymiseStoreTestDbContext context,
        Guid runId,
        Guid entityId
    )
    {
        var keys = new List<string>();
        await using var conn = new NpgsqlConnection(context.Database.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT record_key
            FROM "public"."retention_run_rows"
            WHERE run_id = @runId AND entity_id = @entityId
            ORDER BY record_key;
            """,
            conn
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("entityId", entityId);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            keys.Add(reader.GetString(0));
        }

        return keys;
    }

    private readonly record struct SecretCode(string Value);

    private readonly record struct WrappedTimestamp(DateTimeOffset Value);

    private sealed class TruncateDateTimeOffsetToYearFactory : IAnonymiseValueFactory
    {
        public List<object?> ObservedOriginalValues { get; } = [];

        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context)
        {
            ObservedOriginalValues.Add(context.OriginalValue);
            var dto = (DateTimeOffset)context.OriginalValue!;
            return new DateTimeOffset(dto.Year, 1, 1, 0, 0, 0, TimeSpan.Zero);
        }
    }

    private sealed class TruncateWrappedTimestampToYearFactory : IAnonymiseValueFactory
    {
        public List<object?> ObservedOriginalValues { get; } = [];

        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context)
        {
            ObservedOriginalValues.Add(context.OriginalValue);
            var wrapped = (WrappedTimestamp)context.OriginalValue!;
            return new WrappedTimestamp(
                new DateTimeOffset(wrapped.Value.Year, 1, 1, 0, 0, 0, TimeSpan.Zero)
            );
        }
    }

    private sealed class RecordingStaticFactory : IAnonymiseValueFactory
    {
        private int _counter;

        public List<AnonymiseValueContext> Calls { get; } = [];

        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context)
        {
            Calls.Add(context);
            _counter++;
            return string.Create(CultureInfo.InvariantCulture, $"static-batch-{_counter}");
        }
    }

    private sealed class RecordingPerRowFactory : IAnonymiseValueFactory
    {
        private int _counter;

        public List<AnonymiseValueContext> Calls { get; } = [];

        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context)
        {
            Calls.Add(context);
            _counter++;
            return string.Create(CultureInfo.InvariantCulture, $"per-row-{_counter}");
        }
    }

    private sealed class RecordingOriginalValueFactory : IAnonymiseValueFactory
    {
        public List<AnonymiseValueContext> Calls { get; } = [];

        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context)
        {
            Calls.Add(context);
            return context.OriginalValue is SecretCode code
                ? new SecretCode($"masked:{code.Value}")
                : new SecretCode("masked:<null>");
        }
    }

    private sealed class AlwaysNullIntFactory : IAnonymiseValueFactory
    {
        public int CallCount { get; private set; }

        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context)
        {
            CallCount++;
            return null;
        }
    }

    private class PrefixOriginalStringFactory(string prefix) : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public virtual object? Create(AnonymiseValueContext context) =>
            $"{prefix}{context.OriginalValue}";
    }

    private sealed class CountingPrefixOriginalStringFactory(string prefix)
        : PrefixOriginalStringFactory(prefix)
    {
        public int CallCount { get; private set; }

        public override object? Create(AnonymiseValueContext context)
        {
            CallCount++;
            return base.Create(context);
        }
    }

    private sealed class CapturingTptStep(
        AnonymiseStoreTestDbContext dbContext,
        List<(int Id, string? Email, DateTimeOffset? AnonAt, RetentionStrategy Strategy)> observed,
        List<(int Id, string? Email, DateTimeOffset? AnonAt)> observedDb
    ) : IRetentionStep<TptAnonBase>
    {
        public async Task ExecuteAsync(
            TptAnonBase row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((row.Id, row.BaseEmail, row.AnonymisedAt, context.Strategy));
            var dbRow = await dbContext
                .TptBases.AsNoTracking()
                .SingleAsync(b => b.Id == row.Id, cancellationToken);
            observedDb.Add((dbRow.Id, dbRow.BaseEmail, dbRow.AnonymisedAt));
        }
    }

    private sealed class CapturingFactoryStep(
        List<(int Id, string Alias, DateTimeOffset? AnonAt, TimeSpan AsOfOffset)> observed
    ) : IRetentionStep<FactoryRecord>
    {
        public Task ExecuteAsync(
            FactoryRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((row.Id, row.PerRowAlias, row.AnonymisedAt, context.At.Offset));
            return Task.CompletedTask;
        }
    }

    private sealed class CapturingTptChildStep(
        List<(int Id, string? Email, string Secret, DateTimeOffset? AnonAt)> observed
    ) : IRetentionStep<TptAnonExcludedChild>
    {
        public Task ExecuteAsync(
            TptAnonExcludedChild row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((row.Id, row.BaseEmail, row.ChildSecret, row.AnonymisedAt));
            return Task.CompletedTask;
        }
    }

    private sealed class CapturingTpcStep(
        List<(Type ConcreteType, int Id, string? Contact)> observed
    ) : IRetentionStep<TpcAnonBase>
    {
        public Task ExecuteAsync(
            TpcAnonBase row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((row.GetType(), row.Id, row.Contact));
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingBuiltInStep(string name, List<string> log)
        : IRetentionStep<BuiltInRecord>
    {
        public Task ExecuteAsync(
            BuiltInRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            log.Add(
                string.Create(CultureInfo.InvariantCulture, $"{name}:{row.Id}:{row.DisplayName}")
            );
            return Task.CompletedTask;
        }
    }

    [Retain("anon-static-only", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000008")]
    private sealed class StaticOnlyRecord
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [AnonymiseWith(typeof(RecordingStaticFactory))]
        public string Token { get; set; } = string.Empty;

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("anon-builtin", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000001")]
    private sealed class BuiltInRecord
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        [Anonymise(AnonymiseMethod.EmptyString)]
        public string Phone { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.FixedLiteral, "[REDACTED]")]
        public string DisplayName { get; set; } = string.Empty;

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }

        public string? AuditTag { get; set; }

        public int Version { get; set; }
    }

    [Retain("anon-factory", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000002")]
    private sealed class FactoryRecord
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [AnonymiseWith(typeof(RecordingStaticFactory))]
        public string BatchToken { get; set; } = string.Empty;

        [AnonymiseWith(typeof(RecordingPerRowFactory))]
        public string PerRowAlias { get; set; } = string.Empty;

        [AnonymiseWith(typeof(RecordingOriginalValueFactory))]
        public SecretCode? WrappedSecret { get; set; }

        [AnonymiseWith(typeof(AlwaysNullIntFactory))]
        public int? OptionalScore { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "builtin-loses-to-hook")]
        public string HookTarget { get; set; } = string.Empty;

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }

        public int Version { get; set; }
    }

    [Retain("anon-tpt-base", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000003")]
    private class TptAnonBase
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? BaseEmail { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("anon-tpt-child", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000004")]
    private sealed class TptAnonExcludedChild : TptAnonBase
    {
        [AnonymiseWith(typeof(PrefixOriginalStringFactory))]
        public string ChildSecret { get; set; } = string.Empty;
    }

    [Retain("anon-tpc-base", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000005")]
    private abstract class TpcAnonBase
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [AnonymiseWith(typeof(PrefixOriginalStringFactory))]
        public string? Contact { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class TpcAnonAlpha : TpcAnonBase
    {
        public string AlphaCode { get; set; } = string.Empty;
    }

    private sealed class TpcAnonBeta : TpcAnonBase
    {
        public string BetaCode { get; set; } = string.Empty;
    }

    [Retain("anon-tph-root", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000006")]
    private class TphAnonRoot
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Secret { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("anon-tph-child", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000007")]
    private sealed class TphAnonChild : TphAnonRoot
    {
        public string ChildNote { get; set; } = string.Empty;
    }

    [Retain("anon-temporal", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000009")]
    private sealed class TemporalRecord
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [AnonymiseWith(typeof(TruncateDateTimeOffsetToYearFactory))]
        public DateTimeOffset? LastSeenAt { get; set; }

        [AnonymiseWith(typeof(TruncateWrappedTimestampToYearFactory))]
        public WrappedTimestamp? ConvertedSeenAt { get; set; }

        [RetentionAnonymisedAt]
        public DateOnly? AnonymisedOn { get; set; }
    }

    [Retain("anon-nullable-typed", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000010")]
    private sealed class NullableTypedColumnsRecord
    {
        public int Id { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [AnonymiseWith(typeof(AlwaysNullIntFactory))]
        public string[]? Tags { get; set; }

        [AnonymiseWith(typeof(AlwaysNullIntFactory))]
        public string? ShortCode { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("anon-tpt-comp-base", nameof(AnchorAt))]
    [RetentionEntityId("a4000000-0000-0000-0000-000000000011")]
    private class TptCompositePkBase
    {
        public int Key1 { get; set; }

        public int Key2 { get; set; }

        public int Key3 { get; set; }

        public int Key4 { get; set; }

        public DateTimeOffset? AnchorAt { get; set; }

        [AnonymiseWith(typeof(RecordingStaticFactory))]
        public string StaticToken { get; set; } = string.Empty;

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class TptCompositePkChild : TptCompositePkBase
    {
        public string? Extra { get; set; }
    }

    private sealed class AnonymiseStoreTestDbContext(
        DbContextOptions<AnonymiseStoreTestDbContext> options
    ) : DbContext(options)
    {
        public DbSet<BuiltInRecord> BuiltInRecords => Set<BuiltInRecord>();

        public DbSet<StaticOnlyRecord> StaticOnlyRecords => Set<StaticOnlyRecord>();

        public DbSet<FactoryRecord> FactoryRecords => Set<FactoryRecord>();

        public DbSet<TptAnonBase> TptBases => Set<TptAnonBase>();

        public DbSet<TptAnonExcludedChild> TptExcludedChildren => Set<TptAnonExcludedChild>();

        public DbSet<TptCompositePkBase> TptCompositeBases => Set<TptCompositePkBase>();

        public DbSet<TptCompositePkChild> TptCompositeChildren => Set<TptCompositePkChild>();

        public DbSet<TpcAnonAlpha> TpcAlphas => Set<TpcAnonAlpha>();

        public DbSet<TpcAnonBeta> TpcBetas => Set<TpcAnonBeta>();

        public DbSet<TphAnonRoot> TphRoots => Set<TphAnonRoot>();

        public DbSet<TemporalRecord> TemporalRecords => Set<TemporalRecord>();

        public DbSet<NullableTypedColumnsRecord> NullableTypedColumnsRecords =>
            Set<NullableTypedColumnsRecord>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();

            modelBuilder.Entity<BuiltInRecord>(e =>
            {
                e.ToTable("anon_builtin_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
            });

            modelBuilder.Entity<StaticOnlyRecord>(e =>
            {
                e.ToTable("anon_static_only_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
            });

            var secretConverter = new ValueConverter<SecretCode?, string?>(
                v => v.HasValue ? $"enc:{v.Value.Value}" : null,
                s =>
                    s != null
                        ? new SecretCode(
                            s.StartsWith("enc:", StringComparison.Ordinal) ? s.Substring(4) : s
                        )
                        : null
            );

            modelBuilder.Entity<FactoryRecord>(e =>
            {
                e.ToTable("anon_factory_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.WrappedSecret).HasConversion(secretConverter);
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
            });

            modelBuilder.Entity<TptAnonBase>(e =>
            {
                e.ToTable("anon_tpt_bases");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.UseTptMappingStrategy();
            });

            modelBuilder.Entity<TptAnonExcludedChild>(e =>
            {
                e.ToTable("anon_tpt_children");
            });

            modelBuilder.Entity<TptCompositePkBase>(e =>
            {
                e.ToTable("anon_tpt_comp_bases");
                e.HasKey(x => new
                {
                    x.Key1,
                    x.Key2,
                    x.Key3,
                    x.Key4,
                });
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
                e.UseTptMappingStrategy();
            });

            modelBuilder.Entity<TptCompositePkChild>(e =>
            {
                e.ToTable("anon_tpt_comp_children");
            });

            modelBuilder.Entity<TpcAnonBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });

            modelBuilder.Entity<TpcAnonAlpha>(e => e.ToTable("anon_tpc_alphas"));
            modelBuilder.Entity<TpcAnonBeta>(e => e.ToTable("anon_tpc_betas"));

            modelBuilder.Entity<TphAnonRoot>(e =>
            {
                e.ToTable("anon_tph_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.HasDiscriminator<string>("kind")
                    .HasValue<TphAnonRoot>("root")
                    .HasValue<TphAnonChild>("child");
            });

            var wrappedTimestampConverter = new ValueConverter<WrappedTimestamp?, DateTimeOffset?>(
                v => v.HasValue ? v.Value.Value : null,
                dto => dto.HasValue ? new WrappedTimestamp(dto.Value) : null
            );

            modelBuilder.Entity<TemporalRecord>(e =>
            {
                e.ToTable("anon_temporal_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.ConvertedSeenAt).HasConversion(wrappedTimestampConverter);
                e.Property(x => x.AnonymisedOn).HasColumnName("anonymised_on");
            });

            modelBuilder.Entity<NullableTypedColumnsRecord>(e =>
            {
                e.ToTable("anon_nullable_typed_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.Tags).HasColumnType("varchar(50)[]");
                e.Property(x => x.ShortCode).HasColumnType("varchar(50)");
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
            });
        }
    }
}
