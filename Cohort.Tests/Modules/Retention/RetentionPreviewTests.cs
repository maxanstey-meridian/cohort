using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class RetentionPreviewTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task AddCohort_registers_IRetentionPreview_and_validates_arguments_and_rule_provider_before_readiness()
    {
        var readinessProbe = new CountingReadiness();
        var clock = new FakeTimeProvider(
            new DateTimeOffset(2026, 6, 15, 14, 30, 0, TimeSpan.FromHours(2))
        );

        // SingleTenant mode without IRetentionRuleProvider
        await using (
            var host = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: null,
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services =>
                {
                    services.AddSingleton<TimeProvider>(clock);
                    services.AddScoped<ICohortReadiness>(_ => readinessProbe);
                }
            )
        )
        {
            host.Preview.Should().NotBeNull();

            var nullSweep = () => host.Preview.PreviewSweepAsync(null!);
            await nullSweep.Should().ThrowAsync<ArgumentNullException>();

            var tenantedSweepInSingleTenant = () =>
                host.Preview.PreviewSweepAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(Guid.NewGuid()), _asOf)
                );
            await tenantedSweepInSingleTenant.Should().ThrowAsync<InvalidOperationException>();

            var missingProviderSweep = () =>
                host.Preview.PreviewSweepAsync(RetentionSweepRequest.Untenanted(_asOf));
            await missingProviderSweep
                .Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("*IRetentionRuleProvider*");

            var nullErasure = () => host.Preview.PreviewErasureAsync(null!);
            await nullErasure.Should().ThrowAsync<ArgumentNullException>();

            var blankKindErasure = () =>
                host.Preview.PreviewErasureAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("   ", Guid.NewGuid()))
                );
            await blankKindErasure.Should().ThrowAsync<ArgumentException>();

            var invalidTxErasure = () =>
                host.Preview.PreviewErasureAsync(
                    RetentionErasureRequest.Untenanted(
                        ErasureScope.For("user", Guid.NewGuid()),
                        transaction: (ErasureTransaction)999
                    )
                );
            await invalidTxErasure.Should().ThrowAsync<ArgumentOutOfRangeException>();

            var tenantedErasureInSingleTenant = () =>
                host.Preview.PreviewErasureAsync(
                    RetentionErasureRequest.Tenanted(
                        new TenantContext(Guid.NewGuid()),
                        ErasureScope.For("user", Guid.NewGuid())
                    )
                );
            await tenantedErasureInSingleTenant.Should().ThrowAsync<InvalidOperationException>();

            var missingProviderErasure = () =>
                host.Preview.PreviewErasureAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("user", Guid.NewGuid()))
                );
            await missingProviderErasure
                .Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("*IRetentionRuleProvider*");

            readinessProbe.Calls.Should().Be(0);
        }

        // MultiTenant mode validates empty Tenant.Id before readiness
        await using (
            var multiHost = await CreateHostAsync<MultiTenantValidationDbContext>(
                ruleProvider: new StaticRuleProvider(),
                configureOptions: options => options.MultiTenant("TenantId"),
                extraRegistrations: services =>
                {
                    services.AddSingleton<TimeProvider>(clock);
                    services.AddScoped<ICohortReadiness>(_ => readinessProbe);
                }
            )
        )
        {
            var emptyTenantSweep = () =>
                multiHost.Preview.PreviewSweepAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(Guid.Empty), _asOf)
                );
            await emptyTenantSweep.Should().ThrowAsync<ArgumentException>();

            var emptyTenantErasure = () =>
                multiHost.Preview.PreviewErasureAsync(
                    RetentionErasureRequest.Tenanted(
                        new TenantContext(Guid.Empty),
                        ErasureScope.For("user", Guid.NewGuid())
                    )
                );
            await emptyTenantErasure.Should().ThrowAsync<ArgumentException>();

            readinessProbe.Calls.Should().Be(0);
        }

        // ErasureTransaction.Caller succeeds without an active caller transaction, and PreviewedAt
        // uses TimeProvider UTC while request.At drives cutoffs/holds.
        var subjectId = Guid.Parse("11111111-1111-1111-1111-111111111111");
        await using (
            var host = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "val-rows",
                        new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                    )
                ),
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services => services.AddSingleton<TimeProvider>(clock)
            )
        )
        {
            host.Context.Set<ValidationRow>()
                .Add(
                    new ValidationRow
                    {
                        Id = 1,
                        UserId = subjectId,
                        Anchor = _asOf.AddDays(-10),
                    }
                );
            await host.Context.SaveChangesAsync();

            // Clock is 2026-06-15T14:30+02:00 (12:30Z), while request.At is 60 days later so the
            // row is due under request.At (2026-08-14) even though it is not due under clock.
            var futureAt = _asOf.AddDays(60);
            var sweepPreview = await host.Preview.PreviewSweepAsync(
                RetentionSweepRequest.Untenanted(futureAt)
            );
            sweepPreview
                .PreviewedAt.Should()
                .Be(new DateTimeOffset(2026, 6, 15, 12, 30, 0, TimeSpan.Zero));
            sweepPreview.PreviewedAt.Offset.Should().Be(TimeSpan.Zero);
            sweepPreview
                .Counts.Single(c => c.EntityType == typeof(ValidationRow))
                .WouldAffect.Should()
                .Be(1);

            var erasurePreview = await host.Preview.PreviewErasureAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("user", subjectId),
                    at: futureAt,
                    transaction: ErasureTransaction.Caller
                )
            );
            erasurePreview
                .PreviewedAt.Should()
                .Be(new DateTimeOffset(2026, 6, 15, 12, 30, 0, TimeSpan.Zero));
            erasurePreview.EntityFailures.Should().BeEmpty();
            erasurePreview
                .Counts.Single(c => c.EntityType == typeof(ValidationRow))
                .WouldAffect.Should()
                .Be(1);
        }

        // No-op execution scope fails loudly if it does not execute the work callback.
        await using (
            var noOpHost = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "val-rows",
                        new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                    )
                ),
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services =>
                    services.AddScoped<IRetentionExecutionScope, NoOpExecutionScope>()
            )
        )
        {
            var act = () =>
                noOpHost.Preview.PreviewSweepAsync(RetentionSweepRequest.Untenanted(_asOf));
            await act.Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("*without producing a preview result*");
        }
    }

    [Fact]
    public async Task PreviewSweepAsync_projects_Purge_SoftDelete_Anonymise_holds_fk_blocking_failures_and_zero_side_effects()
    {
        var capture = new StatementLogCapture(fixture);
        var stepRecorder = new RecordingRetentionStep<SweepPurgeParent>();
        var factory = new CountingEmailFactory();

        await using var host = await CreateHostAsync<SweepPreviewDbContext>(
            ruleProvider: new StaticRuleProvider(
                (
                    "purge-parent",
                    new RetentionRule(
                        RetentionPeriod.FromDays(30),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(60)
                    )
                ),
                (
                    "purge-child",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "soft-flag",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.SoftDelete)
                ),
                (
                    "anon-valid",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Anonymise)
                ),
                (
                    "anon-no-marker",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Anonymise)
                ),
                (
                    "anon-bad-factory",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Anonymise)
                ),
                ("missing-rule", null)
            ),
            configureOptions: options =>
                options
                    .SingleTenant()
                    .SoftDelete(
                        SoftDeleteWriters.FlagAndTimestamp(
                            nameof(SweepSoftFlagRow.IsDeleted),
                            nameof(SweepSoftFlagRow.DeletedAt)
                        )
                    )
                    .Anonymise(nameof(SweepAnonValidRow.AnonymisedAt)),
            extraRegistrations: services =>
            {
                services.AddSingleton(factory);
                services.AddSingleton(stepRecorder);
                services.AddRetirementStep<
                    SweepPurgeParent,
                    RecordingRetentionStep<SweepPurgeParent>
                >();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        // Seed Purge parent rows (LegalMin = 60 days overrides Period = 30 days)
        host.Context.Set<SweepPurgeParent>()
            .AddRange([
                // Due (>60d) & unheld & unblocked -> WouldAffect
                new SweepPurgeParent { Id = 1, Anchor = _asOf.AddDays(-90) },
                // Due (>60d) & held AND FK-blocked -> HeldCount (holds win over FK blocking)
                new SweepPurgeParent { Id = 2, Anchor = _asOf.AddDays(-90) },
                // Due (>60d) & FK-blocked -> CurrentlyBlockedCount
                new SweepPurgeParent { Id = 3, Anchor = _asOf.AddDays(-90) },
                // Null anchor -> NullAnchorCount
                new SweepPurgeParent { Id = 4, Anchor = null },
                // Between Period (30d) and LegalMin (60d) -> RetainedCount
                new SweepPurgeParent { Id = 5, Anchor = _asOf.AddDays(-45) },
            ]);
        host.Context.Set<SweepPurgeChild>()
            .AddRange([
                new SweepPurgeChild
                {
                    Id = 101,
                    ParentId = 2,
                    Anchor = _asOf.AddDays(-90),
                },
                new SweepPurgeChild
                {
                    Id = 102,
                    ParentId = 3,
                    Anchor = _asOf.AddDays(-90),
                },
            ]);

        // Seed SoftDelete (flag + timestamp) rows
        host.Context.Set<SweepSoftFlagRow>()
            .AddRange([
                // Due & not soft-deleted -> WouldAffect
                new SweepSoftFlagRow
                {
                    Id = 1,
                    Anchor = _asOf.AddDays(-40),
                    IsDeleted = false,
                },
                // Due & held -> HeldCount
                new SweepSoftFlagRow
                {
                    Id = 2,
                    Anchor = _asOf.AddDays(-40),
                    IsDeleted = false,
                },
                // Already soft-deleted -> SkippedCount (even with old anchor)
                new SweepSoftFlagRow
                {
                    Id = 3,
                    Anchor = _asOf.AddDays(-40),
                    IsDeleted = true,
                    DeletedAt = _asOf.AddDays(-5),
                },
                // Null anchor & eligible -> NullAnchorCount
                new SweepSoftFlagRow
                {
                    Id = 4,
                    Anchor = null,
                    IsDeleted = false,
                },
                // Not due -> RetainedCount
                new SweepSoftFlagRow
                {
                    Id = 5,
                    Anchor = _asOf.AddDays(-5),
                    IsDeleted = false,
                },
            ]);

        // Seed Anonymise rows
        host.Context.Set<SweepAnonValidRow>()
            .AddRange([
                // Due & not anonymised -> WouldAffect
                new SweepAnonValidRow
                {
                    Id = 1,
                    Anchor = _asOf.AddDays(-40),
                    Email = "a@example.com",
                },
                // Due & held -> HeldCount
                new SweepAnonValidRow
                {
                    Id = 2,
                    Anchor = _asOf.AddDays(-40),
                    Email = "b@example.com",
                },
                // Already anonymised -> SkippedCount
                new SweepAnonValidRow
                {
                    Id = 3,
                    Anchor = _asOf.AddDays(-40),
                    Email = "redacted@example.com",
                    AnonymisedAt = _asOf.AddDays(-1),
                },
                // Null anchor -> NullAnchorCount
                new SweepAnonValidRow
                {
                    Id = 4,
                    Anchor = null,
                    Email = "c@example.com",
                },
                // Retained -> RetainedCount
                new SweepAnonValidRow
                {
                    Id = 5,
                    Anchor = _asOf.AddDays(-5),
                    Email = "d@example.com",
                },
            ]);

        host.Context.Set<SweepAnonNoMarkerRow>()
            .Add(
                new SweepAnonNoMarkerRow
                {
                    Id = 1,
                    Anchor = _asOf.AddDays(-40),
                    Email = "nomarker@example.com",
                }
            );
        host.Context.Set<SweepAnonBadFactoryRow>()
            .Add(
                new SweepAnonBadFactoryRow
                {
                    Id = 1,
                    Anchor = _asOf.AddDays(-40),
                    Email = "badfactory@example.com",
                }
            );
        host.Context.Set<SweepMissingRuleRow>()
            .Add(new SweepMissingRuleRow { Id = 1, Anchor = _asOf.AddDays(-40) });

        await host.Context.SaveChangesAsync();

        // Place active holds (before capturing statements for the preview call)
        await host.PlaceHoldAsync<SweepPurgeParent>(2, "legal");
        await host.PlaceHoldAsync<SweepSoftFlagRow>(2, "legal");
        await host.PlaceHoldAsync<SweepAnonValidRow>(2, "legal");

        var parentSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_sweep_parent"
        );
        var softSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_sweep_soft_flag"
        );
        var anonSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_sweep_anon_valid"
        );

        // Drain setup statements so we inspect only what PreviewSweepAsync emits.
        var statementsBefore = await capture.ReadStatementsAsync();

        var result = await host.Preview.PreviewSweepAsync(RetentionSweepRequest.Untenanted(_asOf));

        var statementsAfter = await capture.ReadStatementsAsync();
        var previewStatements = statementsAfter.Skip(statementsBefore.Count).ToList();

        // Verify counts
        result.PreviewedAt.Should().Be(_asOf);
        result.Counts.Should().HaveCount(4);

        var parentCount = result.Counts.Single(c => c.EntityType == typeof(SweepPurgeParent));
        parentCount.Strategy.Should().Be(RetentionStrategy.Purge);
        parentCount.WouldAffect.Should().Be(1);
        parentCount.HeldCount.Should().Be(1);
        parentCount.CurrentlyBlockedCount.Should().Be(1);
        parentCount.SkippedCount.Should().Be(0);
        parentCount.NullAnchorCount.Should().Be(1);
        parentCount.RetainedCount.Should().Be(1);

        var childCount = result.Counts.Single(c => c.EntityType == typeof(SweepPurgeChild));
        childCount.Strategy.Should().Be(RetentionStrategy.Purge);
        childCount.WouldAffect.Should().Be(2);
        childCount.CurrentlyBlockedCount.Should().Be(0);

        var softCount = result.Counts.Single(c => c.EntityType == typeof(SweepSoftFlagRow));
        softCount.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        softCount.WouldAffect.Should().Be(1);
        softCount.HeldCount.Should().Be(1);
        softCount.CurrentlyBlockedCount.Should().Be(0);
        softCount.SkippedCount.Should().Be(1);
        softCount.NullAnchorCount.Should().Be(1);
        softCount.RetainedCount.Should().Be(1);

        var anonCount = result.Counts.Single(c => c.EntityType == typeof(SweepAnonValidRow));
        anonCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        anonCount.WouldAffect.Should().Be(1);
        anonCount.HeldCount.Should().Be(1);
        anonCount.CurrentlyBlockedCount.Should().Be(0);
        anonCount.SkippedCount.Should().Be(1);
        anonCount.NullAnchorCount.Should().Be(1);
        anonCount.RetainedCount.Should().Be(1);

        // Verify EntityFailures for misconfigured/missing-rule entities
        result.EntityFailures.Should().HaveCount(3);
        result
            .EntityFailures.Should()
            .Contain(f => f.Contains(nameof(SweepAnonNoMarkerRow), StringComparison.Ordinal));
        result
            .EntityFailures.Should()
            .Contain(f => f.Contains(nameof(SweepAnonBadFactoryRow), StringComparison.Ordinal));
        result
            .EntityFailures.Should()
            .Contain(f => f.Contains(nameof(SweepMissingRuleRow), StringComparison.Ordinal));

        // Verify caveats include both base snapshot caveat and FK-chain caveat
        result
            .Caveats.Should()
            .Equal(
                RetentionPreviewService.SnapshotCaveat,
                RetentionPreviewService.ForeignKeyChainCaveat
            );

        // Verify zero side effects: factory, steps, ledger, target tables, SQL statements
        factory.CreateCalls.Should().Be(0);
        stepRecorder.Calls.Should().Be(0);

        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_runs"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_entity_summaries"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows"
            )
        )
            .Should()
            .Be(0);

        (
            await ReadTableSnapshotAsync(
                host.Database.AdminConnectionString,
                "public.pv_sweep_parent"
            )
        )
            .Should()
            .Equal(parentSnapshotBefore);
        (
            await ReadTableSnapshotAsync(
                host.Database.AdminConnectionString,
                "public.pv_sweep_soft_flag"
            )
        )
            .Should()
            .Equal(softSnapshotBefore);
        (
            await ReadTableSnapshotAsync(
                host.Database.AdminConnectionString,
                "public.pv_sweep_anon_valid"
            )
        )
            .Should()
            .Equal(anonSnapshotBefore);

        previewStatements.Should().NotBeEmpty();
        AssertReadOnlyStatements(previewStatements);

        // Also verify timestamp-only SoftDelete writer in a clean host without blocking FKs (and
        // verify FK-chain caveat is omitted when no Purge entity has BlockingGraphs).
        await using var tsHost = await CreateHostAsync<TimestampOnlySoftDeleteDbContext>(
            ruleProvider: new StaticRuleProvider(
                (
                    "soft-ts",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.SoftDelete)
                ),
                (
                    "standalone-purge",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            configureOptions: options =>
                options
                    .SingleTenant()
                    .SoftDelete(
                        SoftDeleteWriters.TimestampOnly(nameof(SweepSoftTimestampRow.DeletedAt))
                    )
        );

        tsHost
            .Context.Set<SweepSoftTimestampRow>()
            .AddRange([
                new SweepSoftTimestampRow
                {
                    Id = 1,
                    Anchor = _asOf.AddDays(-40),
                    DeletedAt = null,
                },
                new SweepSoftTimestampRow
                {
                    Id = 2,
                    Anchor = _asOf.AddDays(-40),
                    DeletedAt = _asOf.AddDays(-2),
                },
                new SweepSoftTimestampRow
                {
                    Id = 3,
                    Anchor = _asOf.AddDays(-5),
                    DeletedAt = null,
                },
            ]);
        tsHost
            .Context.Set<StandalonePurgeRow>()
            .Add(new StandalonePurgeRow { Id = 1, Anchor = _asOf.AddDays(-40) });
        await tsHost.Context.SaveChangesAsync();

        var tsResult = await tsHost.Preview.PreviewSweepAsync(
            RetentionSweepRequest.Untenanted(_asOf)
        );
        var tsSoft = tsResult.Counts.Single(c => c.EntityType == typeof(SweepSoftTimestampRow));
        tsSoft.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        tsSoft.WouldAffect.Should().Be(1);
        tsSoft.SkippedCount.Should().Be(1);
        tsSoft.RetainedCount.Should().Be(1);

        var standalonePurge = tsResult.Counts.Single(c =>
            c.EntityType == typeof(StandalonePurgeRow)
        );
        standalonePurge.WouldAffect.Should().Be(1);
        standalonePurge.CurrentlyBlockedCount.Should().Be(0);

        tsResult.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);
    }

    [Fact]
    public async Task PreviewErasureAsync_projects_strict_override_LegalMin_holds_fk_blocking_mixed_subjects_and_zero_side_effects()
    {
        var capture = new StatementLogCapture(fixture);
        var stepRecorder = new RecordingRetentionStep<ErasurePurgeParent>();
        var subjectId = Guid.Parse("aaaaaaaa-1111-1111-1111-111111111111");
        var otherSubjectId = Guid.Parse("bbbbbbbb-2222-2222-2222-222222222222");

        await using var host = await CreateHostAsync<ErasurePreviewDbContext>(
            ruleProvider: new StaticRuleProvider(
                // SoftDelete rule overridden to Purge (no [Anonymise] members), Period ignored,
                // LegalMin = 60 days enforced.
                (
                    "er-parent",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.SoftDelete,
                        LegalMin: RetentionPeriod.FromDays(60)
                    )
                ),
                (
                    "er-child",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                // SoftDelete rule overridden to Anonymise (has [Anonymise] members), no LegalMin.
                (
                    "er-anon",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.SoftDelete)
                ),
                // Missing rule -> EntityFailures
                ("er-missing", null)
            ),
            configureOptions: options =>
                options.SingleTenant().Anonymise(nameof(ErasureAnonRow.AnonymisedAt)),
            extraRegistrations: services =>
            {
                services.AddSingleton(stepRecorder);
                services.AddRetirementStep<
                    ErasurePurgeParent,
                    RecordingRetentionStep<ErasurePurgeParent>
                >();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        host.Context.Set<ErasurePurgeParent>()
            .AddRange([
                // Subject match, older than LegalMin -> WouldAffect
                new ErasurePurgeParent
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-90),
                },
                // Subject match, null anchor under positive LegalMin -> RetainedCount
                new ErasurePurgeParent
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = null,
                },
                // Subject match, within LegalMin (60d) -> RetainedCount
                new ErasurePurgeParent
                {
                    Id = 3,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-10),
                },
                // Subject match, older than LegalMin, held AND FK-blocked -> HeldCount
                new ErasurePurgeParent
                {
                    Id = 4,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-90),
                },
                // Subject match, older than LegalMin, FK-blocked -> CurrentlyBlockedCount
                new ErasurePurgeParent
                {
                    Id = 5,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-90),
                },
                // Other subject -> excluded
                new ErasurePurgeParent
                {
                    Id = 6,
                    UserId = otherSubjectId,
                    Anchor = _asOf.AddDays(-90),
                },
            ]);

        host.Context.Set<ErasurePurgeChild>()
            .AddRange([
                new ErasurePurgeChild
                {
                    Id = 201,
                    ParentId = 4,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-90),
                },
                new ErasurePurgeChild
                {
                    Id = 202,
                    ParentId = 5,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-90),
                },
            ]);

        // Mixed subject column type: string UserKey on "user" kind
        host.Context.Set<ErasureAnonRow>()
            .AddRange([
                new ErasureAnonRow
                {
                    Id = 1,
                    UserKey = subjectId.ToString("D"),
                    Anchor = _asOf.AddDays(-1),
                    Email = "erase@example.com",
                },
                new ErasureAnonRow
                {
                    Id = 2,
                    UserKey = subjectId.ToString("D"),
                    Anchor = _asOf.AddDays(-1),
                    Email = "already@example.com",
                    AnonymisedAt = _asOf.AddHours(-1),
                },
                new ErasureAnonRow
                {
                    Id = 3,
                    UserKey = otherSubjectId.ToString("D"),
                    Anchor = _asOf.AddDays(-1),
                    Email = "other@example.com",
                },
            ]);

        host.Context.Set<ErasureMissingRuleRow>()
            .Add(
                new ErasureMissingRuleRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-90),
                }
            );

        await host.Context.SaveChangesAsync();

        await host.PlaceHoldAsync<ErasurePurgeParent>(4, "legal");

        var parentSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_er_parent"
        );
        var anonSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_er_anon"
        );

        var statementsBefore = await capture.ReadStatementsAsync();

        var result = await host.Preview.PreviewErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );

        var statementsAfter = await capture.ReadStatementsAsync();
        var previewStatements = statementsAfter.Skip(statementsBefore.Count).ToList();

        var parentCount = result.Counts.Single(c => c.EntityType == typeof(ErasurePurgeParent));
        parentCount.Strategy.Should().Be(RetentionStrategy.Purge);
        parentCount.WouldAffect.Should().Be(1);
        parentCount.HeldCount.Should().Be(1);
        parentCount.CurrentlyBlockedCount.Should().Be(1);
        parentCount.SkippedCount.Should().Be(0);
        parentCount.NullAnchorCount.Should().Be(0);
        parentCount.RetainedCount.Should().Be(2);

        var anonCount = result.Counts.Single(c => c.EntityType == typeof(ErasureAnonRow));
        anonCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        anonCount.WouldAffect.Should().Be(1);
        anonCount.SkippedCount.Should().Be(1);
        anonCount.NullAnchorCount.Should().Be(0);
        anonCount.RetainedCount.Should().Be(0);

        result
            .EntityFailures.Should()
            .ContainSingle(f =>
                f.Contains(nameof(ErasureMissingRuleRow), StringComparison.Ordinal)
            );
        result
            .Caveats.Should()
            .Equal(
                RetentionPreviewService.SnapshotCaveat,
                RetentionPreviewService.ForeignKeyChainCaveat
            );

        stepRecorder.Calls.Should().Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_runs"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_entity_summaries"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows"
            )
        )
            .Should()
            .Be(0);

        (await ReadTableSnapshotAsync(host.Database.AdminConnectionString, "public.pv_er_parent"))
            .Should()
            .Equal(parentSnapshotBefore);
        (await ReadTableSnapshotAsync(host.Database.AdminConnectionString, "public.pv_er_anon"))
            .Should()
            .Equal(anonSnapshotBefore);

        previewStatements.Should().NotBeEmpty();
        AssertReadOnlyStatements(previewStatements);

        // An erasure scope targeting a kind with no blocking Purge FKs omits ForeignKeyChainCaveat.
        var orgResult = await host.Preview.PreviewErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("org", subjectId), at: _asOf)
        );
        orgResult.Counts.Should().BeEmpty();
        orgResult.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);
    }

    [Fact]
    public async Task Preview_supports_TPH_TPT_TPC_and_Partitioned_mappings_for_sweep_and_erasure()
    {
        var subjectId = Guid.Parse("cccccccc-3333-3333-3333-333333333333");
        var otherSubjectId = Guid.Parse("dddddddd-4444-4444-4444-444444444444");

        await using var host = await CreateHostAsync<ComplexMappingsPreviewDbContext>(
            ruleProvider: new StaticRuleProvider(
                (
                    "tph-base",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tph-sub",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tph-empty-base",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tph-empty-a",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tpt-base",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tpt-derived",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tpt-ref",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tpt-base-ref",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "tpc-base",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "part-events",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            configureOptions: options => options.SingleTenant(),
            afterEnsureCreated: async (_, adminConnStr) =>
            {
                // Replace the EF-created pv_part_events table with a real partitioned table.
                await TestSqlHelpers.ExecuteSqlAsync(
                    adminConnStr,
                    """
                    DROP TABLE IF EXISTS public.pv_part_events;
                    CREATE TABLE public.pv_part_events (
                        "Id" integer NOT NULL,
                        "UserId" uuid NOT NULL,
                        "Anchor" timestamptz NOT NULL,
                        PRIMARY KEY ("Id", "Anchor")
                    ) PARTITION BY RANGE ("Anchor");

                    CREATE TABLE public.pv_part_events_2025 PARTITION OF public.pv_part_events
                        FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');
                    CREATE TABLE public.pv_part_events_2026 PARTITION OF public.pv_part_events
                        FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
                    """
                );
            }
        );

        // TPH dual-marked: base owns Normal, Derived has its own [Retain]
        host.Context.Set<TphDualBase>()
            .AddRange([
                new TphDualBase
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-60),
                },
                new TphDualDerived
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-60),
                },
                new TphDualDerived
                {
                    Id = 3,
                    UserId = otherSubjectId,
                    Anchor = _asOf.AddDays(-5),
                },
            ]);

        // TPH empty abstract base (its only concrete subtype is separately retained)
        host.Context.Set<TphEmptyLeaf>()
            .Add(new TphEmptyLeaf { Id = 1, Anchor = _asOf.AddDays(-60) });

        // TPT with owned descendant having both [ErasureSubject] and an incoming RESTRICT FK
        host.Context.Set<TptOwnedLeaf>()
            .AddRange([
                new TptOwnedLeaf
                {
                    Id = 1,
                    Anchor = _asOf.AddDays(-60),
                    DescendantUserId = subjectId,
                },
                new TptOwnedLeaf
                {
                    Id = 2,
                    Anchor = _asOf.AddDays(-60),
                    DescendantUserId = subjectId,
                },
                new TptOwnedLeaf
                {
                    Id = 3,
                    Anchor = _asOf.AddDays(-60),
                    DescendantUserId = subjectId,
                },
                new TptOwnedLeaf
                {
                    Id = 4,
                    Anchor = _asOf.AddDays(-60),
                    DescendantUserId = otherSubjectId,
                },
            ]);
        host.Context.Set<TptDescendantBlocker>()
            .Add(
                new TptDescendantBlocker
                {
                    Id = 10,
                    TptLeafId = 2,
                    Anchor = _asOf.AddDays(-60),
                }
            );

        // Separately [Retain]-marked TPT derived entity exercising AncestorTables (Anchor on a0)
        // and ancestor-table FK blocking
        host.Context.Set<TptMarkedDerived>()
            .AddRange([
                new TptMarkedDerived
                {
                    Id = 101,
                    Anchor = _asOf.AddDays(-60),
                    DerivedUserId = subjectId,
                },
                new TptMarkedDerived
                {
                    Id = 102,
                    Anchor = _asOf.AddDays(-60),
                    DerivedUserId = subjectId,
                },
                new TptMarkedDerived
                {
                    Id = 103,
                    Anchor = _asOf.AddDays(-60),
                    DerivedUserId = subjectId,
                },
                new TptMarkedDerived
                {
                    Id = 104,
                    Anchor = _asOf.AddDays(-5),
                    DerivedUserId = otherSubjectId,
                },
            ]);
        host.Context.Set<TptBaseBlocker>()
            .Add(
                new TptBaseBlocker
                {
                    Id = 20,
                    TptBaseId = 102,
                    Anchor = _asOf.AddDays(-60),
                }
            );

        // TPC abstract base spanning two concrete tables
        host.Context.Set<TpcConcreteAlpha>()
            .Add(
                new TpcConcreteAlpha
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-60),
                }
            );
        host.Context.Set<TpcConcreteBeta>()
            .AddRange([
                new TpcConcreteBeta
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-60),
                },
                new TpcConcreteBeta
                {
                    Id = 3,
                    UserId = otherSubjectId,
                    Anchor = _asOf.AddDays(-5),
                },
            ]);

        await host.Context.SaveChangesAsync();

        // Seed partitioned table rows across 2025 (due) and 2026 (retained) partitions
        await TestSqlHelpers.ExecuteSqlAsync(
            host.Database.AdminConnectionString,
            $"""
            INSERT INTO public.pv_part_events ("Id", "UserId", "Anchor") VALUES
                (1, '{subjectId:D}', '2025-05-01 00:00:00+00'),
                (2, '{subjectId:D}', '2026-06-10 00:00:00+00'),
                (3, '{otherSubjectId:D}', '2025-05-01 00:00:00+00');
            """
        );

        await host.PlaceHoldAsync<TptBase>(3, "legal");
        await host.PlaceHoldAsync<TptMarkedDerived>(103, "legal");

        // 1. Sweep preview across all shapes
        var sweepResult = await host.Preview.PreviewSweepAsync(
            RetentionSweepRequest.Untenanted(_asOf)
        );
        sweepResult.EntityFailures.Should().BeEmpty();

        sweepResult
            .Counts.Single(c => c.EntityType == typeof(TphDualBase))
            .WouldAffect.Should()
            .Be(1);
        var tphDerived = sweepResult.Counts.Single(c => c.EntityType == typeof(TphDualDerived));
        tphDerived.WouldAffect.Should().Be(1);
        tphDerived.RetainedCount.Should().Be(1);

        var tphEmpty = sweepResult.Counts.Single(c => c.EntityType == typeof(TphEmptyBase));
        tphEmpty.WouldAffect.Should().Be(0);
        tphEmpty.RetainedCount.Should().Be(0);
        sweepResult
            .Counts.Single(c => c.EntityType == typeof(TphEmptyLeaf))
            .WouldAffect.Should()
            .Be(1);

        var tptCount = sweepResult.Counts.Single(c => c.EntityType == typeof(TptBase));
        tptCount.WouldAffect.Should().Be(2); // rows 1 and 4
        tptCount.CurrentlyBlockedCount.Should().Be(1); // row 2 blocked by TptDescendantBlocker
        tptCount.HeldCount.Should().Be(1); // row 3 held

        var tptDerivedCount = sweepResult.Counts.Single(c =>
            c.EntityType == typeof(TptMarkedDerived)
        );
        tptDerivedCount.WouldAffect.Should().Be(1); // row 101 (due via ancestor a0 Anchor)
        tptDerivedCount.CurrentlyBlockedCount.Should().Be(1); // row 102 blocked by TptBaseBlocker
        tptDerivedCount.HeldCount.Should().Be(1); // row 103 held
        tptDerivedCount.RetainedCount.Should().Be(1); // row 104 retained via ancestor a0 Anchor

        var tpcCount = sweepResult.Counts.Single(c => c.EntityType == typeof(TpcBase));
        tpcCount.WouldAffect.Should().Be(2); // Alpha(1) + Beta(2)
        tpcCount.RetainedCount.Should().Be(1); // Beta(3)

        var partCount = sweepResult.Counts.Single(c => c.EntityType == typeof(PartitionedEventRow));
        partCount.WouldAffect.Should().Be(2); // 2025 partition rows 1 & 3
        partCount.RetainedCount.Should().Be(1); // 2026 partition row 2

        // 2. Erasure preview across all shapes (including combined TPT owned-descendant subject +
        // FK blocking, TPC per-table subject filtering, and partitioned tables)
        var erasureResult = await host.Preview.PreviewErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );
        erasureResult.EntityFailures.Should().BeEmpty();

        erasureResult
            .Counts.Single(c => c.EntityType == typeof(TphDualBase))
            .WouldAffect.Should()
            .Be(1);
        erasureResult
            .Counts.Single(c => c.EntityType == typeof(TphDualDerived))
            .WouldAffect.Should()
            .Be(1);

        var tptErasure = erasureResult.Counts.Single(c => c.EntityType == typeof(TptBase));
        tptErasure.WouldAffect.Should().Be(1); // row 1 (row 4 belongs to otherSubjectId)
        tptErasure.CurrentlyBlockedCount.Should().Be(1); // row 2 blocked by TptDescendantBlocker
        tptErasure.HeldCount.Should().Be(1); // row 3 held

        var tptDerivedErasure = erasureResult.Counts.Single(c =>
            c.EntityType == typeof(TptMarkedDerived)
        );
        tptDerivedErasure.WouldAffect.Should().Be(1); // row 101 (row 104 belongs to otherSubjectId)
        tptDerivedErasure.CurrentlyBlockedCount.Should().Be(1); // row 102 blocked via ancestor a0
        tptDerivedErasure.HeldCount.Should().Be(1); // row 103 held
        tptDerivedErasure.RetainedCount.Should().Be(0);

        var tpcErasure = erasureResult.Counts.Single(c => c.EntityType == typeof(TpcBase));
        tpcErasure.WouldAffect.Should().Be(2); // Alpha(1) + Beta(2)

        var partErasure = erasureResult.Counts.Single(c =>
            c.EntityType == typeof(PartitionedEventRow)
        );
        partErasure.WouldAffect.Should().Be(2); // both 2025 and 2026 rows for subjectId
    }

    [Fact]
    public async Task Preview_enforces_RLS_execution_scope_resolves_rules_inside_scope_and_enlists_in_active_EF_transaction()
    {
        var tenantA = Guid.Parse("11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var tenantB = Guid.Parse("22222222-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var subjectId = Guid.Parse("33333333-cccc-cccc-cccc-cccccccccccc");

        await using var db = await fixture.CreateDatabaseAsync();

        // Create schema and install Cohort hold-guard functions/triggers using migrator role
        await using (
            var migratorHost = await CreateHostAsync<RlsPreviewDbContext>(
                ruleProvider: new StaticRuleProvider(),
                configureOptions: options => options.MultiTenant("TenantId"),
                existingDatabase: db
            )
        )
        {
            await migratorHost.Readiness.EnsureReadyAsync();
        }

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            GRANT SELECT, INSERT, UPDATE, DELETE ON public.pv_rls_tenanted TO cohort_app_tenant;
            GRANT SELECT, INSERT, UPDATE, DELETE ON public.pv_rls_tenantless TO cohort_app_system;
            GRANT SELECT ON public.retention_holds TO cohort_app_tenant, cohort_app_system;

            ALTER TABLE public.pv_rls_tenanted ENABLE ROW LEVEL SECURITY;
            CREATE POLICY pv_rls_tenant_isolation ON public.pv_rls_tenanted
                USING ("TenantId" = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

            ALTER TABLE public.pv_rls_tenantless ENABLE ROW LEVEL SECURITY;
            CREATE POLICY pv_rls_system_only ON public.pv_rls_tenantless
                USING (current_user = 'cohort_app_system');
            """
        );

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO public.pv_rls_tenanted ("Id", "TenantId", "UserId", "Anchor") VALUES
                (1, '{tenantA:D}', '{subjectId:D}', '{_asOf.AddDays(-60):O}'),
                (2, '{tenantA:D}', '{subjectId:D}', '{_asOf.AddDays(-60):O}'),
                (3, '{tenantB:D}', '{subjectId:D}', '{_asOf.AddDays(-60):O}');

            INSERT INTO public.pv_rls_tenantless ("Id", "Anchor") VALUES
                (10, '{_asOf.AddDays(-60):O}');
            """
        );

        var insideScopeFlags = new List<bool>();
        RlsTestExecutionScope? activeScope = null;
        var ruleProvider = new DelegateRuleProvider(ctx =>
        {
            insideScopeFlags.Add(activeScope?.IsInsideScope ?? false);
            return new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge);
        });

        var services = new ServiceCollection();
        services.AddDbContext<RlsPreviewDbContext>(o => o.UseNpgsql(db.TenantRoleConnectionString));
        services.AddCohort<RlsPreviewDbContext>(options => options.MultiTenant("TenantId"));
        services.AddSingleton<IRetentionRuleProvider>(ruleProvider);
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));
        services.AddScoped<IRetentionExecutionScope>(sp =>
        {
            activeScope = new RlsTestExecutionScope(
                sp.GetRequiredService<RlsPreviewDbContext>(),
                db.SystemRoleConnectionString
            );
            return activeScope;
        });

        await using var provider = services.BuildServiceProvider();

        // 1. Tenanted sweep & erasure preview under RLS
        await using (var tenantScope = provider.CreateAsyncScope())
        {
            var preview = tenantScope.ServiceProvider.GetRequiredService<IRetentionPreview>();

            var tenantSweep = await preview.PreviewSweepAsync(
                RetentionSweepRequest.Tenanted(new TenantContext(tenantA), _asOf)
            );
            tenantSweep.Counts.Should().ContainSingle();
            var tenantedCount = tenantSweep.Counts[0];
            tenantedCount.EntityType.Should().Be<RlsTenantedRow>();
            tenantedCount.TenantId.Should().Be(tenantA);
            tenantedCount.WouldAffect.Should().Be(2);

            var tenantErasure = await preview.PreviewErasureAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(tenantA),
                    ErasureScope.For("user", subjectId),
                    at: _asOf
                )
            );
            tenantErasure.Counts.Should().ContainSingle();
            tenantErasure.Counts[0].WouldAffect.Should().Be(2);

            activeScope!
                .Contexts.OfType<RetentionExecutionContext.Tenant>()
                .Should()
                .Contain(t => t.TenantId == tenantA);
        }

        // 2. Tenantless pass under system role RLS
        await using (var systemScope = provider.CreateAsyncScope())
        {
            var preview = systemScope.ServiceProvider.GetRequiredService<IRetentionPreview>();

            var tenantlessSweep = await preview.PreviewSweepAsync(
                RetentionSweepRequest.Untenanted(_asOf)
            );
            tenantlessSweep.Counts.Should().ContainSingle();
            var tenantlessCount = tenantlessSweep.Counts[0];
            tenantlessCount.EntityType.Should().Be<RlsTenantlessRow>();
            tenantlessCount.TenantId.Should().BeNull();
            tenantlessCount.WouldAffect.Should().Be(1);

            activeScope!
                .Contexts.OfType<RetentionExecutionContext.System>()
                .Should()
                .Contain(s => s.Work == RetentionSystemWork.TenantlessPass);
        }

        insideScopeFlags.Should().NotBeEmpty().And.OnlyContain(inScope => inScope);

        // 3. Active EF transaction enlistment for both PreviewSweepAsync and PreviewErasureAsync
        await using var txHost = await CreateHostAsync<ValidationPreviewDbContext>(
            ruleProvider: new StaticRuleProvider(
                (
                    "val-rows",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            configureOptions: options => options.SingleTenant()
        );

        await using (var tx = await txHost.Context.Database.BeginTransactionAsync())
        {
            txHost
                .Context.Set<ValidationRow>()
                .Add(
                    new ValidationRow
                    {
                        Id = 99,
                        UserId = subjectId,
                        Anchor = _asOf.AddDays(-60),
                    }
                );
            await txHost.Context.SaveChangesAsync();

            var sweepInTx = await txHost.Preview.PreviewSweepAsync(
                RetentionSweepRequest.Untenanted(_asOf)
            );
            sweepInTx
                .Counts.Single(c => c.EntityType == typeof(ValidationRow))
                .WouldAffect.Should()
                .Be(1);
            txHost.Context.Database.CurrentTransaction.Should().BeSameAs(tx);

            var erasureInTx = await txHost.Preview.PreviewErasureAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("user", subjectId),
                    at: _asOf,
                    transaction: ErasureTransaction.Caller
                )
            );
            erasureInTx
                .Counts.Single(c => c.EntityType == typeof(ValidationRow))
                .WouldAffect.Should()
                .Be(1);
            txHost.Context.Database.CurrentTransaction.Should().BeSameAs(tx);

            await tx.RollbackAsync();
        }

        (
            await TestSqlHelpers.CountRowsAsync(
                txHost.Database.AdminConnectionString,
                "public.pv_val_rows"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                txHost.Database.AdminConnectionString,
                "public.retention_runs"
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Preview_respects_clock_fallback_asOf_forwarding_expiring_holds_and_configured_time_zone()
    {
        var subjectId = Guid.Parse("44444444-dddd-dddd-dddd-dddddddddddd");
        var clockNow = new DateTimeOffset(2026, 6, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var expectedPreviewedAtUtc = new DateTimeOffset(2026, 6, 15, 12, 30, 0, TimeSpan.Zero);
        var explicitAt = clockNow.AddDays(30);
        var holdExpiresAt = expectedPreviewedAtUtc.AddDays(10);
        var clock = new FakeTimeProvider(clockNow);

        var observedRuleNows = new List<DateTimeOffset>();
        var ruleProvider = new DelegateRuleProvider(ctx =>
        {
            observedRuleNows.Add(ctx.Now);
            return new RetentionRule(
                RetentionPeriod.FromDays(30),
                RetentionStrategy.Purge,
                LegalMin: RetentionPeriod.FromDays(60)
            );
        });

        await using (
            var host = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: ruleProvider,
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services => services.AddSingleton<TimeProvider>(clock)
            )
        )
        {
            host.Context.Set<ValidationRow>()
                .AddRange([
                    // Older than 60d LegalMin at clockNow -> always due
                    new ValidationRow
                    {
                        Id = 1,
                        UserId = subjectId,
                        Anchor = expectedPreviewedAtUtc.AddDays(-70),
                    },
                    // 45d old at clockNow (retained under 60d LegalMin), 75d old at explicitAt
                    // (due)
                    new ValidationRow
                    {
                        Id = 2,
                        UserId = subjectId,
                        Anchor = expectedPreviewedAtUtc.AddDays(-45),
                    },
                    // Older than 60d LegalMin at clockNow, held until clockNow + 10d (active at
                    // clockNow, expired at explicitAt = clockNow + 30d)
                    new ValidationRow
                    {
                        Id = 3,
                        UserId = subjectId,
                        Anchor = expectedPreviewedAtUtc.AddDays(-70),
                    },
                ]);
            await host.Context.SaveChangesAsync();

            await host.PlaceHoldAsync<ValidationRow>(3, "expiring-legal", expiresAt: holdExpiresAt);

            // (a) Calling both PreviewSweepAsync and PreviewErasureAsync with at: null falls back
            // to TimeProvider.GetUtcNow() for cutoffs, rule resolution, and hold expiry.
            observedRuleNows.Clear();
            var nullAtSweep = await host.Preview.PreviewSweepAsync(
                RetentionSweepRequest.Untenanted(at: null)
            );
            nullAtSweep.PreviewedAt.Should().Be(expectedPreviewedAtUtc);
            nullAtSweep.PreviewedAt.Offset.Should().Be(TimeSpan.Zero);
            observedRuleNows.Should().ContainSingle().Which.Should().Be(expectedPreviewedAtUtc);
            var nullAtSweepCount = nullAtSweep.Counts.Single(c =>
                c.EntityType == typeof(ValidationRow)
            );
            nullAtSweepCount.WouldAffect.Should().Be(1);
            nullAtSweepCount.HeldCount.Should().Be(1);
            nullAtSweepCount.RetainedCount.Should().Be(1);

            observedRuleNows.Clear();
            var nullAtErasure = await host.Preview.PreviewErasureAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: null)
            );
            nullAtErasure.PreviewedAt.Should().Be(expectedPreviewedAtUtc);
            nullAtErasure.PreviewedAt.Offset.Should().Be(TimeSpan.Zero);
            observedRuleNows.Should().ContainSingle().Which.Should().Be(expectedPreviewedAtUtc);
            var nullAtErasureCount = nullAtErasure.Counts.Single(c =>
                c.EntityType == typeof(ValidationRow)
            );
            nullAtErasureCount.WouldAffect.Should().Be(1);
            nullAtErasureCount.HeldCount.Should().Be(1);
            nullAtErasureCount.RetainedCount.Should().Be(1);

            // (b) & (c) Explicit request.At differing from TimeProvider overrides TimeProvider for
            // LegalMin cutoffs, expiring holds (ExpiresAt between clockNow and explicitAt), and
            // RetentionResolutionContext.Now while PreviewedAt stays stamped from TimeProvider UTC.
            observedRuleNows.Clear();
            var explicitAtSweep = await host.Preview.PreviewSweepAsync(
                RetentionSweepRequest.Untenanted(at: explicitAt)
            );
            explicitAtSweep.PreviewedAt.Should().Be(expectedPreviewedAtUtc);
            explicitAtSweep.PreviewedAt.Offset.Should().Be(TimeSpan.Zero);
            observedRuleNows.Should().ContainSingle().Which.Should().Be(explicitAt);
            var explicitAtSweepCount = explicitAtSweep.Counts.Single(c =>
                c.EntityType == typeof(ValidationRow)
            );
            explicitAtSweepCount.WouldAffect.Should().Be(3);
            explicitAtSweepCount.HeldCount.Should().Be(0);
            explicitAtSweepCount.RetainedCount.Should().Be(0);

            observedRuleNows.Clear();
            var explicitAtErasure = await host.Preview.PreviewErasureAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("user", subjectId),
                    at: explicitAt
                )
            );
            explicitAtErasure.PreviewedAt.Should().Be(expectedPreviewedAtUtc);
            explicitAtErasure.PreviewedAt.Offset.Should().Be(TimeSpan.Zero);
            observedRuleNows.Should().ContainSingle().Which.Should().Be(explicitAt);
            var explicitAtErasureCount = explicitAtErasure.Counts.Single(c =>
                c.EntityType == typeof(ValidationRow)
            );
            explicitAtErasureCount.WouldAffect.Should().Be(3);
            explicitAtErasureCount.HeldCount.Should().Be(0);
            explicitAtErasureCount.RetainedCount.Should().Be(0);
        }

        // (d) Non-UTC options.TimeZone ("Europe/London") DST cutoff diverges from UTC:
        // At 2026-06-15T12:00:00Z (13:00 BST), subtracting 6 months yields 2025-12-15T13:00:00Z in
        // Europe/London (GMT = UTC+0), whereas UTC yields 2025-12-15T12:00:00Z. A row anchored at
        // 2025-12-15T12:30:00Z is due under Europe/London and retained under UTC.
        var summerAsOf = new DateTimeOffset(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
        var boundaryAnchor = new DateTimeOffset(2025, 12, 15, 12, 30, 0, TimeSpan.Zero);

        await using var londonHost = await CreateHostAsync<ValidationPreviewDbContext>(
            ruleProvider: new StaticRuleProvider(
                (
                    "val-rows",
                    new RetentionRule(
                        RetentionPeriod.FromMonths(6),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromMonths(6)
                    )
                )
            ),
            configureOptions: options => options.SingleTenant().TimeZone("Europe/London")
        );

        londonHost
            .Context.Set<ValidationRow>()
            .Add(
                new ValidationRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = boundaryAnchor,
                }
            );
        await londonHost.Context.SaveChangesAsync();

        var londonSweep = await londonHost.Preview.PreviewSweepAsync(
            RetentionSweepRequest.Untenanted(at: summerAsOf)
        );
        var londonSweepCount = londonSweep.Counts.Single(c =>
            c.EntityType == typeof(ValidationRow)
        );
        londonSweepCount.WouldAffect.Should().Be(1);
        londonSweepCount.RetainedCount.Should().Be(0);

        var londonErasure = await londonHost.Preview.PreviewErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: summerAsOf)
        );
        var londonErasureCount = londonErasure.Counts.Single(c =>
            c.EntityType == typeof(ValidationRow)
        );
        londonErasureCount.WouldAffect.Should().Be(1);
        londonErasureCount.RetainedCount.Should().Be(0);
    }

    [Fact]
    public async Task CheckErasureAsync_validates_arguments_rule_provider_and_execution_scope_before_readiness()
    {
        var readinessProbe = new CountingReadiness();
        var clock = new FakeTimeProvider(
            new DateTimeOffset(2026, 6, 15, 14, 30, 0, TimeSpan.FromHours(2))
        );

        // SingleTenant mode without IRetentionRuleProvider
        await using (
            var host = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: null,
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services =>
                {
                    services.AddSingleton<TimeProvider>(clock);
                    services.AddScoped<ICohortReadiness>(_ => readinessProbe);
                }
            )
        )
        {
            var nullRequest = () => host.Preview.CheckErasureAsync(null!);
            await nullRequest.Should().ThrowAsync<ArgumentNullException>();

            var blankKind = () =>
                host.Preview.CheckErasureAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("   ", Guid.NewGuid()))
                );
            await blankKind.Should().ThrowAsync<ArgumentException>();

            var invalidTx = () =>
                host.Preview.CheckErasureAsync(
                    RetentionErasureRequest.Untenanted(
                        ErasureScope.For("user", Guid.NewGuid()),
                        transaction: (ErasureTransaction)999
                    )
                );
            await invalidTx.Should().ThrowAsync<ArgumentOutOfRangeException>();

            var tenantedInSingleTenant = () =>
                host.Preview.CheckErasureAsync(
                    RetentionErasureRequest.Tenanted(
                        new TenantContext(Guid.NewGuid()),
                        ErasureScope.For("user", Guid.NewGuid())
                    )
                );
            await tenantedInSingleTenant.Should().ThrowAsync<InvalidOperationException>();

            var missingProvider = () =>
                host.Preview.CheckErasureAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("user", Guid.NewGuid()))
                );
            await missingProvider
                .Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("*IRetentionRuleProvider*");

            readinessProbe.Calls.Should().Be(0);
        }

        // MultiTenant mode validates empty Tenant.Id before readiness
        await using (
            var multiHost = await CreateHostAsync<MultiTenantValidationDbContext>(
                ruleProvider: new StaticRuleProvider(),
                configureOptions: options => options.MultiTenant("TenantId"),
                extraRegistrations: services =>
                {
                    services.AddSingleton<TimeProvider>(clock);
                    services.AddScoped<ICohortReadiness>(_ => readinessProbe);
                }
            )
        )
        {
            var emptyTenant = () =>
                multiHost.Preview.CheckErasureAsync(
                    RetentionErasureRequest.Tenanted(
                        new TenantContext(Guid.Empty),
                        ErasureScope.For("user", Guid.NewGuid())
                    )
                );
            await emptyTenant.Should().ThrowAsync<ArgumentException>();

            readinessProbe.Calls.Should().Be(0);
        }

        // ErasureTransaction.Caller succeeds without an active caller transaction, and CheckedAt
        // uses TimeProvider UTC while request.At drives LegalMin cutoffs.
        var subjectId = Guid.Parse("55555555-1111-1111-1111-111111111111");
        await using (
            var host = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "val-rows",
                        new RetentionRule(
                            RetentionPeriod.FromDays(30),
                            RetentionStrategy.Purge,
                            LegalMin: RetentionPeriod.FromDays(30)
                        )
                    )
                ),
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services => services.AddSingleton<TimeProvider>(clock)
            )
        )
        {
            host.Context.Set<ValidationRow>()
                .Add(
                    new ValidationRow
                    {
                        Id = 1,
                        UserId = subjectId,
                        Anchor = _asOf.AddDays(-10),
                    }
                );
            await host.Context.SaveChangesAsync();

            var atClock = await host.Preview.CheckErasureAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("user", subjectId),
                    at: null,
                    transaction: ErasureTransaction.Caller
                )
            );
            atClock
                .CheckedAt.Should()
                .Be(new DateTimeOffset(2026, 6, 15, 12, 30, 0, TimeSpan.Zero));
            atClock.CheckedAt.Offset.Should().Be(TimeSpan.Zero);
            atClock.CanErase.Should().BeFalse();
            atClock.BlockReason.Should().Be(ErasureBlockReason.LegalMinRetained);
            atClock.BlockingEntityType.Should().Be<ValidationRow>();
            atClock.BlockingCategory.Should().Be("val-rows");
            atClock.FailureMessage.Should().BeNull();
            atClock.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);

            var atFuture = await host.Preview.CheckErasureAsync(
                RetentionErasureRequest.Untenanted(
                    ErasureScope.For("user", subjectId),
                    at: _asOf.AddDays(60),
                    transaction: ErasureTransaction.Caller
                )
            );
            atFuture
                .CheckedAt.Should()
                .Be(new DateTimeOffset(2026, 6, 15, 12, 30, 0, TimeSpan.Zero));
            atFuture.CanErase.Should().BeTrue();
            atFuture.BlockReason.Should().Be(ErasureBlockReason.None);
            atFuture.BlockingEntityType.Should().BeNull();
            atFuture.BlockingCategory.Should().BeNull();
            atFuture.FailureMessage.Should().BeNull();
            atFuture.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);
        }

        // No-op execution scope fails loudly if it does not execute the work callback.
        await using (
            var noOpHost = await CreateHostAsync<ValidationPreviewDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "val-rows",
                        new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                    )
                ),
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services =>
                    services.AddScoped<IRetentionExecutionScope, NoOpExecutionScope>()
            )
        )
        {
            var act = () =>
                noOpHost.Preview.CheckErasureAsync(
                    RetentionErasureRequest.Untenanted(
                        ErasureScope.For("user", subjectId),
                        at: _asOf
                    )
                );
            await act.Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("*without producing a check result*");
        }
    }

    [Fact]
    public async Task CheckErasureAsync_reports_clean_zero_row_already_anonymised_blockers_child_first_order_and_zero_side_effects()
    {
        var capture = new StatementLogCapture(fixture);
        var stepRecorder = new RecordingRetentionStep<CheckErasureParent>();
        var factory = new CountingEmailFactory();

        var cleanSubject = Guid.Parse("61000000-0000-0000-0000-000000000001");
        var zeroRowSubject = Guid.Parse("61000000-0000-0000-0000-000000000002");
        var alreadyAnonSubject = Guid.Parse("61000000-0000-0000-0000-000000000003");
        var heldSubject = Guid.Parse("61000000-0000-0000-0000-000000000004");
        var legalMinSubject = Guid.Parse("61000000-0000-0000-0000-000000000005");
        var nullAnchorSubject = Guid.Parse("61000000-0000-0000-0000-000000000006");
        var fkBlockedSubject = Guid.Parse("61000000-0000-0000-0000-000000000007");
        var childHeldSubject = Guid.Parse("61000000-0000-0000-0000-000000000008");

        await using var host = await CreateHostAsync<CheckErasureDbContext>(
            ruleProvider: new StaticRuleProvider(
                (
                    "chk-parent",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(60)
                    )
                ),
                (
                    "chk-child",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "chk-anon",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Anonymise)
                )
            ),
            configureOptions: options =>
                options.SingleTenant().Anonymise(nameof(CheckErasureAnon.AnonymisedAt)),
            extraRegistrations: services =>
            {
                services.AddSingleton(factory);
                services.AddSingleton(stepRecorder);
                services.AddRetirementStep<
                    CheckErasureParent,
                    RecordingRetentionStep<CheckErasureParent>
                >();
            },
            connectionStringTransform: capture.BuildCapturedConnectionString
        );

        host.Context.Set<CheckErasureParent>()
            .AddRange([
                new CheckErasureParent
                {
                    Id = 1,
                    UserId = cleanSubject,
                    Anchor = _asOf.AddDays(-90),
                },
                new CheckErasureParent
                {
                    Id = 2,
                    UserId = heldSubject,
                    Anchor = _asOf.AddDays(-90),
                },
                new CheckErasureParent
                {
                    Id = 3,
                    UserId = legalMinSubject,
                    Anchor = _asOf.AddDays(-10),
                },
                new CheckErasureParent
                {
                    Id = 4,
                    UserId = nullAnchorSubject,
                    Anchor = null,
                },
                new CheckErasureParent
                {
                    Id = 5,
                    UserId = fkBlockedSubject,
                    Anchor = _asOf.AddDays(-90),
                },
                new CheckErasureParent
                {
                    Id = 6,
                    UserId = childHeldSubject,
                    Anchor = _asOf.AddDays(-90),
                },
            ]);

        host.Context.Set<CheckErasureChild>()
            .AddRange([
                new CheckErasureChild
                {
                    Id = 101,
                    ParentId = 5,
                    UserId = fkBlockedSubject,
                    Anchor = _asOf.AddDays(-90),
                },
                new CheckErasureChild
                {
                    Id = 102,
                    ParentId = 6,
                    UserId = childHeldSubject,
                    Anchor = _asOf.AddDays(-90),
                },
            ]);

        host.Context.Set<CheckErasureAnon>()
            .AddRange([
                new CheckErasureAnon
                {
                    Id = 1,
                    UserId = cleanSubject,
                    Anchor = _asOf.AddDays(-1),
                    Email = "clean@example.com",
                },
                new CheckErasureAnon
                {
                    Id = 2,
                    UserId = alreadyAnonSubject,
                    Anchor = _asOf.AddDays(-1),
                    Email = "redacted@example.com",
                    AnonymisedAt = _asOf.AddHours(-2),
                },
            ]);

        await host.Context.SaveChangesAsync();

        await host.PlaceHoldAsync<CheckErasureParent>(2, "parent-hold");
        await host.PlaceHoldAsync<CheckErasureChild>(102, "child-hold");

        var parentSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_chk_parent"
        );
        var childSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_chk_child"
        );
        var anonSnapshotBefore = await ReadTableSnapshotAsync(
            host.Database.AdminConnectionString,
            "public.pv_chk_anon"
        );

        var statementsBefore = await capture.ReadStatementsAsync();

        // 1. Clean erasable subject matches PreviewErasureAsync.WouldCompleteErasure
        var cleanPreview = await host.Preview.PreviewErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", cleanSubject), at: _asOf)
        );
        cleanPreview.WouldCompleteErasure.Should().BeTrue();
        cleanPreview.ErasureBlockReasons.Should().Be(ErasureBlockReason.None);

        var cleanCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", cleanSubject), at: _asOf)
        );
        cleanCheck.CheckedAt.Should().Be(_asOf);
        cleanCheck.CanErase.Should().BeTrue();
        cleanCheck.BlockReason.Should().Be(ErasureBlockReason.None);
        cleanCheck.BlockingEntityType.Should().BeNull();
        cleanCheck.BlockingCategory.Should().BeNull();
        cleanCheck.FailureMessage.Should().BeNull();
        cleanCheck
            .Caveats.Should()
            .Equal(
                RetentionPreviewService.SnapshotCaveat,
                RetentionPreviewService.ForeignKeyChainCaveat
            );

        // 2. Zero-row subject
        var zeroRowCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", zeroRowSubject), at: _asOf)
        );
        zeroRowCheck.CanErase.Should().BeTrue();
        zeroRowCheck.BlockReason.Should().Be(ErasureBlockReason.None);
        zeroRowCheck.BlockingEntityType.Should().BeNull();
        zeroRowCheck.BlockingCategory.Should().BeNull();
        zeroRowCheck.FailureMessage.Should().BeNull();

        // 3. Already-anonymised subject
        var alreadyAnonCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("user", alreadyAnonSubject),
                at: _asOf
            )
        );
        alreadyAnonCheck.CanErase.Should().BeTrue();
        alreadyAnonCheck.BlockReason.Should().Be(ErasureBlockReason.None);

        // 4. Held
        var heldCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", heldSubject), at: _asOf)
        );
        heldCheck.CanErase.Should().BeFalse();
        heldCheck.BlockReason.Should().Be(ErasureBlockReason.Held);
        heldCheck.BlockingEntityType.Should().Be<CheckErasureParent>();
        heldCheck.BlockingCategory.Should().Be("chk-parent");
        heldCheck.FailureMessage.Should().BeNull();

        // 5. LegalMinRetained (within LegalMin)
        var legalMinCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", legalMinSubject), at: _asOf)
        );
        legalMinCheck.CanErase.Should().BeFalse();
        legalMinCheck.BlockReason.Should().Be(ErasureBlockReason.LegalMinRetained);
        legalMinCheck.BlockingEntityType.Should().Be<CheckErasureParent>();
        legalMinCheck.BlockingCategory.Should().Be("chk-parent");
        legalMinCheck.FailureMessage.Should().BeNull();

        // 6. LegalMinRetained (NULL anchor under positive LegalMin)
        var nullAnchorCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("user", nullAnchorSubject),
                at: _asOf
            )
        );
        nullAnchorCheck.CanErase.Should().BeFalse();
        nullAnchorCheck.BlockReason.Should().Be(ErasureBlockReason.LegalMinRetained);
        nullAnchorCheck.BlockingEntityType.Should().Be<CheckErasureParent>();
        nullAnchorCheck.BlockingCategory.Should().Be("chk-parent");
        nullAnchorCheck.FailureMessage.Should().BeNull();

        // 7. ForeignKeyBlocked (with ForeignKeyChainCaveat present)
        var fkBlockedCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("user", fkBlockedSubject),
                at: _asOf
            )
        );
        fkBlockedCheck.CanErase.Should().BeFalse();
        fkBlockedCheck.BlockReason.Should().Be(ErasureBlockReason.ForeignKeyBlocked);
        fkBlockedCheck.BlockingEntityType.Should().Be<CheckErasureParent>();
        fkBlockedCheck.BlockingCategory.Should().Be("chk-parent");
        fkBlockedCheck.FailureMessage.Should().BeNull();
        fkBlockedCheck
            .Caveats.Should()
            .Equal(
                RetentionPreviewService.SnapshotCaveat,
                RetentionPreviewService.ForeignKeyChainCaveat
            );

        // 8. Child-first root-cause ordering: child hold is reported before parent FK block
        var childHeldCheck = await host.Preview.CheckErasureAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("user", childHeldSubject),
                at: _asOf
            )
        );
        childHeldCheck.CanErase.Should().BeFalse();
        childHeldCheck.BlockReason.Should().Be(ErasureBlockReason.Held);
        childHeldCheck.BlockingEntityType.Should().Be<CheckErasureChild>();
        childHeldCheck.BlockingCategory.Should().Be("chk-child");
        childHeldCheck.FailureMessage.Should().BeNull();
        childHeldCheck.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);

        // 9. Zero side effects: no factory calls, retirement steps, ledger rows, mutations, or
        // locks/writes in SQL statements
        var statementsAfter = await capture.ReadStatementsAsync();
        var checkStatements = statementsAfter.Skip(statementsBefore.Count).ToList();

        factory.CreateCalls.Should().Be(0);
        stepRecorder.Calls.Should().Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_runs"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_entity_summaries"
            )
        )
            .Should()
            .Be(0);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows"
            )
        )
            .Should()
            .Be(0);

        (await ReadTableSnapshotAsync(host.Database.AdminConnectionString, "public.pv_chk_parent"))
            .Should()
            .Equal(parentSnapshotBefore);
        (await ReadTableSnapshotAsync(host.Database.AdminConnectionString, "public.pv_chk_child"))
            .Should()
            .Equal(childSnapshotBefore);
        (await ReadTableSnapshotAsync(host.Database.AdminConnectionString, "public.pv_chk_anon"))
            .Should()
            .Equal(anonSnapshotBefore);

        checkStatements.Should().NotBeEmpty();
        AssertReadOnlyStatements(checkStatements);
    }

    [Fact]
    public async Task CheckErasureAsync_short_circuits_on_first_blocking_entity_and_entity_failures()
    {
        var subjectId = Guid.Parse("62000000-0000-0000-0000-000000000001");

        // 1. Short-circuit once first ordered entity blocks: parent & anon entities are not queried
        var queriedEntities = new List<Type>();
        await using (
            var host = await CreateHostAsync<CheckErasureDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "chk-parent",
                        new RetentionRule(
                            RetentionPeriod.FromYears(10),
                            RetentionStrategy.Purge,
                            LegalMin: RetentionPeriod.FromDays(60)
                        )
                    ),
                    (
                        "chk-child",
                        new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                    ),
                    (
                        "chk-anon",
                        new RetentionRule(
                            RetentionPeriod.FromYears(10),
                            RetentionStrategy.Anonymise
                        )
                    )
                ),
                configureOptions: options =>
                    options.SingleTenant().Anonymise(nameof(CheckErasureAnon.AnonymisedAt)),
                extraRegistrations: services =>
                {
                    services.AddSingleton<CountingEmailFactory>();
                    DecoratePreviewStore(services, queriedEntities);
                }
            )
        )
        {
            host.Context.Set<CheckErasureParent>()
                .Add(
                    new CheckErasureParent
                    {
                        Id = 1,
                        UserId = subjectId,
                        Anchor = _asOf.AddDays(-90),
                    }
                );
            host.Context.Set<CheckErasureChild>()
                .Add(
                    new CheckErasureChild
                    {
                        Id = 101,
                        ParentId = 1,
                        UserId = subjectId,
                        Anchor = _asOf.AddDays(-90),
                    }
                );
            host.Context.Set<CheckErasureAnon>()
                .Add(
                    new CheckErasureAnon
                    {
                        Id = 1,
                        UserId = subjectId,
                        Anchor = _asOf.AddDays(-1),
                        Email = "a@example.com",
                    }
                );
            await host.Context.SaveChangesAsync();

            await host.PlaceHoldAsync<CheckErasureChild>(101, "child-hold");

            var result = await host.Preview.CheckErasureAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
            );

            result.CanErase.Should().BeFalse();
            result.BlockReason.Should().Be(ErasureBlockReason.Held);
            result.BlockingEntityType.Should().Be<CheckErasureChild>();
            result.BlockingCategory.Should().Be("chk-child");
            queriedEntities
                .Should()
                .Equal(
                    [typeof(CheckErasureAnon), typeof(CheckErasureChild)],
                    "CheckErasureAsync must stop before querying CheckErasureParent once CheckErasureChild blocks"
                );
        }

        // 2. EntityFailure (missing rule): zero table queries; BlockingEntityType/Category/Message
        // are populated
        var missingRuleQueries = new List<Type>();
        await using (
            var missingRuleHost = await CreateHostAsync<ErasurePreviewDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "er-parent",
                        new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                    ),
                    (
                        "er-child",
                        new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                    ),
                    (
                        "er-anon",
                        new RetentionRule(
                            RetentionPeriod.FromYears(10),
                            RetentionStrategy.Anonymise
                        )
                    ),
                    ("er-missing", null)
                ),
                configureOptions: options =>
                    options.SingleTenant().Anonymise(nameof(ErasureAnonRow.AnonymisedAt)),
                extraRegistrations: services => DecoratePreviewStore(services, missingRuleQueries)
            )
        )
        {
            var result = await missingRuleHost.Preview.CheckErasureAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
            );

            result.CanErase.Should().BeFalse();
            result.BlockReason.Should().Be(ErasureBlockReason.EntityFailure);
            result.BlockingEntityType.Should().Be<ErasureMissingRuleRow>();
            result.BlockingCategory.Should().Be("er-missing");
            result
                .FailureMessage.Should()
                .Contain("er-missing")
                .And.Contain(nameof(ErasureMissingRuleRow));
            result.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);
            missingRuleQueries
                .Should()
                .BeEmpty("CheckErasureAsync must not query any table after an EntityFailure");
        }

        // 3. EntityFailure (invalid anonymisation metadata): zero table queries
        var invalidAnonQueries = new List<Type>();
        await using (
            var invalidAnonHost = await CreateHostAsync<CheckErasureAnonFailureDbContext>(
                ruleProvider: new StaticRuleProvider(
                    (
                        "chk-anon-nomarker",
                        new RetentionRule(
                            RetentionPeriod.FromYears(10),
                            RetentionStrategy.Anonymise
                        )
                    )
                ),
                configureOptions: options => options.SingleTenant(),
                extraRegistrations: services => DecoratePreviewStore(services, invalidAnonQueries)
            )
        )
        {
            var result = await invalidAnonHost.Preview.CheckErasureAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
            );

            result.CanErase.Should().BeFalse();
            result.BlockReason.Should().Be(ErasureBlockReason.EntityFailure);
            result.BlockingEntityType.Should().Be<CheckErasureAnonNoMarker>();
            result.BlockingCategory.Should().Be("chk-anon-nomarker");
            result
                .FailureMessage.Should()
                .NotBeNullOrWhiteSpace()
                .And.Contain(nameof(CheckErasureAnonNoMarker));
            result.Caveats.Should().Equal(RetentionPreviewService.SnapshotCaveat);
            invalidAnonQueries
                .Should()
                .BeEmpty("CheckErasureAsync must not query any table after an EntityFailure");
        }
    }

    [Fact]
    public async Task CheckErasureAsync_enforces_RLS_multi_tenant_isolation()
    {
        var tenantA = Guid.Parse("63000000-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var tenantB = Guid.Parse("63000000-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var subjectId = Guid.Parse("63000000-cccc-cccc-cccc-cccccccccccc");

        await using var db = await fixture.CreateDatabaseAsync();

        await using (
            var migratorHost = await CreateHostAsync<RlsPreviewDbContext>(
                ruleProvider: new StaticRuleProvider(),
                configureOptions: options => options.MultiTenant("TenantId"),
                existingDatabase: db
            )
        )
        {
            await migratorHost.Readiness.EnsureReadyAsync();

            await TestSqlHelpers.ExecuteSqlAsync(
                db.AdminConnectionString,
                $"""
                INSERT INTO public.pv_rls_tenanted ("Id", "TenantId", "UserId", "Anchor") VALUES
                    (1, '{tenantA:D}', '{subjectId:D}', '{_asOf.AddDays(-60):O}'),
                    (2, '{tenantB:D}', '{subjectId:D}', '{_asOf.AddDays(-60):O}');
                """
            );

            // Place a hold on tenantB's row for the same subjectId
            await migratorHost.PlaceHoldAsync<RlsTenantedRow>(
                2,
                "tenant-b-hold",
                tenantId: tenantB
            );
        }

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            GRANT SELECT, INSERT, UPDATE, DELETE ON public.pv_rls_tenanted TO cohort_app_tenant;
            GRANT SELECT, INSERT, UPDATE, DELETE ON public.pv_rls_tenantless TO cohort_app_system;
            GRANT SELECT ON public.retention_holds TO cohort_app_tenant, cohort_app_system;

            ALTER TABLE public.pv_rls_tenanted ENABLE ROW LEVEL SECURITY;
            CREATE POLICY pv_rls_tenant_isolation ON public.pv_rls_tenanted
                USING ("TenantId" = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

            ALTER TABLE public.pv_rls_tenantless ENABLE ROW LEVEL SECURITY;
            CREATE POLICY pv_rls_system_only ON public.pv_rls_tenantless
                USING (current_user = 'cohort_app_system');
            """
        );

        var insideScopeFlags = new List<bool>();
        RlsTestExecutionScope? activeScope = null;
        var ruleProvider = new DelegateRuleProvider(_ =>
        {
            insideScopeFlags.Add(activeScope?.IsInsideScope ?? false);
            return new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge);
        });

        var services = new ServiceCollection();
        services.AddDbContext<RlsPreviewDbContext>(o => o.UseNpgsql(db.TenantRoleConnectionString));
        services.AddCohort<RlsPreviewDbContext>(options => options.MultiTenant("TenantId"));
        services.AddSingleton<IRetentionRuleProvider>(ruleProvider);
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));
        services.AddScoped<IRetentionExecutionScope>(sp =>
        {
            activeScope = new RlsTestExecutionScope(
                sp.GetRequiredService<RlsPreviewDbContext>(),
                db.SystemRoleConnectionString
            );
            return activeScope;
        });

        await using var provider = services.BuildServiceProvider();

        // Tenant A has no hold and must not see Tenant B's held row for the same subject
        await using (var scopeA = provider.CreateAsyncScope())
        {
            var preview = scopeA.ServiceProvider.GetRequiredService<IRetentionPreview>();
            var checkA = await preview.CheckErasureAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(tenantA),
                    ErasureScope.For("user", subjectId),
                    at: _asOf
                )
            );
            checkA.CanErase.Should().BeTrue();
            checkA.BlockReason.Should().Be(ErasureBlockReason.None);
            checkA.BlockingEntityType.Should().BeNull();
            checkA.BlockingCategory.Should().BeNull();
            checkA.FailureMessage.Should().BeNull();

            activeScope!
                .Contexts.OfType<RetentionExecutionContext.Tenant>()
                .Should()
                .Contain(t => t.TenantId == tenantA);
        }

        // Tenant B sees its own held row
        await using (var scopeB = provider.CreateAsyncScope())
        {
            var preview = scopeB.ServiceProvider.GetRequiredService<IRetentionPreview>();
            var checkB = await preview.CheckErasureAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(tenantB),
                    ErasureScope.For("user", subjectId),
                    at: _asOf
                )
            );
            checkB.CanErase.Should().BeFalse();
            checkB.BlockReason.Should().Be(ErasureBlockReason.Held);
            checkB.BlockingEntityType.Should().Be<RlsTenantedRow>();
            checkB.BlockingCategory.Should().Be("rls-tenanted");
            checkB.FailureMessage.Should().BeNull();

            activeScope!
                .Contexts.OfType<RetentionExecutionContext.Tenant>()
                .Should()
                .Contain(t => t.TenantId == tenantB);
        }

        insideScopeFlags.Should().NotBeEmpty().And.OnlyContain(inScope => inScope);
    }

    private async Task<PreviewTestHost<TContext>> CreateHostAsync<TContext>(
        IRetentionRuleProvider? ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Action<IServiceCollection>? extraRegistrations = null,
        Func<string, string>? connectionStringTransform = null,
        Func<TContext, string, Task>? afterEnsureCreated = null,
        TestPostgresDatabase? existingDatabase = null
    )
        where TContext : DbContext
    {
        var ownsDatabase = existingDatabase is null;
        var db = existingDatabase ?? await fixture.CreateDatabaseAsync();
        var connStr = connectionStringTransform is not null
            ? connectionStringTransform(db.MigratorConnectionString)
            : db.MigratorConnectionString;

        var services = new ServiceCollection();
        services.AddDbContext<TContext>(o => o.UseNpgsql(connStr));
        services.AddCohort<TContext>(configureOptions);
        if (ruleProvider is not null)
        {
            services.AddSingleton(ruleProvider);
        }

        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));
        extraRegistrations?.Invoke(services);

        var provider = services.BuildServiceProvider();
        var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TContext>();
        await context.Database.EnsureCreatedAsync();

        if (afterEnsureCreated is not null)
        {
            await afterEnsureCreated(context, db.MigratorConnectionString);
        }

        var preview = scope.ServiceProvider.GetRequiredService<IRetentionPreview>();
        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        var readiness = scope.ServiceProvider.GetRequiredService<ICohortReadiness>();
        return new PreviewTestHost<TContext>(
            db,
            ownsDatabase,
            provider,
            scope,
            context,
            preview,
            holds,
            readiness
        );
    }

    private static void AssertReadOnlyStatements(IReadOnlyList<string> statements)
    {
        foreach (var sql in statements)
        {
            var upper = sql.ToUpperInvariant();
            upper.Should().NotContain("FOR UPDATE", $"preview emitted lock statement: {sql}");
            upper.Should().NotContain("SAVEPOINT", $"preview emitted savepoint statement: {sql}");
            upper.Should().NotContain("DELETE ", $"preview emitted DELETE statement: {sql}");
            upper.Should().NotContain("UPDATE ", $"preview emitted UPDATE statement: {sql}");
            upper.Should().NotContain("INSERT ", $"preview emitted INSERT statement: {sql}");
        }
    }

    private static async Task<List<string>> ReadTableSnapshotAsync(
        string connectionString,
        string qualifiedTable
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"SELECT row_to_json(t)::text FROM {qualifiedTable} t ORDER BY 1;",
            conn
        );
        var rows = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    private sealed class PreviewTestHost<TContext>(
        TestPostgresDatabase database,
        bool ownsDatabase,
        ServiceProvider provider,
        AsyncServiceScope scope,
        TContext context,
        IRetentionPreview preview,
        IRetentionHolds holds,
        ICohortReadiness readiness
    ) : IAsyncDisposable
        where TContext : DbContext
    {
        public TestPostgresDatabase Database => database;
        public TContext Context => context;
        public IRetentionPreview Preview => preview;
        public IRetentionHolds Holds => holds;
        public ICohortReadiness Readiness => readiness;

        public async Task PlaceHoldAsync<TEntity>(
            object key,
            string reason,
            Guid? tenantId = null,
            DateTimeOffset? expiresAt = null
        )
        {
            var registry = await readiness.EnsureReadyAsync();
            var entityId = registry.Entities.Single(e => e.EntityType == typeof(TEntity)).EntityId;
            var outcome = await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(entityId, tenantId, key),
                    reason,
                    expiresAt
                )
            );
            outcome.Should().Be(PlaceHoldOutcome.Placed);
        }

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await provider.DisposeAsync();
            if (ownsDatabase)
            {
                await database.DisposeAsync();
            }
        }
    }

    private sealed class CountingReadiness : ICohortReadiness
    {
        public int Calls { get; private set; }

        public Task<IRetentionRegistry> EnsureReadyAsync(
            CancellationToken cancellationToken = default
        )
        {
            Calls++;
            throw new InvalidOperationException("Readiness should not have been called.");
        }
    }

    private sealed class NoOpExecutionScope : IRetentionExecutionScope
    {
        public Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        ) => Task.CompletedTask;
    }

    private sealed class RecordingRetentionStep<TEntity> : IRetentionStep<TEntity>
        where TEntity : class
    {
        public int Calls { get; private set; }

        public Task ExecuteAsync(
            TEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            Calls++;
            return Task.CompletedTask;
        }
    }

    private sealed class CountingEmailFactory : IAnonymiseValueFactory
    {
        public int CreateCalls { get; private set; }
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context)
        {
            CreateCalls++;
            return "redacted@example.com";
        }
    }

    private sealed class UnregisteredDependency;

    private sealed class UnregisteredFactory(UnregisteredDependency dependency)
        : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context) => dependency.ToString();
    }

    private sealed class RlsTestExecutionScope(
        RlsPreviewDbContext dbContext,
        string systemRoleConnectionString
    ) : IRetentionExecutionScope
    {
        private readonly List<RetentionExecutionContext> _contexts = [];

        public IReadOnlyList<RetentionExecutionContext> Contexts => _contexts;
        public bool IsInsideScope { get; private set; }

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            _contexts.Add(context);
            IsInsideScope = true;
            try
            {
                if (context is RetentionExecutionContext.Tenant tenant)
                {
                    await using var tx = await dbContext.Database.BeginTransactionAsync(
                        cancellationToken
                    );
                    await dbContext.Database.ExecuteSqlRawAsync(
                        "SELECT set_config('app.tenant_id', {0}, true);",
                        [tenant.TenantId.ToString("D")],
                        cancellationToken
                    );
                    await work();
                    await tx.CommitAsync(cancellationToken);
                }
                else
                {
                    var previousConnectionString = dbContext.Database.GetConnectionString();
                    dbContext.Database.SetConnectionString(systemRoleConnectionString);
                    try
                    {
                        await work();
                    }
                    finally
                    {
                        await dbContext.Database.CloseConnectionAsync();
                        if (previousConnectionString is not null)
                        {
                            dbContext.Database.SetConnectionString(previousConnectionString);
                        }
                    }
                }
            }
            finally
            {
                IsInsideScope = false;
            }
        }
    }

    // ---- Validation DbContexts ----

    [Retain("val-rows", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000001")]
    private sealed class ValidationRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class ValidationPreviewDbContext(
        DbContextOptions<ValidationPreviewDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ValidationRow>().ToTable("pv_val_rows");
        }
    }

    [Retain("mt-val", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000002")]
    private sealed class MultiTenantValidationRow
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MultiTenantValidationDbContext(
        DbContextOptions<MultiTenantValidationDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MultiTenantValidationRow>().ToTable("pv_mt_val_rows");
        }
    }

    // ---- Sweep DbContexts ----

    [Retain("purge-parent", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000003")]
    private sealed class SweepPurgeParent
    {
        public int Id { get; set; }
        public DateTimeOffset? Anchor { get; set; }
    }

    [Retain("purge-child", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000004")]
    private sealed class SweepPurgeChild
    {
        public int Id { get; set; }
        public int ParentId { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("soft-flag", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000005")]
    private sealed class SweepSoftFlagRow
    {
        public int Id { get; set; }
        public DateTimeOffset? Anchor { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [Retain("anon-valid", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000006")]
    private sealed class SweepAnonValidRow
    {
        public int Id { get; set; }
        public DateTimeOffset? Anchor { get; set; }

        [AnonymiseWith(typeof(CountingEmailFactory))]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("anon-no-marker", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000007")]
    private sealed class SweepAnonNoMarkerRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "x")]
        public string Email { get; set; } = string.Empty;
    }

    [Retain("anon-bad-factory", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000008")]
    private sealed class SweepAnonBadFactoryRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(UnregisteredFactory))]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("missing-rule", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000009")]
    private sealed class SweepMissingRuleRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class SweepPreviewDbContext(DbContextOptions<SweepPreviewDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<SweepPurgeParent>().ToTable("pv_sweep_parent");
            modelBuilder.Entity<SweepPurgeChild>(b =>
            {
                b.ToTable("pv_sweep_child");
                b.HasOne<SweepPurgeParent>()
                    .WithMany()
                    .HasForeignKey(c => c.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<SweepSoftFlagRow>().ToTable("pv_sweep_soft_flag");
            modelBuilder.Entity<SweepAnonValidRow>().ToTable("pv_sweep_anon_valid");
            modelBuilder.Entity<SweepAnonNoMarkerRow>().ToTable("pv_sweep_anon_nomarker");
            modelBuilder.Entity<SweepAnonBadFactoryRow>().ToTable("pv_sweep_anon_badfactory");
            modelBuilder.Entity<SweepMissingRuleRow>().ToTable("pv_sweep_missing_rule");
        }
    }

    [Retain("soft-ts", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000010")]
    private sealed class SweepSoftTimestampRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [Retain("standalone-purge", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000011")]
    private sealed class StandalonePurgeRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TimestampOnlySoftDeleteDbContext(
        DbContextOptions<TimestampOnlySoftDeleteDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<SweepSoftTimestampRow>().ToTable("pv_sweep_soft_ts");
            modelBuilder.Entity<StandalonePurgeRow>().ToTable("pv_standalone_purge");
        }
    }

    // ---- Erasure DbContext ----

    [Retain("er-parent", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000012")]
    private sealed class ErasurePurgeParent
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [Retain("er-child", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000013")]
    private sealed class ErasurePurgeChild
    {
        public int Id { get; set; }
        public int ParentId { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("er-anon", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000014")]
    private sealed class ErasureAnonRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public string UserKey { get; set; } = string.Empty;

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "redacted@example.com")]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("er-missing", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000015")]
    private sealed class ErasureMissingRuleRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class ErasurePreviewDbContext(DbContextOptions<ErasurePreviewDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasurePurgeParent>().ToTable("pv_er_parent");
            modelBuilder.Entity<ErasurePurgeChild>(b =>
            {
                b.ToTable("pv_er_child");
                b.HasOne<ErasurePurgeParent>()
                    .WithMany()
                    .HasForeignKey(c => c.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<ErasureAnonRow>().ToTable("pv_er_anon");
            modelBuilder.Entity<ErasureMissingRuleRow>().ToTable("pv_er_missing");
        }
    }

    // ---- Complex Mappings DbContext ----

    [Retain("tph-base", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000016")]
    private class TphDualBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tph-sub", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000017")]
    private sealed class TphDualDerived : TphDualBase
    {
        public string? Extra { get; set; }
    }

    [Retain("tph-empty-base", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000018")]
    private abstract class TphEmptyBase
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tph-empty-a", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000019")]
    private sealed class TphEmptyLeaf : TphEmptyBase;

    [Retain("tpt-base", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000020")]
    private abstract class TptBase
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TptOwnedLeaf : TptBase
    {
        [ErasureSubject("user")]
        public Guid DescendantUserId { get; set; }
    }

    [Retain("tpt-derived", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000026")]
    private sealed class TptMarkedDerived : TptBase
    {
        [ErasureSubject("user")]
        public Guid DerivedUserId { get; set; }
    }

    [Retain("tpt-ref", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000021")]
    private sealed class TptDescendantBlocker
    {
        public int Id { get; set; }
        public int TptLeafId { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tpt-base-ref", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000027")]
    private sealed class TptBaseBlocker
    {
        public int Id { get; set; }
        public int TptBaseId { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tpc-base", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000022")]
    private abstract class TpcBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TpcConcreteAlpha : TpcBase;

    private sealed class TpcConcreteBeta : TpcBase;

    [Retain("part-events", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000023")]
    private sealed class PartitionedEventRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class ComplexMappingsPreviewDbContext(
        DbContextOptions<ComplexMappingsPreviewDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphDualBase>(b =>
            {
                b.ToTable("pv_tph_dual");
                b.HasDiscriminator<string>("Kind")
                    .HasValue<TphDualBase>("base")
                    .HasValue<TphDualDerived>("derived");
            });

            modelBuilder.Entity<TphEmptyBase>(b =>
            {
                b.ToTable("pv_tph_empty");
                b.HasDiscriminator<string>("Kind").HasValue<TphEmptyLeaf>("leaf");
            });

            modelBuilder.Entity<TptBase>().ToTable("pv_tpt_base");
            modelBuilder.Entity<TptOwnedLeaf>().ToTable("pv_tpt_leaf");
            modelBuilder.Entity<TptMarkedDerived>().ToTable("pv_tpt_derived");
            modelBuilder.Entity<TptDescendantBlocker>(b =>
            {
                b.ToTable("pv_tpt_blocker");
                b.HasOne<TptOwnedLeaf>()
                    .WithMany()
                    .HasForeignKey(x => x.TptLeafId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<TptBaseBlocker>(b =>
            {
                b.ToTable("pv_tpt_base_blocker");
                b.HasOne<TptBase>()
                    .WithMany()
                    .HasForeignKey(x => x.TptBaseId)
                    .OnDelete(DeleteBehavior.Restrict);
            });

            modelBuilder.Entity<TpcBase>().UseTpcMappingStrategy();
            modelBuilder.Entity<TpcConcreteAlpha>().ToTable("pv_tpc_alpha");
            modelBuilder.Entity<TpcConcreteBeta>().ToTable("pv_tpc_beta");

            modelBuilder.Entity<PartitionedEventRow>(b =>
            {
                b.ToTable("pv_part_events");
                b.HasKey(e => new { e.Id, e.Anchor });
            });
        }
    }

    private static void DecoratePreviewStore(
        IServiceCollection services,
        List<Type> queriedEntities
    )
    {
        var descriptor = services.Last(s => s.ServiceType == typeof(IRetentionPreviewStore));
        services.Remove(descriptor);
        services.AddScoped(descriptor.ImplementationType!);
        services.AddScoped<IRetentionPreviewStore>(sp => new CountingPreviewStore(
            (IRetentionPreviewStore)sp.GetRequiredService(descriptor.ImplementationType!),
            queriedEntities
        ));
    }

    private sealed class CountingPreviewStore(
        IRetentionPreviewStore inner,
        List<Type> queriedEntities
    ) : IRetentionPreviewStore
    {
        public Task<EntityPreviewCount> PreviewEntityAsync(
            string cohortSchema,
            Guid? tenantId,
            DateTimeOffset asOf,
            RetentionWorkItem item,
            CancellationToken cancellationToken = default
        ) => inner.PreviewEntityAsync(cohortSchema, tenantId, asOf, item, cancellationToken);

        public Task<ErasureBlockReason> FindFirstBlockerAsync(
            string cohortSchema,
            Guid? tenantId,
            DateTimeOffset asOf,
            RetentionWorkItem item,
            CancellationToken cancellationToken = default
        )
        {
            queriedEntities.Add(item.Entity.EntityType);
            return inner.FindFirstBlockerAsync(
                cohortSchema,
                tenantId,
                asOf,
                item,
                cancellationToken
            );
        }
    }

    // ---- CheckErasure DbContexts ----

    [Retain("chk-parent", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000030")]
    private sealed class CheckErasureParent
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [Retain("chk-child", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000031")]
    private sealed class CheckErasureChild
    {
        public int Id { get; set; }
        public int ParentId { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("chk-anon", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000032")]
    private sealed class CheckErasureAnon
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(CountingEmailFactory))]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class CheckErasureDbContext(DbContextOptions<CheckErasureDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<CheckErasureParent>().ToTable("pv_chk_parent");
            modelBuilder.Entity<CheckErasureChild>(b =>
            {
                b.ToTable("pv_chk_child");
                b.HasOne<CheckErasureParent>()
                    .WithMany()
                    .HasForeignKey(c => c.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<CheckErasureAnon>().ToTable("pv_chk_anon");
        }
    }

    [Retain("chk-anon-nomarker", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000033")]
    private sealed class CheckErasureAnonNoMarker
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "x")]
        public string Email { get; set; } = string.Empty;
    }

    private sealed class CheckErasureAnonFailureDbContext(
        DbContextOptions<CheckErasureAnonFailureDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<CheckErasureAnonNoMarker>().ToTable("pv_chk_anon_nomarker");
        }
    }

    // ---- RLS DbContext ----

    [Retain("rls-tenanted", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000024")]
    private sealed class RlsTenantedRow
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("rls-tenantless", nameof(Anchor))]
    [RetentionEntityId("10000000-0000-0000-0000-000000000025")]
    [RetentionTenantless]
    private sealed class RlsTenantlessRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class RlsPreviewDbContext(DbContextOptions<RlsPreviewDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<RlsTenantedRow>().ToTable("pv_rls_tenanted");
            modelBuilder.Entity<RlsTenantlessRow>().ToTable("pv_rls_tenantless");
        }
    }
}
