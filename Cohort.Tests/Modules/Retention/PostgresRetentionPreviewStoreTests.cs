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
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class PostgresRetentionPreviewStoreTests(PostgresContainerFixture postgres)
{
    private static readonly DateTimeOffset _asOf = new(2026, 4, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _cutoff = _asOf.AddDays(-30);
    private static readonly DateOnly _cutoffDate = DateOnly.FromDateTime(_cutoff.UtcDateTime);

    [Fact]
    public void RetentionPreviewResult_derives_ErasureBlockReasons_and_WouldCompleteErasure()
    {
        var empty = new RetentionPreviewResult(_asOf, [], [], []);
        empty.ErasureBlockReasons.Should().Be(ErasureBlockReason.None);
        empty.WouldCompleteErasure.Should().BeTrue();

        var cleanAndSkippedAndNullAnchor = new RetentionPreviewResult(
            _asOf,
            [
                new EntityPreviewCount(
                    typeof(PlainParentRecord),
                    "plain-parents",
                    null,
                    RetentionStrategy.Purge,
                    WouldAffect: 3,
                    HeldCount: 0,
                    CurrentlyBlockedCount: 0,
                    SkippedCount: 0,
                    NullAnchorCount: 2,
                    RetainedCount: 0
                ),
                new EntityPreviewCount(
                    typeof(AnonymisePreviewRecord),
                    "anon-preview",
                    null,
                    RetentionStrategy.Anonymise,
                    WouldAffect: 1,
                    HeldCount: 0,
                    CurrentlyBlockedCount: 0,
                    SkippedCount: 4,
                    NullAnchorCount: 0,
                    RetainedCount: 0
                ),
            ],
            [],
            []
        );
        cleanAndSkippedAndNullAnchor.ErasureBlockReasons.Should().Be(ErasureBlockReason.None);
        cleanAndSkippedAndNullAnchor.WouldCompleteErasure.Should().BeTrue();

        var heldOnly = new RetentionPreviewResult(
            _asOf,
            [
                new EntityPreviewCount(
                    typeof(PlainParentRecord),
                    "plain-parents",
                    null,
                    RetentionStrategy.Purge,
                    WouldAffect: 0,
                    HeldCount: 1,
                    CurrentlyBlockedCount: 0,
                    SkippedCount: 0,
                    NullAnchorCount: 0,
                    RetainedCount: 0
                ),
            ],
            [],
            []
        );
        heldOnly.ErasureBlockReasons.Should().Be(ErasureBlockReason.Held);
        heldOnly.WouldCompleteErasure.Should().BeFalse();

        var fkBlockedOnly = new RetentionPreviewResult(
            _asOf,
            [
                new EntityPreviewCount(
                    typeof(PlainParentRecord),
                    "plain-parents",
                    null,
                    RetentionStrategy.Purge,
                    WouldAffect: 0,
                    HeldCount: 0,
                    CurrentlyBlockedCount: 2,
                    SkippedCount: 0,
                    NullAnchorCount: 0,
                    RetainedCount: 0
                ),
            ],
            [],
            []
        );
        fkBlockedOnly.ErasureBlockReasons.Should().Be(ErasureBlockReason.ForeignKeyBlocked);
        fkBlockedOnly.WouldCompleteErasure.Should().BeFalse();

        var legalMinOnly = new RetentionPreviewResult(
            _asOf,
            [
                new EntityPreviewCount(
                    typeof(PlainParentRecord),
                    "plain-parents",
                    null,
                    RetentionStrategy.Purge,
                    WouldAffect: 0,
                    HeldCount: 0,
                    CurrentlyBlockedCount: 0,
                    SkippedCount: 0,
                    NullAnchorCount: 0,
                    RetainedCount: 1
                ),
            ],
            [],
            []
        );
        legalMinOnly.ErasureBlockReasons.Should().Be(ErasureBlockReason.LegalMinRetained);
        legalMinOnly.WouldCompleteErasure.Should().BeFalse();

        var entityFailureOnly = new RetentionPreviewResult(
            _asOf,
            [],
            ["No retention rule resolved for category 'plain-parents'."],
            []
        );
        entityFailureOnly.ErasureBlockReasons.Should().Be(ErasureBlockReason.EntityFailure);
        entityFailureOnly.WouldCompleteErasure.Should().BeFalse();

        var combined = new RetentionPreviewResult(
            _asOf,
            [
                new EntityPreviewCount(
                    typeof(PlainParentRecord),
                    "plain-parents",
                    null,
                    RetentionStrategy.Purge,
                    WouldAffect: 1,
                    HeldCount: 1,
                    CurrentlyBlockedCount: 1,
                    SkippedCount: 0,
                    NullAnchorCount: 0,
                    RetainedCount: 0
                ),
                new EntityPreviewCount(
                    typeof(AnonymisePreviewRecord),
                    "anon-preview",
                    null,
                    RetentionStrategy.Anonymise,
                    WouldAffect: 0,
                    HeldCount: 0,
                    CurrentlyBlockedCount: 0,
                    SkippedCount: 2,
                    NullAnchorCount: 0,
                    RetainedCount: 3
                ),
            ],
            ["Failure on another entity."],
            []
        );
        combined
            .ErasureBlockReasons.Should()
            .Be(
                ErasureBlockReason.Held
                    | ErasureBlockReason.ForeignKeyBlocked
                    | ErasureBlockReason.LegalMinRetained
                    | ErasureBlockReason.EntityFailure
            );
        combined.WouldCompleteErasure.Should().BeFalse();
    }

    [Fact]
    public void FilterBlockingGraphsForTarget_validates_nulls_and_filters_by_schema_and_table()
    {
        var target = new PhysicalTableTarget(
            "public",
            "orders",
            [new ColumnMetadata("id", typeof(Guid), "uuid", null)],
            AnchorColumn: null,
            TenantColumn: null
        );

        var matching = CreateBlockingGraph("public", "orders");
        var differentSchema = CreateBlockingGraph("archive", "orders");
        var differentTable = CreateBlockingGraph("public", "invoices");
        var differentCase = CreateBlockingGraph("public", "Orders");

        var nullGraphsAct = () =>
            ForeignKeyBlockingSql.FilterBlockingGraphsForTarget(null!, target);
        nullGraphsAct.Should().Throw<ArgumentNullException>().WithParameterName("graphs");

        var nullTargetAct = () =>
            ForeignKeyBlockingSql.FilterBlockingGraphsForTarget([matching], null!);
        nullTargetAct.Should().Throw<ArgumentNullException>().WithParameterName("target");

        var filtered = ForeignKeyBlockingSql.FilterBlockingGraphsForTarget(
            [differentSchema, matching, differentTable, differentCase],
            target
        );

        filtered.Should().ContainSingle().Which.Should().BeSameAs(matching);
    }

    [Fact]
    public async Task PreviewEntityAsync_validates_arguments_unsupported_work_item_and_empty_subject_columns()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var options = CreateOptions(
            tenancyMode: TenancyMode.MultiTenant,
            tenantPropertyName: nameof(PlainParentRecord.TenantId)
        );
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var plainEntity = registry.Entities.Single(e => e.EntityType == typeof(PlainParentRecord));
        var tptEntity = registry.Entities.Single(e => e.EntityType == typeof(TptPreviewBase));
        var store = CreateStore(context);

        var validWorkItem = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(plainEntity, _cutoff, _cutoffDate, [])
        );

        var nullSchemaAct = () => store.PreviewEntityAsync(null!, null, _asOf, validWorkItem);
        await nullSchemaAct.Should().ThrowAsync<ArgumentException>();

        var blankSchemaAct = () => store.PreviewEntityAsync("   ", null, _asOf, validWorkItem);
        await blankSchemaAct.Should().ThrowAsync<ArgumentException>();

        var nullItemAct = () => store.PreviewEntityAsync("public", null, _asOf, null!);
        await nullItemAct.Should().ThrowAsync<ArgumentNullException>();

        var unsupportedAct = () =>
            store.PreviewEntityAsync(
                "public",
                null,
                _asOf,
                new UnsupportedPreviewWorkItem(plainEntity)
            );
        await unsupportedAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*Unsupported retention work item*");

        var emptySingleErasure = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(
                plainEntity,
                _cutoff,
                _cutoffDate,
                [],
                new ErasureFilter([], Guid.NewGuid(), HasLegalMinCutoff: false)
            )
        );
        var emptySingleAct = () =>
            store.PreviewEntityAsync("public", null, _asOf, emptySingleErasure);
        await emptySingleAct
            .Should()
            .ThrowAsync<ArgumentException>()
            .WithMessage("*ErasureFilter.SubjectColumns*");

        var emptyTptErasure = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(
                tptEntity,
                _cutoff,
                _cutoffDate,
                [],
                new ErasureFilter([], Guid.NewGuid(), HasLegalMinCutoff: false)
            )
        );
        var emptyTptAct = () => store.PreviewEntityAsync("public", null, _asOf, emptyTptErasure);
        await emptyTptAct
            .Should()
            .ThrowAsync<ArgumentException>()
            .WithMessage("*ErasureFilter.SubjectColumns*");
    }

    [Fact]
    public async Task Purge_preview_partitions_all_buckets_gives_holds_precedence_over_fk_blocking_and_emits_zero_locks_or_writes()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using (var setupContext = CreateDbContext(db.MigratorConnectionString))
        {
            await EnsureSchemaAsync(setupContext, db.MigratorConnectionString);

            var tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
            var tenantB = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");

            var affect1 = Guid.Parse("00000000-0000-0000-0000-000000000001");
            var affect2 = Guid.Parse("00000000-0000-0000-0000-000000000002");
            var heldAndBlocked = Guid.Parse("00000000-0000-0000-0000-000000000003");
            var heldOnly = Guid.Parse("00000000-0000-0000-0000-000000000004");
            var expiredHoldBlocked = Guid.Parse("00000000-0000-0000-0000-000000000005");
            var blockedOnly = Guid.Parse("00000000-0000-0000-0000-000000000006");
            var nullAnchor = Guid.Parse("00000000-0000-0000-0000-000000000007");
            var retained = Guid.Parse("00000000-0000-0000-0000-000000000008");
            var otherTenantDue = Guid.Parse("00000000-0000-0000-0000-000000000009");

            setupContext.PlainParents.AddRange(
                new PlainParentRecord
                {
                    Id = affect1,
                    TenantId = tenantA,
                    ClosedAt = _cutoff.AddDays(-5),
                },
                new PlainParentRecord
                {
                    Id = affect2,
                    TenantId = tenantA,
                    ClosedAt = _cutoff,
                },
                new PlainParentRecord
                {
                    Id = heldAndBlocked,
                    TenantId = tenantA,
                    ClosedAt = _cutoff.AddDays(-4),
                },
                new PlainParentRecord
                {
                    Id = heldOnly,
                    TenantId = tenantA,
                    ClosedAt = _cutoff.AddDays(-3),
                },
                new PlainParentRecord
                {
                    Id = expiredHoldBlocked,
                    TenantId = tenantA,
                    ClosedAt = _cutoff.AddDays(-2),
                },
                new PlainParentRecord
                {
                    Id = blockedOnly,
                    TenantId = tenantA,
                    ClosedAt = _cutoff.AddDays(-1),
                },
                new PlainParentRecord
                {
                    Id = nullAnchor,
                    TenantId = tenantA,
                    ClosedAt = null,
                },
                new PlainParentRecord
                {
                    Id = retained,
                    TenantId = tenantA,
                    ClosedAt = _cutoff.AddSeconds(1),
                },
                new PlainParentRecord
                {
                    Id = otherTenantDue,
                    TenantId = tenantB,
                    ClosedAt = _cutoff.AddDays(-10),
                }
            );
            setupContext.PlainChildren.AddRange(
                new PlainChildRecord { Id = Guid.NewGuid(), ParentId = heldAndBlocked },
                new PlainChildRecord { Id = Guid.NewGuid(), ParentId = expiredHoldBlocked },
                new PlainChildRecord { Id = Guid.NewGuid(), ParentId = blockedOnly }
            );
            await setupContext.SaveChangesAsync();

            var options = CreateOptions(
                tenancyMode: TenancyMode.MultiTenant,
                tenantPropertyName: nameof(PlainParentRecord.TenantId)
            );
            var registry = EfRetentionRegistry.Build(setupContext.Model, options);
            var entity = registry.Entities.Single(e => e.EntityType == typeof(PlainParentRecord));

            await SeedHoldAsync(
                db.MigratorConnectionString,
                entity.EntityId,
                heldAndBlocked.ToString("D"),
                tenantA,
                expiresAt: null
            );
            await SeedHoldAsync(
                db.MigratorConnectionString,
                entity.EntityId,
                heldOnly.ToString("D"),
                tenantA,
                expiresAt: _asOf.AddDays(1)
            );
            await SeedHoldAsync(
                db.MigratorConnectionString,
                entity.EntityId,
                expiredHoldBlocked.ToString("D"),
                tenantA,
                expiresAt: _asOf.AddMinutes(-1)
            );

            var fkReader = new PostgresForeignKeyGraphReader(
                new FixedDbContextAccessor(setupContext)
            );
            var fkGraph = await fkReader.ReadAsync(registry);
            var blockingGraphs = fkGraph.EntityPlans[entity.EntityId].BlockingGraphs;
            blockingGraphs.Should().NotBeEmpty();

            var capture = new StatementLogCapture(postgres);
            var capturedConnStr = capture.BuildCapturedConnectionString(
                db.MigratorConnectionString
            );
            await using var previewContext = CreateDbContext(capturedConnStr);
            var store = CreateStore(previewContext);

            var count = await store.PreviewEntityAsync(
                registry.CohortSchema,
                tenantA,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(entity, _cutoff, _cutoffDate, blockingGraphs)
                )
            );

            count.EntityType.Should().Be<PlainParentRecord>();
            count.Category.Should().Be("plain-parents");
            count.TenantId.Should().Be(tenantA);
            count.Strategy.Should().Be(RetentionStrategy.Purge);
            count.WouldAffect.Should().Be(2);
            count.HeldCount.Should().Be(2);
            count.CurrentlyBlockedCount.Should().Be(2);
            count.SkippedCount.Should().Be(0);
            count.NullAnchorCount.Should().Be(1);
            count.RetainedCount.Should().Be(1);

            var statements = await capture.ReadStatementsAsync();
            statements.Should().NotBeEmpty();
            AssertReadOnlyStatements(statements);
        }
    }

    [Fact]
    public async Task SoftDelete_and_Anonymise_preview_partition_already_retired_rows_into_SkippedCount_including_converted_bool_marker()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var flagHeld = Guid.Parse("10000000-0000-0000-0000-000000000001");
        context.SoftDeleteRecords.AddRange(
            new SoftDeletePreviewRecord
            {
                Id = Guid.Parse("10000000-0000-0000-0000-000000000002"),
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
            },
            new SoftDeletePreviewRecord
            {
                Id = flagHeld,
                ClosedAt = _cutoff.AddDays(-4),
                IsDeleted = false,
            },
            new SoftDeletePreviewRecord
            {
                Id = Guid.Parse("10000000-0000-0000-0000-000000000003"),
                ClosedAt = _cutoff.AddDays(-10),
                IsDeleted = true,
                DeletedAt = _cutoff.AddDays(-1),
            },
            new SoftDeletePreviewRecord
            {
                Id = Guid.Parse("10000000-0000-0000-0000-000000000004"),
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = true,
                DeletedAt = _cutoff.AddDays(-1),
            },
            new SoftDeletePreviewRecord
            {
                Id = Guid.Parse("10000000-0000-0000-0000-000000000005"),
                ClosedAt = null,
                IsDeleted = true,
                DeletedAt = _cutoff.AddDays(-1),
            },
            new SoftDeletePreviewRecord
            {
                Id = Guid.Parse("10000000-0000-0000-0000-000000000006"),
                ClosedAt = null,
                IsDeleted = false,
            },
            new SoftDeletePreviewRecord
            {
                Id = Guid.Parse("10000000-0000-0000-0000-000000000007"),
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = false,
            }
        );

        context.ConvertedBoolRecords.AddRange(
            new ConvertedBoolPreviewRecord
            {
                Id = Guid.Parse("20000000-0000-0000-0000-000000000001"),
                ClosedAt = _cutoff.AddDays(-3),
                IsDeleted = false,
            },
            new ConvertedBoolPreviewRecord
            {
                Id = Guid.Parse("20000000-0000-0000-0000-000000000002"),
                ClosedAt = _cutoff.AddDays(-3),
                IsDeleted = true,
            },
            new ConvertedBoolPreviewRecord
            {
                Id = Guid.Parse("20000000-0000-0000-0000-000000000003"),
                ClosedAt = _cutoff.AddDays(3),
                IsDeleted = false,
            }
        );

        var anonHeld = Guid.Parse("30000000-0000-0000-0000-000000000001");
        context.AnonymiseRecords.AddRange(
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("30000000-0000-0000-0000-000000000002"),
                ClosedAt = _cutoff.AddDays(-5),
                Email = "a@example.com",
                AnonymisedAt = null,
            },
            new AnonymisePreviewRecord
            {
                Id = anonHeld,
                ClosedAt = _cutoff.AddDays(-4),
                Email = "b@example.com",
                AnonymisedAt = null,
            },
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("30000000-0000-0000-0000-000000000003"),
                ClosedAt = _cutoff.AddDays(-10),
                Email = "redacted",
                AnonymisedAt = _asOf.AddDays(-2),
            },
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("30000000-0000-0000-0000-000000000004"),
                ClosedAt = _cutoff.AddDays(10),
                Email = "redacted",
                AnonymisedAt = _asOf.AddDays(-2),
            },
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("30000000-0000-0000-0000-000000000005"),
                ClosedAt = null,
                Email = "c@example.com",
                AnonymisedAt = null,
            },
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("30000000-0000-0000-0000-000000000006"),
                ClosedAt = _cutoff.AddDays(10),
                Email = "d@example.com",
                AnonymisedAt = null,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var sdEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(SoftDeletePreviewRecord)
        );
        var vcEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(ConvertedBoolPreviewRecord)
        );
        var anonEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(AnonymisePreviewRecord)
        );

        await SeedHoldAsync(
            db.MigratorConnectionString,
            sdEntity.EntityId,
            flagHeld.ToString("D"),
            tenantId: null
        );
        await SeedHoldAsync(
            db.MigratorConnectionString,
            anonEntity.EntityId,
            anonHeld.ToString("D"),
            tenantId: null
        );

        var store = CreateStore(context);

        var sdFlagCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new SoftDeleteRetentionWorkItem(
                new SoftDeleteEntityWorkItem(
                    sdEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(SoftDeletePreviewRecord.IsDeleted),
                    [],
                    TimeZoneInfo.Utc
                )
            )
        );
        sdFlagCount.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        sdFlagCount.WouldAffect.Should().Be(1);
        sdFlagCount.HeldCount.Should().Be(1);
        sdFlagCount.CurrentlyBlockedCount.Should().Be(0);
        sdFlagCount.SkippedCount.Should().Be(3);
        sdFlagCount.NullAnchorCount.Should().Be(1);
        sdFlagCount.RetainedCount.Should().Be(1);

        var sdTimestampCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new SoftDeleteRetentionWorkItem(
                new SoftDeleteEntityWorkItem(
                    sdEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(SoftDeletePreviewRecord.DeletedAt),
                    [],
                    TimeZoneInfo.Utc
                )
            )
        );
        sdTimestampCount.WouldAffect.Should().Be(1);
        sdTimestampCount.HeldCount.Should().Be(1);
        sdTimestampCount.SkippedCount.Should().Be(3);
        sdTimestampCount.NullAnchorCount.Should().Be(1);
        sdTimestampCount.RetainedCount.Should().Be(1);

        var vcCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new SoftDeleteRetentionWorkItem(
                new SoftDeleteEntityWorkItem(
                    vcEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(ConvertedBoolPreviewRecord.IsDeleted),
                    [],
                    TimeZoneInfo.Utc
                )
            )
        );
        vcCount.WouldAffect.Should().Be(1);
        vcCount.SkippedCount.Should().Be(1);
        vcCount.RetainedCount.Should().Be(1);
        vcCount.HeldCount.Should().Be(0);
        vcCount.NullAnchorCount.Should().Be(0);

        var anonCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new AnonymiseRetentionWorkItem(
                new AnonymiseEntityWorkItem(
                    anonEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(AnonymisePreviewRecord.AnonymisedAt),
                    [],
                    TimeZoneInfo.Utc,
                    new Dictionary<Type, IAnonymiseValueFactory>()
                )
            )
        );
        anonCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        anonCount.WouldAffect.Should().Be(1);
        anonCount.HeldCount.Should().Be(1);
        anonCount.CurrentlyBlockedCount.Should().Be(0);
        anonCount.SkippedCount.Should().Be(2);
        anonCount.NullAnchorCount.Should().Be(1);
        anonCount.RetainedCount.Should().Be(1);
    }

    [Fact]
    public async Task Erasure_preview_handles_with_and_without_LegalMin_holds_and_fk_blocking()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var subjectA = Guid.Parse("aaaaaaaa-0000-0000-0000-000000000001");
        var subjectB = Guid.Parse("bbbbbbbb-0000-0000-0000-000000000002");

        var pastDue = Guid.Parse("40000000-0000-0000-0000-000000000001");
        var nullAnchor = Guid.Parse("40000000-0000-0000-0000-000000000002");
        var futureAnchor = Guid.Parse("40000000-0000-0000-0000-000000000003");
        var heldAndBlocked = Guid.Parse("40000000-0000-0000-0000-000000000004");
        var blocked = Guid.Parse("40000000-0000-0000-0000-000000000005");
        var otherSubject = Guid.Parse("40000000-0000-0000-0000-000000000006");

        context.PlainParents.AddRange(
            new PlainParentRecord
            {
                Id = pastDue,
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(-5),
            },
            new PlainParentRecord
            {
                Id = nullAnchor,
                UserId = subjectA,
                ClosedAt = null,
            },
            new PlainParentRecord
            {
                Id = futureAnchor,
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(5),
            },
            new PlainParentRecord
            {
                Id = heldAndBlocked,
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(-2),
            },
            new PlainParentRecord
            {
                Id = blocked,
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(-1),
            },
            new PlainParentRecord
            {
                Id = otherSubject,
                UserId = subjectB,
                ClosedAt = _cutoff.AddDays(-10),
            }
        );
        context.PlainChildren.AddRange(
            new PlainChildRecord { Id = Guid.NewGuid(), ParentId = heldAndBlocked },
            new PlainChildRecord { Id = Guid.NewGuid(), ParentId = blocked }
        );

        context.AnonymiseRecords.AddRange(
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("50000000-0000-0000-0000-000000000001"),
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(-5),
                Email = "past@example.com",
                AnonymisedAt = null,
            },
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("50000000-0000-0000-0000-000000000002"),
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(5),
                Email = "within-legalmin@example.com",
                AnonymisedAt = null,
            },
            new AnonymisePreviewRecord
            {
                Id = Guid.Parse("50000000-0000-0000-0000-000000000003"),
                UserId = subjectA,
                ClosedAt = _cutoff.AddDays(-5),
                Email = "already",
                AnonymisedAt = _asOf.AddDays(-1),
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var parentEntity = registry.Entities.Single(e => e.EntityType == typeof(PlainParentRecord));
        var anonEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(AnonymisePreviewRecord)
        );

        await SeedHoldAsync(
            db.MigratorConnectionString,
            parentEntity.EntityId,
            heldAndBlocked.ToString("D"),
            tenantId: null
        );

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var blockingGraphs = fkGraph.EntityPlans[parentEntity.EntityId].BlockingGraphs;

        var store = CreateStore(context);

        var noLegalMin = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(
                    parentEntity,
                    _cutoff,
                    _cutoffDate,
                    blockingGraphs,
                    new ErasureFilter(
                        parentEntity.ErasureSubjectColumns,
                        subjectA,
                        HasLegalMinCutoff: false
                    ),
                    TimeZone: TimeZoneInfo.Utc
                )
            )
        );
        noLegalMin.WouldAffect.Should().Be(3);
        noLegalMin.HeldCount.Should().Be(1);
        noLegalMin.CurrentlyBlockedCount.Should().Be(1);
        noLegalMin.SkippedCount.Should().Be(0);
        noLegalMin.NullAnchorCount.Should().Be(0);
        noLegalMin.RetainedCount.Should().Be(0);

        var withLegalMin = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(
                    parentEntity,
                    _cutoff,
                    _cutoffDate,
                    blockingGraphs,
                    new ErasureFilter(
                        parentEntity.ErasureSubjectColumns,
                        subjectA,
                        HasLegalMinCutoff: true
                    ),
                    TimeZone: TimeZoneInfo.Utc
                )
            )
        );
        withLegalMin.WouldAffect.Should().Be(1);
        withLegalMin.HeldCount.Should().Be(1);
        withLegalMin.CurrentlyBlockedCount.Should().Be(1);
        withLegalMin.SkippedCount.Should().Be(0);
        withLegalMin.NullAnchorCount.Should().Be(0);
        withLegalMin.RetainedCount.Should().Be(2);

        var anonLegalMin = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new AnonymiseRetentionWorkItem(
                new AnonymiseEntityWorkItem(
                    anonEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(AnonymisePreviewRecord.AnonymisedAt),
                    [],
                    TimeZoneInfo.Utc,
                    new Dictionary<Type, IAnonymiseValueFactory>(),
                    new ErasureFilter(
                        anonEntity.ErasureSubjectColumns,
                        subjectA,
                        HasLegalMinCutoff: true
                    )
                )
            )
        );
        anonLegalMin.WouldAffect.Should().Be(1);
        anonLegalMin.SkippedCount.Should().Be(1);
        anonLegalMin.RetainedCount.Should().Be(1);
        anonLegalMin.NullAnchorCount.Should().Be(0);
    }

    [Fact]
    public async Task Tph_preview_filters_discriminators_and_returns_zero_for_empty_tph_filter()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        context.TphRecords.AddRange(
            new TphPreviewBase { Id = 1, ClosedAt = _cutoff.AddDays(-5) },
            new TphPreviewBase { Id = 2, ClosedAt = _cutoff.AddDays(5) },
            new TphPreviewSpecial { Id = 3, ClosedAt = _cutoff.AddDays(-5) },
            new TphPreviewSpecial { Id = 4, ClosedAt = _cutoff.AddDays(-2) }
        );
        context.TphAllMarkedChildren.Add(
            new TphAllMarkedChild { Id = 10, ClosedAt = _cutoff.AddDays(-5) }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var baseEntity = registry.Entities.Single(e => e.EntityType == typeof(TphPreviewBase));
        var specialEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TphPreviewSpecial)
        );
        var emptyBaseEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TphAllMarkedAbstractBase)
        );
        emptyBaseEntity.TphFilter!.IncludedDiscriminatorValues.Should().BeEmpty();

        var store = CreateStore(context);

        var baseCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(baseEntity, _cutoff, _cutoffDate, [])
            )
        );
        baseCount.WouldAffect.Should().Be(1);
        baseCount.RetainedCount.Should().Be(1);

        var specialCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(specialEntity, _cutoff, _cutoffDate, [])
            )
        );
        specialCount.WouldAffect.Should().Be(2);
        specialCount.RetainedCount.Should().Be(0);

        var emptyBaseCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(emptyBaseEntity, _cutoff, _cutoffDate, [])
            )
        );
        emptyBaseCount.WouldAffect.Should().Be(0);
        emptyBaseCount.RetainedCount.Should().Be(0);
        emptyBaseCount.HeldCount.Should().Be(0);
        emptyBaseCount.CurrentlyBlockedCount.Should().Be(0);
        emptyBaseCount.SkippedCount.Should().Be(0);
        emptyBaseCount.NullAnchorCount.Should().Be(0);
    }

    [Fact]
    public async Task Tpt_preview_handles_ancestor_and_descendant_columns_holds_fk_blocking_and_deduplicates_descendant_aliases()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var subjectA = Guid.Parse("77777777-0000-0000-0000-000000000001");
        var subjectB = Guid.Parse("88888888-0000-0000-0000-000000000002");

        // Owned-descendant rows belonging to TptPreviewBase:
        // Id=1: subjectA, due, unheld, unblocked -> WouldAffect
        // Id=2: subjectA, due, held AND blocked on owned-descendant FK -> HeldCount (hold wins)
        // Id=3: subjectA, due, unheld, blocked on owned-descendant FK -> CurrentlyBlockedCount
        // Id=4: subjectA, due, unheld, blocked on base FK -> CurrentlyBlockedCount
        // Id=5: subjectB, due -> excluded by subject filter
        context.TptOwnedLeaves.AddRange(
            new TptOwnedLeaf
            {
                Id = 1,
                ClosedAt = _cutoff.AddDays(-5),
                LeafSubjectId = subjectA,
            },
            new TptOwnedLeaf
            {
                Id = 2,
                ClosedAt = _cutoff.AddDays(-4),
                LeafSubjectId = subjectA,
            },
            new TptOwnedLeaf
            {
                Id = 3,
                ClosedAt = _cutoff.AddDays(-3),
                LeafSubjectId = subjectA,
            },
            new TptOwnedLeaf
            {
                Id = 4,
                ClosedAt = _cutoff.AddDays(-2),
                LeafSubjectId = subjectA,
            },
            new TptOwnedLeaf
            {
                Id = 5,
                ClosedAt = _cutoff.AddDays(-2),
                LeafSubjectId = subjectB,
            }
        );

        // Separately-marked TPT derived rows (excluded from TptPreviewBase; own ancestor a0):
        // Id=10: due, unblocked -> WouldAffect
        // Id=11: due, blocked by FK on ancestor table tpt_preview_base (a0) -> Blocked
        // Id=12: due, already soft-deleted and already anonymised -> SkippedCount
        context.TptMarkedDeriveds.AddRange(
            new TptMarkedDerived
            {
                Id = 10,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                AnonymisedAt = null,
            },
            new TptMarkedDerived
            {
                Id = 11,
                ClosedAt = _cutoff.AddDays(-4),
                IsDeleted = false,
                AnonymisedAt = null,
            },
            new TptMarkedDerived
            {
                Id = 12,
                ClosedAt = _cutoff.AddDays(-3),
                IsDeleted = true,
                AnonymisedAt = _asOf.AddDays(-1),
            }
        );

        context.TptLeafChildren.AddRange(
            new TptLeafChild { Id = 100, LeafId = 2 },
            new TptLeafChild { Id = 101, LeafId = 3 }
        );
        context.TptBaseChildren.AddRange(
            new TptBaseChild { Id = 200, BaseId = 4 },
            new TptBaseChild { Id = 201, BaseId = 11 }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var baseEntity = registry.Entities.Single(e => e.EntityType == typeof(TptPreviewBase));
        var derivedEntity = registry.Entities.Single(e => e.EntityType == typeof(TptMarkedDerived));

        await SeedHoldAsync(db.MigratorConnectionString, baseEntity.EntityId, "2", tenantId: null);

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var baseBlocking = fkGraph.EntityPlans[baseEntity.EntityId].BlockingGraphs;
        var derivedBlocking = fkGraph.EntityPlans[derivedEntity.EntityId].BlockingGraphs;

        var store = CreateStore(context);

        // Combined owned-descendant erasure subject (d0) + owned-descendant FK blocking (d0)
        // must deduplicate the d0 LEFT JOIN alias.
        var baseErasureCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(
                    baseEntity,
                    _cutoff,
                    _cutoffDate,
                    baseBlocking,
                    new ErasureFilter(
                        baseEntity.ErasureSubjectColumns,
                        subjectA,
                        HasLegalMinCutoff: false
                    ),
                    TimeZone: TimeZoneInfo.Utc
                )
            )
        );
        baseErasureCount.WouldAffect.Should().Be(1);
        baseErasureCount.HeldCount.Should().Be(1);
        baseErasureCount.CurrentlyBlockedCount.Should().Be(2);
        baseErasureCount.SkippedCount.Should().Be(0);
        baseErasureCount.NullAnchorCount.Should().Be(0);
        baseErasureCount.RetainedCount.Should().Be(0);

        // Derived TPT Purge preview with FK targeting ancestor table a0 (already joined).
        var derivedPurgeCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(derivedEntity, _cutoff, _cutoffDate, derivedBlocking)
            )
        );
        derivedPurgeCount.WouldAffect.Should().Be(2);
        derivedPurgeCount.CurrentlyBlockedCount.Should().Be(1);
        derivedPurgeCount.HeldCount.Should().Be(0);

        // Derived TPT SoftDelete preview reading ancestor marker column a0.is_deleted.
        var derivedSoftDeleteCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new SoftDeleteRetentionWorkItem(
                new SoftDeleteEntityWorkItem(
                    derivedEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(TptPreviewBase.IsDeleted),
                    [],
                    TimeZoneInfo.Utc
                )
            )
        );
        derivedSoftDeleteCount.WouldAffect.Should().Be(2);
        derivedSoftDeleteCount.SkippedCount.Should().Be(1);
        derivedSoftDeleteCount.HeldCount.Should().Be(0);

        // Derived TPT Anonymise preview reading ancestor marker column a0.anonymised_at.
        var derivedAnonymiseCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new AnonymiseRetentionWorkItem(
                new AnonymiseEntityWorkItem(
                    derivedEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(TptPreviewBase.AnonymisedAt),
                    [],
                    TimeZoneInfo.Utc,
                    new Dictionary<Type, IAnonymiseValueFactory>()
                )
            )
        );
        derivedAnonymiseCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        derivedAnonymiseCount.WouldAffect.Should().Be(2);
        derivedAnonymiseCount.SkippedCount.Should().Be(1);
        derivedAnonymiseCount.HeldCount.Should().Be(0);
        derivedAnonymiseCount.CurrentlyBlockedCount.Should().Be(0);
        derivedAnonymiseCount.NullAnchorCount.Should().Be(0);
        derivedAnonymiseCount.RetainedCount.Should().Be(0);
    }

    [Fact]
    public async Task Purge_preview_binds_blocking_clause_parameters_for_tph_filtered_cascade_children()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var unblockedParentId = Guid.Parse("70000000-0000-0000-0000-000000000001");
        var blockedParentId = Guid.Parse("70000000-0000-0000-0000-000000000002");

        context.CascadeParents.AddRange(
            new CascadeParentRecord { Id = unblockedParentId, ClosedAt = _cutoff.AddDays(-5) },
            new CascadeParentRecord { Id = blockedParentId, ClosedAt = _cutoff.AddDays(-4) }
        );
        context.TphCascadeChildren.AddRange(
            new TphCascadeChildBase { Id = 1, ParentId = unblockedParentId },
            new TphCascadeRetainedChild
            {
                Id = 2,
                ParentId = blockedParentId,
                ClosedAt = _cutoff.AddDays(10),
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var parentEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(CascadeParentRecord)
        );

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var blockingGraphs = fkGraph.EntityPlans[parentEntity.EntityId].BlockingGraphs;
        var builtClause = ForeignKeyBlockingSql.BuildPredicate(blockingGraphs, (_, _) => "t");
        builtClause.Parameters.Should().NotBeEmpty();

        var store = CreateStore(context);
        var count = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(parentEntity, _cutoff, _cutoffDate, blockingGraphs)
            )
        );

        count.Strategy.Should().Be(RetentionStrategy.Purge);
        count.WouldAffect.Should().Be(1);
        count.CurrentlyBlockedCount.Should().Be(1);
        count.HeldCount.Should().Be(0);
        count.SkippedCount.Should().Be(0);
        count.NullAnchorCount.Should().Be(0);
        count.RetainedCount.Should().Be(0);
    }

    [Fact]
    public async Task Tpc_preview_sums_concrete_tables_filters_erasure_subjects_per_table_and_handles_empty_physical_tables()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var subjectA = Guid.Parse("99999999-0000-0000-0000-000000000001");

        context.TpcAlphas.AddRange(
            new TpcPreviewAlpha
            {
                Id = 1,
                ClosedAt = _cutoff.AddDays(-5),
                AlphaSubjectId = subjectA,
            },
            new TpcPreviewAlpha
            {
                Id = 2,
                ClosedAt = _cutoff.AddDays(-4),
                AlphaSubjectId = subjectA,
            },
            new TpcPreviewAlpha
            {
                Id = 3,
                ClosedAt = _cutoff.AddDays(5),
                AlphaSubjectId = subjectA,
            }
        );
        context.TpcBetas.AddRange(
            new TpcPreviewBeta { Id = 10, ClosedAt = _cutoff.AddDays(-5) },
            new TpcPreviewBeta { Id = 11, ClosedAt = null }
        );
        context.TpcAlphaChildren.Add(new TpcAlphaChild { Id = 100, AlphaId = 2 });
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var tpcEntity = registry.Entities.Single(e => e.EntityType == typeof(TpcPreviewBase));
        var emptyTpcEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TpcEmptyAbstractBase)
        );
        emptyTpcEntity.PhysicalTables.Should().BeEmpty();

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var tpcBlocking = fkGraph.EntityPlans[tpcEntity.EntityId].BlockingGraphs;

        var store = CreateStore(context);

        var sweepCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(tpcEntity, _cutoff, _cutoffDate, tpcBlocking)
            )
        );
        sweepCount.WouldAffect.Should().Be(2);
        sweepCount.CurrentlyBlockedCount.Should().Be(1);
        sweepCount.RetainedCount.Should().Be(1);
        sweepCount.NullAnchorCount.Should().Be(1);

        // Erasure subject column exists only on TpcPreviewAlpha; TpcPreviewBeta must yield 0
        // without error.
        var erasureCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(
                    tpcEntity,
                    _cutoff,
                    _cutoffDate,
                    tpcBlocking,
                    new ErasureFilter(
                        tpcEntity.ErasureSubjectColumns,
                        subjectA,
                        HasLegalMinCutoff: true
                    ),
                    TimeZone: TimeZoneInfo.Utc
                )
            )
        );
        erasureCount.WouldAffect.Should().Be(1);
        erasureCount.CurrentlyBlockedCount.Should().Be(1);
        erasureCount.RetainedCount.Should().Be(1);
        erasureCount.NullAnchorCount.Should().Be(0);

        var emptyCount = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(emptyTpcEntity, _cutoff, _cutoffDate, [])
            )
        );
        emptyCount.WouldAffect.Should().Be(0);
        emptyCount.HeldCount.Should().Be(0);
        emptyCount.CurrentlyBlockedCount.Should().Be(0);
        emptyCount.SkippedCount.Should().Be(0);
        emptyCount.NullAnchorCount.Should().Be(0);
        emptyCount.RetainedCount.Should().Be(0);
    }

    [Fact]
    public async Task Partitioned_table_preview_counts_across_partitions_with_holds_and_fk_blocking()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        // Replace EF's plain table with a PostgreSQL declarative range-partitioned table,
        // two child partitions, and a referencing child table.
        await ExecuteSqlAsync(
            db.MigratorConnectionString,
            """
            DROP TABLE public.partitioned_events;
            CREATE TABLE public.partitioned_events (
                id integer NOT NULL,
                closed_at timestamptz NOT NULL,
                PRIMARY KEY (id, closed_at)
            ) PARTITION BY RANGE (closed_at);

            CREATE TABLE public.partitioned_events_2025
                PARTITION OF public.partitioned_events
                FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');

            CREATE TABLE public.partitioned_events_2026
                PARTITION OF public.partitioned_events
                FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

            CREATE TABLE public.partitioned_event_children (
                id integer PRIMARY KEY,
                event_id integer NOT NULL,
                event_closed_at timestamptz NOT NULL,
                FOREIGN KEY (event_id, event_closed_at)
                    REFERENCES public.partitioned_events (id, closed_at)
                    ON DELETE RESTRICT
            );

            INSERT INTO public.partitioned_events (id, closed_at) VALUES
                (1, '2025-06-01 00:00:00+00'),
                (2, '2025-07-01 00:00:00+00'),
                (3, '2026-02-01 00:00:00+00'),
                (4, '2026-04-01 00:00:00+00');

            INSERT INTO public.partitioned_event_children (id, event_id, event_closed_at) VALUES
                (10, 3, '2026-02-01 00:00:00+00');
            """
        );

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(PartitionedEventRecord));

        // Hold row (2, 2025-07-01 00:00:00+00) using Cohort's composite-key encoding expression.
        var keyExpr = CohortHoldGuardSql.BuildKeyTextExpression(
            registry.CohortSchema,
            ["id", "closed_at"]
        );
        var heldKey = await ReadEncodedKeyAsync(
            db.MigratorConnectionString,
            $"SELECT {keyExpr} FROM public.partitioned_events WHERE id = 2;"
        );
        await SeedHoldAsync(db.MigratorConnectionString, entity.EntityId, heldKey, tenantId: null);

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var blockingGraphs = fkGraph.EntityPlans[entity.EntityId].BlockingGraphs;

        var store = CreateStore(context);
        var count = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(entity, _cutoff, _cutoffDate, blockingGraphs)
            )
        );

        count.WouldAffect.Should().Be(1);
        count.HeldCount.Should().Be(1);
        count.CurrentlyBlockedCount.Should().Be(1);
        count.RetainedCount.Should().Be(1);
        count.SkippedCount.Should().Be(0);
        count.NullAnchorCount.Should().Be(0);
    }

    [Fact]
    public async Task PreviewEntityAsync_enlists_in_active_EF_transaction_sees_uncommitted_rows_and_leaves_transaction_active()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(PlainParentRecord));
        var store = CreateStore(context);

        await using (var tx = await context.Database.BeginTransactionAsync())
        {
            context.PlainParents.Add(
                new PlainParentRecord
                {
                    Id = Guid.Parse("60000000-0000-0000-0000-000000000001"),
                    ClosedAt = _cutoff.AddDays(-5),
                }
            );
            await context.SaveChangesAsync();

            var count = await store.PreviewEntityAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(entity, _cutoff, _cutoffDate, [])
                )
            );

            count.WouldAffect.Should().Be(1);
            context.Database.CurrentTransaction.Should().BeSameAs(tx);

            await tx.RollbackAsync();
        }

        // After rollback, preview sees 0 rows.
        var afterRollback = await store.PreviewEntityAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(new PurgeEntityWorkItem(entity, _cutoff, _cutoffDate, []))
        );
        afterRollback.WouldAffect.Should().Be(0);
    }

    [Fact]
    public async Task FindFirstBlockerAsync_validates_arguments_unsupported_work_item_and_empty_subject_columns()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var options = CreateOptions(
            tenancyMode: TenancyMode.MultiTenant,
            tenantPropertyName: nameof(PlainParentRecord.TenantId)
        );
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var plainEntity = registry.Entities.Single(e => e.EntityType == typeof(PlainParentRecord));
        var tptEntity = registry.Entities.Single(e => e.EntityType == typeof(TptPreviewBase));
        var store = CreateStore(context);

        var validWorkItem = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(plainEntity, _cutoff, _cutoffDate, [])
        );

        var nullSchemaAct = () => store.FindFirstBlockerAsync(null!, null, _asOf, validWorkItem);
        await nullSchemaAct.Should().ThrowAsync<ArgumentException>();

        var blankSchemaAct = () => store.FindFirstBlockerAsync("   ", null, _asOf, validWorkItem);
        await blankSchemaAct.Should().ThrowAsync<ArgumentException>();

        var nullItemAct = () => store.FindFirstBlockerAsync("public", null, _asOf, null!);
        await nullItemAct.Should().ThrowAsync<ArgumentNullException>();

        var unsupportedAct = () =>
            store.FindFirstBlockerAsync(
                "public",
                null,
                _asOf,
                new UnsupportedPreviewWorkItem(plainEntity)
            );
        await unsupportedAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*Unsupported retention work item*");

        var emptySingleErasure = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(
                plainEntity,
                _cutoff,
                _cutoffDate,
                [],
                new ErasureFilter([], Guid.NewGuid(), HasLegalMinCutoff: false)
            )
        );
        var emptySingleAct = () =>
            store.FindFirstBlockerAsync("public", null, _asOf, emptySingleErasure);
        await emptySingleAct
            .Should()
            .ThrowAsync<ArgumentException>()
            .WithMessage("*ErasureFilter.SubjectColumns*");

        var emptyTptErasure = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(
                tptEntity,
                _cutoff,
                _cutoffDate,
                [],
                new ErasureFilter([], Guid.NewGuid(), HasLegalMinCutoff: false)
            )
        );
        var emptyTptAct = () => store.FindFirstBlockerAsync("public", null, _asOf, emptyTptErasure);
        await emptyTptAct
            .Should()
            .ThrowAsync<ArgumentException>()
            .WithMessage("*ErasureFilter.SubjectColumns*");
    }

    [Fact]
    public async Task FindFirstBlockerAsync_detects_None_Held_ForeignKeyBlocked_LegalMinRetained_and_already_anonymised_with_LIMIT_1()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var subjectClean = Guid.Parse("aa000000-0000-0000-0000-000000000001");
        var subjectEmpty = Guid.Parse("aa000000-0000-0000-0000-000000000002");
        var subjectHeldAndBlocked = Guid.Parse("aa000000-0000-0000-0000-000000000003");
        var subjectFkBlocked = Guid.Parse("aa000000-0000-0000-0000-000000000004");
        var subjectFutureLegalMin = Guid.Parse("aa000000-0000-0000-0000-000000000005");
        var subjectNullAnchorLegalMin = Guid.Parse("aa000000-0000-0000-0000-000000000006");
        var subjectExpiredHoldClean = Guid.Parse("aa000000-0000-0000-0000-000000000007");
        var subjectAlreadyAnonymised = Guid.Parse("aa000000-0000-0000-0000-000000000008");

        var heldAndBlockedId = Guid.Parse("bb000000-0000-0000-0000-000000000001");
        var fkBlockedId = Guid.Parse("bb000000-0000-0000-0000-000000000002");
        var expiredHoldId = Guid.Parse("bb000000-0000-0000-0000-000000000003");

        context.PlainParents.AddRange(
            new PlainParentRecord
            {
                Id = Guid.Parse("bb000000-0000-0000-0000-000000000010"),
                UserId = subjectClean,
                ClosedAt = _cutoff.AddDays(-5),
            },
            new PlainParentRecord
            {
                Id = heldAndBlockedId,
                UserId = subjectHeldAndBlocked,
                ClosedAt = _cutoff.AddDays(-5),
            },
            new PlainParentRecord
            {
                Id = fkBlockedId,
                UserId = subjectFkBlocked,
                ClosedAt = _cutoff.AddDays(-5),
            },
            new PlainParentRecord
            {
                Id = Guid.Parse("bb000000-0000-0000-0000-000000000011"),
                UserId = subjectFutureLegalMin,
                ClosedAt = _cutoff.AddDays(5),
            },
            new PlainParentRecord
            {
                Id = Guid.Parse("bb000000-0000-0000-0000-000000000012"),
                UserId = subjectNullAnchorLegalMin,
                ClosedAt = null,
            },
            new PlainParentRecord
            {
                Id = expiredHoldId,
                UserId = subjectExpiredHoldClean,
                ClosedAt = _cutoff.AddDays(-5),
            }
        );
        context.PlainChildren.AddRange(
            new PlainChildRecord { Id = Guid.NewGuid(), ParentId = heldAndBlockedId },
            new PlainChildRecord { Id = Guid.NewGuid(), ParentId = fkBlockedId }
        );

        var alreadyAnonId = Guid.Parse("bb000000-0000-0000-0000-000000000020");
        context.AnonymiseRecords.Add(
            new AnonymisePreviewRecord
            {
                Id = alreadyAnonId,
                UserId = subjectAlreadyAnonymised,
                ClosedAt = _cutoff.AddDays(10),
                Email = "redacted",
                AnonymisedAt = _asOf.AddDays(-1),
            }
        );

        var unblockedCascadeParentId = Guid.Parse("bb000000-0000-0000-0000-000000000030");
        var blockedCascadeParentId = Guid.Parse("bb000000-0000-0000-0000-000000000031");
        context.CascadeParents.AddRange(
            new CascadeParentRecord
            {
                Id = unblockedCascadeParentId,
                ClosedAt = _cutoff.AddDays(-5),
            },
            new CascadeParentRecord { Id = blockedCascadeParentId, ClosedAt = _cutoff.AddDays(-5) }
        );
        context.TphCascadeChildren.AddRange(
            new TphCascadeChildBase { Id = 1, ParentId = unblockedCascadeParentId },
            new TphCascadeRetainedChild
            {
                Id = 2,
                ParentId = blockedCascadeParentId,
                ClosedAt = _cutoff.AddDays(10),
            }
        );

        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var parentEntity = registry.Entities.Single(e => e.EntityType == typeof(PlainParentRecord));
        var anonEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(AnonymisePreviewRecord)
        );
        var cascadeEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(CascadeParentRecord)
        );

        await SeedHoldAsync(
            db.MigratorConnectionString,
            parentEntity.EntityId,
            heldAndBlockedId.ToString("D"),
            tenantId: null
        );
        await SeedHoldAsync(
            db.MigratorConnectionString,
            parentEntity.EntityId,
            expiredHoldId.ToString("D"),
            tenantId: null,
            expiresAt: _asOf.AddMinutes(-1)
        );
        await SeedHoldAsync(
            db.MigratorConnectionString,
            anonEntity.EntityId,
            alreadyAnonId.ToString("D"),
            tenantId: null
        );

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var parentBlocking = fkGraph.EntityPlans[parentEntity.EntityId].BlockingGraphs;
        var cascadeBlocking = fkGraph.EntityPlans[cascadeEntity.EntityId].BlockingGraphs;

        var capture = new StatementLogCapture(postgres);
        var capturedConnStr = capture.BuildCapturedConnectionString(db.MigratorConnectionString);
        await using var queryContext = CreateDbContext(capturedConnStr);
        var store = CreateStore(queryContext);

        PurgeRetentionWorkItem ParentWorkItem(Guid subject, bool hasLegalMin) =>
            new(
                new PurgeEntityWorkItem(
                    parentEntity,
                    _cutoff,
                    _cutoffDate,
                    parentBlocking,
                    new ErasureFilter(parentEntity.ErasureSubjectColumns, subject, hasLegalMin),
                    TimeZone: TimeZoneInfo.Utc
                )
            );

        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectClean, hasLegalMin: true)
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);

        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectEmpty, hasLegalMin: true)
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);

        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectExpiredHoldClean, hasLegalMin: false)
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);

        // Hold takes precedence over FK block on the same row.
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectHeldAndBlocked, hasLegalMin: false)
            )
        )
            .Should()
            .Be(ErasureBlockReason.Held);

        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectFkBlocked, hasLegalMin: false)
            )
        )
            .Should()
            .Be(ErasureBlockReason.ForeignKeyBlocked);

        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectFutureLegalMin, hasLegalMin: true)
            )
        )
            .Should()
            .Be(ErasureBlockReason.LegalMinRetained);

        // NULL anchor under positive LegalMin blocks as LegalMinRetained; without LegalMin it is
        // None.
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectNullAnchorLegalMin, hasLegalMin: true)
            )
        )
            .Should()
            .Be(ErasureBlockReason.LegalMinRetained);
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                ParentWorkItem(subjectNullAnchorLegalMin, hasLegalMin: false)
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);

        // Already-anonymised row is skipped even when within LegalMin and held.
        var alreadyAnonReason = await store.FindFirstBlockerAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new AnonymiseRetentionWorkItem(
                new AnonymiseEntityWorkItem(
                    anonEntity,
                    _cutoff,
                    _cutoffDate,
                    nameof(AnonymisePreviewRecord.AnonymisedAt),
                    [],
                    TimeZoneInfo.Utc,
                    new Dictionary<Type, IAnonymiseValueFactory>(),
                    new ErasureFilter(
                        anonEntity.ErasureSubjectColumns,
                        subjectAlreadyAnonymised,
                        HasLegalMinCutoff: true
                    )
                )
            )
        );
        alreadyAnonReason.Should().Be(ErasureBlockReason.None);

        // Protected cascade-reachable child blocks parent as ForeignKeyBlocked.
        var cascadeBlockedReason = await store.FindFirstBlockerAsync(
            registry.CohortSchema,
            null,
            _asOf,
            new PurgeRetentionWorkItem(
                new PurgeEntityWorkItem(cascadeEntity, _cutoff, _cutoffDate, cascadeBlocking)
            )
        );
        cascadeBlockedReason.Should().Be(ErasureBlockReason.ForeignKeyBlocked);

        var statements = await capture.ReadStatementsAsync();
        statements.Should().NotBeEmpty();
        AssertReadOnlyStatements(statements);

        var blockerStatements = statements
            .Where(sql => sql.Contains("CROSS JOIN LATERAL", StringComparison.Ordinal))
            .ToList();
        blockerStatements.Should().HaveCount(10);
        blockerStatements
            .Should()
            .OnlyContain(sql => sql.Contains("LIMIT 1", StringComparison.Ordinal));
    }

    [Fact]
    public async Task FindFirstBlockerAsync_handles_TPH_TPT_and_TPC_short_circuiting()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        // TPH: base row is due & unblocked, special row is retained -> base returns None, special
        // returns LegalMinRetained.
        context.TphRecords.AddRange(
            new TphPreviewBase { Id = 1, ClosedAt = _cutoff.AddDays(-5) },
            new TphPreviewSpecial { Id = 2, ClosedAt = _cutoff.AddDays(5) }
        );
        context.TphAllMarkedChildren.Add(
            new TphAllMarkedChild { Id = 10, ClosedAt = _cutoff.AddDays(5) }
        );

        // TPT: owned-descendant subjects (clean, held, fk-blocked on owned leaf, fk-blocked on
        // base).
        var tptCleanSubject = Guid.Parse("cc000000-0000-0000-0000-000000000001");
        var tptHeldSubject = Guid.Parse("cc000000-0000-0000-0000-000000000002");
        var tptLeafFkSubject = Guid.Parse("cc000000-0000-0000-0000-000000000003");
        var tptBaseFkSubject = Guid.Parse("cc000000-0000-0000-0000-000000000004");

        context.TptOwnedLeaves.AddRange(
            new TptOwnedLeaf
            {
                Id = 1,
                ClosedAt = _cutoff.AddDays(-5),
                LeafSubjectId = tptCleanSubject,
            },
            new TptOwnedLeaf
            {
                Id = 2,
                ClosedAt = _cutoff.AddDays(-5),
                LeafSubjectId = tptHeldSubject,
            },
            new TptOwnedLeaf
            {
                Id = 3,
                ClosedAt = _cutoff.AddDays(-5),
                LeafSubjectId = tptLeafFkSubject,
            },
            new TptOwnedLeaf
            {
                Id = 4,
                ClosedAt = _cutoff.AddDays(-5),
                LeafSubjectId = tptBaseFkSubject,
            }
        );
        context.TptLeafChildren.Add(new TptLeafChild { Id = 100, LeafId = 3 });
        context.TptBaseChildren.Add(new TptBaseChild { Id = 200, BaseId = 4 });

        // TPC: two concrete tables (tpc_preview_alpha and tpc_preview_beta).
        context.TpcAlphas.Add(new TpcPreviewAlpha { Id = 1, ClosedAt = _cutoff.AddDays(-5) });
        context.TpcBetas.Add(new TpcPreviewBeta { Id = 10, ClosedAt = _cutoff.AddDays(5) });
        await context.SaveChangesAsync();

        var options = CreateOptions(tenancyMode: TenancyMode.SingleTenant);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var tphBase = registry.Entities.Single(e => e.EntityType == typeof(TphPreviewBase));
        var tphSpecial = registry.Entities.Single(e => e.EntityType == typeof(TphPreviewSpecial));
        var tphEmptyBase = registry.Entities.Single(e =>
            e.EntityType == typeof(TphAllMarkedAbstractBase)
        );
        var tptBase = registry.Entities.Single(e => e.EntityType == typeof(TptPreviewBase));
        var tpcBase = registry.Entities.Single(e => e.EntityType == typeof(TpcPreviewBase));
        var tpcEmpty = registry.Entities.Single(e => e.EntityType == typeof(TpcEmptyAbstractBase));

        await SeedHoldAsync(db.MigratorConnectionString, tptBase.EntityId, "2", tenantId: null);

        var fkGraph = await new PostgresForeignKeyGraphReader(
            new FixedDbContextAccessor(context)
        ).ReadAsync(registry);
        var tptBlocking = fkGraph.EntityPlans[tptBase.EntityId].BlockingGraphs;
        var tpcBlocking = fkGraph.EntityPlans[tpcBase.EntityId].BlockingGraphs;

        var store = CreateStore(context);

        // TPH assertions
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(tphBase, _cutoff, _cutoffDate, [])
                )
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(tphSpecial, _cutoff, _cutoffDate, [])
                )
            )
        )
            .Should()
            .Be(ErasureBlockReason.LegalMinRetained);
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(tphEmptyBase, _cutoff, _cutoffDate, [])
                )
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);

        // TPT assertions
        PurgeRetentionWorkItem TptWorkItem(Guid subject) =>
            new(
                new PurgeEntityWorkItem(
                    tptBase,
                    _cutoff,
                    _cutoffDate,
                    tptBlocking,
                    new ErasureFilter(
                        tptBase.ErasureSubjectColumns,
                        subject,
                        HasLegalMinCutoff: false
                    ),
                    TimeZone: TimeZoneInfo.Utc
                )
            );

        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                TptWorkItem(tptCleanSubject)
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                TptWorkItem(tptHeldSubject)
            )
        )
            .Should()
            .Be(ErasureBlockReason.Held);
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                TptWorkItem(tptLeafFkSubject)
            )
        )
            .Should()
            .Be(ErasureBlockReason.ForeignKeyBlocked);
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                TptWorkItem(tptBaseFkSubject)
            )
        )
            .Should()
            .Be(ErasureBlockReason.ForeignKeyBlocked);

        // TPC empty physical tables returns None.
        (
            await store.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(tpcEmpty, _cutoff, _cutoffDate, [])
                )
            )
        )
            .Should()
            .Be(ErasureBlockReason.None);

        // TPC advance: first table (tpc_preview_alpha) is clean, second table (tpc_preview_beta)
        // blocks.
        tpcBase.PhysicalTables.Should().HaveCount(2);
        var firstTableName = tpcBase.PhysicalTables[0].TableName;
        var secondTableName = tpcBase.PhysicalTables[1].TableName;

        // Ensure first table is clean and second table has a retained row.
        await ExecuteSqlAsync(
            db.MigratorConnectionString,
            $"""
            UPDATE public.{firstTableName} SET closed_at = '2026-03-01 00:00:00+00';
            UPDATE public.{secondTableName} SET closed_at = '2026-04-10 00:00:00+00';
            """
        );

        var advanceCapture = new StatementLogCapture(postgres);
        await using (
            var advanceContext = CreateDbContext(
                advanceCapture.BuildCapturedConnectionString(db.MigratorConnectionString)
            )
        )
        {
            var advanceStore = CreateStore(advanceContext);
            var advanceReason = await advanceStore.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(tpcBase, _cutoff, _cutoffDate, tpcBlocking)
                )
            );
            advanceReason.Should().Be(ErasureBlockReason.LegalMinRetained);
        }

        var advanceStatements = await advanceCapture.ReadStatementsAsync();
        advanceStatements
            .Should()
            .Contain(sql => sql.Contains(firstTableName, StringComparison.Ordinal));
        advanceStatements
            .Should()
            .Contain(sql => sql.Contains(secondTableName, StringComparison.Ordinal));

        // TPC short-circuit: first table blocks -> second table must NOT be queried.
        await ExecuteSqlAsync(
            db.MigratorConnectionString,
            $"UPDATE public.{firstTableName} SET closed_at = '2026-04-10 00:00:00+00';"
        );

        var shortCircuitCapture = new StatementLogCapture(postgres);
        await using (
            var shortCircuitContext = CreateDbContext(
                shortCircuitCapture.BuildCapturedConnectionString(db.MigratorConnectionString)
            )
        )
        {
            var shortCircuitStore = CreateStore(shortCircuitContext);
            var shortCircuitReason = await shortCircuitStore.FindFirstBlockerAsync(
                registry.CohortSchema,
                null,
                _asOf,
                new PurgeRetentionWorkItem(
                    new PurgeEntityWorkItem(tpcBase, _cutoff, _cutoffDate, tpcBlocking)
                )
            );
            shortCircuitReason.Should().Be(ErasureBlockReason.LegalMinRetained);
        }

        var shortCircuitStatements = await shortCircuitCapture.ReadStatementsAsync();
        shortCircuitStatements
            .Should()
            .ContainSingle(sql => sql.Contains(firstTableName, StringComparison.Ordinal));
        shortCircuitStatements
            .Should()
            .NotContain(sql => sql.Contains(secondTableName, StringComparison.Ordinal));
    }

    private static void AssertReadOnlyStatements(IReadOnlyList<string> statements)
    {
        foreach (var sql in statements)
        {
            sql.Should().NotContainEquivalentOf("FOR UPDATE");
            sql.Should().NotContainEquivalentOf("SAVEPOINT");
            sql.Should().NotContainEquivalentOf("DELETE ");
            sql.Should().NotContainEquivalentOf("UPDATE ");
            sql.Should().NotContainEquivalentOf("INSERT ");
        }
    }

    private static BlockingForeignKeyGraph CreateBlockingGraph(string schema, string table) =>
        new(
            TargetSchema: schema,
            TargetTable: table,
            Nodes: [(schema, table)],
            TargetNodeId: 0,
            CascadeEdges: [],
            RetainedTerminals: [],
            RestrictTerminals: []
        );

    private static PostgresRetentionPreviewStore CreateStore(PreviewStoreTestDbContext context) =>
        new(new FixedDbContextAccessor(context), new HoldSqlContract());

    private static CohortOptions CreateOptions(
        TenancyMode tenancyMode,
        string? tenantPropertyName = null
    )
    {
        var builder = new CohortOptionsBuilder();
        if (tenancyMode == TenancyMode.MultiTenant)
        {
            builder.MultiTenant(tenantPropertyName!);
        }
        else
        {
            builder.SingleTenant();
        }

        return builder.Build();
    }

    private static PreviewStoreTestDbContext CreateDbContext(string connectionString)
    {
        var options = new DbContextOptionsBuilder<PreviewStoreTestDbContext>()
            .UseNpgsql(connectionString)
            .Options;
        return new PreviewStoreTestDbContext(options);
    }

    private static async Task EnsureSchemaAsync(
        PreviewStoreTestDbContext context,
        string connectionString
    )
    {
        await context.Database.EnsureCreatedAsync();
        await ExecuteSqlAsync(
            connectionString,
            CohortHoldGuardSql.BuildCreateHoldGuardFunctionsSql()
        );
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<string> ReadEncodedKeyAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        var result = await cmd.ExecuteScalarAsync();
        return Convert.ToString(result, CultureInfo.InvariantCulture)!;
    }

    private static async Task SeedHoldAsync(
        string connectionString,
        Guid entityId,
        string recordKey,
        Guid? tenantId,
        DateTimeOffset? expiresAt = null
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO public.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at)
            VALUES (@holdId, @entityId, @recordKey, @tenantId, 'legal hold', @createdAt, @expiresAt);
            """,
            conn
        );
        cmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
        cmd.Parameters.AddWithValue("entityId", entityId);
        cmd.Parameters.AddWithValue("recordKey", recordKey);
        cmd.Parameters.AddWithValue("tenantId", (object?)tenantId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("createdAt", _asOf.AddDays(-1));
        cmd.Parameters.AddWithValue("expiresAt", (object?)expiresAt ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed record UnsupportedPreviewWorkItem(RetainedEntityMetadata Entity)
        : RetentionWorkItem(Entity);

    private sealed class FixedDbContextAccessor(DbContext dbContext) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => dbContext;

        public IDbContextOptions? GetDbContextOptions() => null;
    }

    [Retain("plain-parents", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222201")]
    private sealed class PlainParentRecord
    {
        public Guid Id { get; set; }

        public Guid? TenantId { get; set; }

        [ErasureSubject("user")]
        public Guid? UserId { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }
    }

    private sealed class PlainChildRecord
    {
        public Guid Id { get; set; }

        public Guid ParentId { get; set; }
    }

    [Retain("soft-delete-preview", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222202")]
    [RetentionTenantless]
    private sealed class SoftDeletePreviewRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [Retain("vc-bool-preview", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222203")]
    [RetentionTenantless]
    private sealed class ConvertedBoolPreviewRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }
    }

    [Retain("anon-preview", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222204")]
    [RetentionTenantless]
    private sealed class AnonymisePreviewRecord
    {
        public Guid Id { get; set; }

        [ErasureSubject("user")]
        public Guid? UserId { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("tph-preview-base", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222205")]
    [RetentionTenantless]
    private class TphPreviewBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }
    }

    [Retain("tph-preview-special", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222206")]
    [RetentionTenantless]
    private sealed class TphPreviewSpecial : TphPreviewBase;

    [Retain("tph-empty-base", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222207")]
    [RetentionTenantless]
    private abstract class TphAllMarkedAbstractBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }
    }

    [Retain("tph-empty-child", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222208")]
    [RetentionTenantless]
    private sealed class TphAllMarkedChild : TphAllMarkedAbstractBase;

    [Retain("tpt-preview-base", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222209")]
    [RetentionTenantless]
    private class TptPreviewBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class TptOwnedLeaf : TptPreviewBase
    {
        [ErasureSubject("user")]
        public Guid? LeafSubjectId { get; set; }
    }

    [Retain("tpt-marked-derived", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222210")]
    [RetentionTenantless]
    private sealed class TptMarkedDerived : TptPreviewBase
    {
        public string? Tag { get; set; }
    }

    private sealed class TptLeafChild
    {
        public int Id { get; set; }

        public int LeafId { get; set; }
    }

    private sealed class TptBaseChild
    {
        public int Id { get; set; }

        public int BaseId { get; set; }
    }

    [Retain("tpc-preview", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222211")]
    [RetentionTenantless]
    private abstract class TpcPreviewBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }
    }

    private sealed class TpcPreviewAlpha : TpcPreviewBase
    {
        [ErasureSubject("user")]
        public Guid? AlphaSubjectId { get; set; }
    }

    private sealed class TpcPreviewBeta : TpcPreviewBase;

    private sealed class TpcAlphaChild
    {
        public int Id { get; set; }

        public int AlphaId { get; set; }
    }

    [Retain("tpc-empty-abstract", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222212")]
    [RetentionTenantless]
    private abstract class TpcEmptyAbstractBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }
    }

    [Retain("tpc-empty-child", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222214")]
    [RetentionTenantless]
    private sealed class TpcEmptyMarkedChild : TpcEmptyAbstractBase;

    [Retain("partitioned-events", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222213")]
    [RetentionTenantless]
    private sealed class PartitionedEventRecord
    {
        public int Id { get; set; }

        public DateTimeOffset ClosedAt { get; set; }
    }

    [Retain("cascade-parents", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222215")]
    [RetentionTenantless]
    private sealed class CascadeParentRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }
    }

    private class TphCascadeChildBase
    {
        public int Id { get; set; }

        public Guid ParentId { get; set; }
    }

    [Retain("tph-cascade-retained-child", nameof(ClosedAt))]
    [RetentionEntityId("22222222-2222-2222-2222-222222222216")]
    [RetentionTenantless]
    private sealed class TphCascadeRetainedChild : TphCascadeChildBase
    {
        public DateTimeOffset? ClosedAt { get; set; }
    }

    private sealed class PreviewStoreTestDbContext(
        DbContextOptions<PreviewStoreTestDbContext> options
    ) : DbContext(options)
    {
        public DbSet<PlainParentRecord> PlainParents => Set<PlainParentRecord>();

        public DbSet<PlainChildRecord> PlainChildren => Set<PlainChildRecord>();

        public DbSet<SoftDeletePreviewRecord> SoftDeleteRecords => Set<SoftDeletePreviewRecord>();

        public DbSet<ConvertedBoolPreviewRecord> ConvertedBoolRecords =>
            Set<ConvertedBoolPreviewRecord>();

        public DbSet<AnonymisePreviewRecord> AnonymiseRecords => Set<AnonymisePreviewRecord>();

        public DbSet<TphPreviewBase> TphRecords => Set<TphPreviewBase>();

        public DbSet<TphAllMarkedChild> TphAllMarkedChildren => Set<TphAllMarkedChild>();

        public DbSet<TptPreviewBase> TptBases => Set<TptPreviewBase>();

        public DbSet<TptOwnedLeaf> TptOwnedLeaves => Set<TptOwnedLeaf>();

        public DbSet<TptMarkedDerived> TptMarkedDeriveds => Set<TptMarkedDerived>();

        public DbSet<TptLeafChild> TptLeafChildren => Set<TptLeafChild>();

        public DbSet<TptBaseChild> TptBaseChildren => Set<TptBaseChild>();

        public DbSet<TpcPreviewAlpha> TpcAlphas => Set<TpcPreviewAlpha>();

        public DbSet<TpcPreviewBeta> TpcBetas => Set<TpcPreviewBeta>();

        public DbSet<TpcAlphaChild> TpcAlphaChildren => Set<TpcAlphaChild>();

        public DbSet<PartitionedEventRecord> PartitionedEvents => Set<PartitionedEventRecord>();

        public DbSet<CascadeParentRecord> CascadeParents => Set<CascadeParentRecord>();

        public DbSet<TphCascadeChildBase> TphCascadeChildren => Set<TphCascadeChildBase>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();

            modelBuilder.Entity<PlainParentRecord>(e =>
            {
                e.ToTable("plain_parents");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.TenantId).HasColumnName("tenant_id");
                e.Property(x => x.UserId).HasColumnName("user_id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
            });

            modelBuilder.Entity<PlainChildRecord>(e =>
            {
                e.ToTable("plain_children");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ParentId).HasColumnName("parent_id");
                e.HasOne<PlainParentRecord>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });

            modelBuilder.Entity<SoftDeletePreviewRecord>(e =>
            {
                e.ToTable("soft_delete_preview");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted).HasColumnName("is_deleted");
                e.Property(x => x.DeletedAt).HasColumnName("deleted_at");
            });

            modelBuilder.Entity<ConvertedBoolPreviewRecord>(e =>
            {
                e.ToTable("vc_bool_preview");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted)
                    .HasColumnName("is_deleted_yn")
                    .HasConversion(v => v ? "Y" : "N", s => s == "Y");
            });

            modelBuilder.Entity<AnonymisePreviewRecord>(e =>
            {
                e.ToTable("anon_preview");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.UserId).HasColumnName("user_id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.Email).HasColumnName("email");
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
            });

            modelBuilder.Entity<TphPreviewBase>(e =>
            {
                e.ToTable("tph_preview");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TphPreviewSpecial>();

            modelBuilder.Entity<TphAllMarkedAbstractBase>(e =>
            {
                e.ToTable("tph_all_marked_preview");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TphAllMarkedChild>();

            modelBuilder.Entity<TptPreviewBase>(e =>
            {
                e.ToTable("tpt_preview_base");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted).HasColumnName("is_deleted");
                e.Property(x => x.AnonymisedAt).HasColumnName("anonymised_at");
            });
            modelBuilder.Entity<TptOwnedLeaf>(e =>
            {
                e.ToTable("tpt_owned_leaf");
                e.Property(x => x.LeafSubjectId).HasColumnName("leaf_subject_id");
            });
            modelBuilder.Entity<TptMarkedDerived>(e =>
            {
                e.ToTable("tpt_marked_derived");
                e.Property(x => x.Tag).HasColumnName("tag");
            });
            modelBuilder.Entity<TptLeafChild>(e =>
            {
                e.ToTable("tpt_leaf_children");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.LeafId).HasColumnName("leaf_id");
                e.HasOne<TptOwnedLeaf>()
                    .WithMany()
                    .HasForeignKey(x => x.LeafId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
            modelBuilder.Entity<TptBaseChild>(e =>
            {
                e.ToTable("tpt_base_children");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.BaseId).HasColumnName("base_id");
                e.HasOne<TptPreviewBase>()
                    .WithMany()
                    .HasForeignKey(x => x.BaseId)
                    .OnDelete(DeleteBehavior.Restrict);
            });

            modelBuilder.Entity<TpcPreviewBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
            });
            modelBuilder.Entity<TpcPreviewAlpha>(e =>
            {
                e.ToTable("tpc_preview_alpha");
                e.Property(x => x.AlphaSubjectId).HasColumnName("alpha_subject_id");
            });
            modelBuilder.Entity<TpcPreviewBeta>(e => e.ToTable("tpc_preview_beta"));
            modelBuilder.Entity<TpcAlphaChild>(e =>
            {
                e.ToTable("tpc_alpha_children");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.AlphaId).HasColumnName("alpha_id");
                e.HasOne<TpcPreviewAlpha>()
                    .WithMany()
                    .HasForeignKey(x => x.AlphaId)
                    .OnDelete(DeleteBehavior.Restrict);
            });

            modelBuilder.Entity<TpcEmptyAbstractBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TpcEmptyMarkedChild>(e => e.ToTable("tpc_empty_marked_child"));

            modelBuilder.Entity<PartitionedEventRecord>(e =>
            {
                e.ToTable("partitioned_events");
                e.HasKey(x => new { x.Id, x.ClosedAt });
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
            });

            modelBuilder.Entity<CascadeParentRecord>(e =>
            {
                e.ToTable("cascade_parents");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
            });

            modelBuilder.Entity<TphCascadeChildBase>(e =>
            {
                e.ToTable("tph_cascade_children");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
                e.Property(x => x.ParentId).HasColumnName("parent_id");
                e.HasOne<CascadeParentRecord>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<TphCascadeRetainedChild>(e =>
                e.Property(x => x.ClosedAt).HasColumnName("closed_at")
            );
        }
    }
}
