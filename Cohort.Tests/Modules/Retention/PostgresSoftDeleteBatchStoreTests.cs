using System.Data;
using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Holds.Infrastructure;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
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
public sealed class PostgresSoftDeleteBatchStoreTests(PostgresContainerFixture postgres)
{
    private static readonly DateTimeOffset _asOf = new(2026, 4, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _cutoff = _asOf.AddDays(-30);
    private static readonly DateOnly _cutoffDate = DateOnly.FromDateTime(_cutoff.UtcDateTime);

    [Fact]
    public async Task FlagAndTimestamp_WithIncrement_SkipsAlreadySoftDeleted_HonoursHolds_LogsRunRows_AndPaginates()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var tenantA = Guid.NewGuid();
        var tenantB = Guid.NewGuid();
        var priorDeletedAt = new DateTimeOffset(2025, 12, 1, 8, 0, 0, TimeSpan.Zero);

        var due1 = Guid.Parse("00000000-0000-0000-0000-000000000001");
        var due2 = Guid.Parse("00000000-0000-0000-0000-000000000002");
        var due3 = Guid.Parse("00000000-0000-0000-0000-000000000003");
        var heldId = Guid.Parse("00000000-0000-0000-0000-000000000004");
        var alreadyDeletedDue = Guid.Parse("00000000-0000-0000-0000-000000000005");
        var alreadyDeletedRetained = Guid.Parse("00000000-0000-0000-0000-000000000006");
        var retainedActive = Guid.Parse("00000000-0000-0000-0000-000000000007");
        var nullAnchorActive = Guid.Parse("00000000-0000-0000-0000-000000000008");
        var otherTenantDue = Guid.Parse("00000000-0000-0000-0000-000000000009");

        context.FlagRecords.AddRange(
            new FlagSoftDeleteRecord
            {
                Id = due1,
                TenantId = tenantA,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            },
            new FlagSoftDeleteRecord
            {
                Id = due2,
                TenantId = tenantA,
                ClosedAt = _cutoff.AddDays(-4),
                IsDeleted = false,
                Version = 10,
            },
            new FlagSoftDeleteRecord
            {
                Id = due3,
                TenantId = tenantA,
                ClosedAt = _cutoff,
                IsDeleted = false,
                Version = 20,
            },
            new FlagSoftDeleteRecord
            {
                Id = heldId,
                TenantId = tenantA,
                ClosedAt = _cutoff.AddDays(-3),
                IsDeleted = false,
                Version = 3,
            },
            new FlagSoftDeleteRecord
            {
                Id = alreadyDeletedDue,
                TenantId = tenantA,
                ClosedAt = _cutoff.AddDays(-10),
                IsDeleted = true,
                DeletedAt = priorDeletedAt,
                Version = 7,
            },
            new FlagSoftDeleteRecord
            {
                Id = alreadyDeletedRetained,
                TenantId = tenantA,
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = true,
                DeletedAt = priorDeletedAt,
                Version = 8,
            },
            new FlagSoftDeleteRecord
            {
                Id = retainedActive,
                TenantId = tenantA,
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = false,
                Version = 1,
            },
            new FlagSoftDeleteRecord
            {
                Id = nullAnchorActive,
                TenantId = tenantA,
                ClosedAt = null,
                IsDeleted = false,
                Version = 1,
            },
            new FlagSoftDeleteRecord
            {
                Id = otherTenantDue,
                TenantId = tenantB,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(
            batchSize: 2,
            tenancyMode: TenancyMode.MultiTenant,
            tenantPropertyName: nameof(FlagSoftDeleteRecord.TenantId)
        );
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(FlagSoftDeleteRecord));

        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        await SeedActiveHoldAsync(
            db.MigratorConnectionString,
            entity.EntityId,
            heldId.ToString("D"),
            tenantA
        );

        var writer = SoftDeleteWriters.FlagAndTimestamp(
            nameof(FlagSoftDeleteRecord.IsDeleted),
            nameof(FlagSoftDeleteRecord.DeletedAt),
            _ => [new ColumnAssignment.Increment(nameof(FlagSoftDeleteRecord.Version), 2)]
        );
        var assignments = writer.GetAssignments(
            new ColumnAssignmentContext(entity.EntityType, entity.Category, tenantA, _asOf)
        );
        var store = CreateStore(context, options);

        var count = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            tenantA,
            _asOf,
            CreateWorkItem(entity, writer.MarkerPropertyName, assignments)
        );

        count.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        count.TenantId.Should().Be(tenantA);
        count.Affected.Should().Be(3);
        count.HeldCount.Should().Be(1);
        count.BlockedCount.Should().Be(0);
        count.SkippedCount.Should().Be(0);
        count.NullAnchorCount.Should().Be(1);
        count.RetainedCount.Should().Be(1);
        count.DeferredCount.Should().Be(0);

        context.ChangeTracker.Clear();
        var rows = await context.FlagRecords.AsNoTracking().ToDictionaryAsync(r => r.Id);

        rows[due1].IsDeleted.Should().BeTrue();
        rows[due1].DeletedAt.Should().Be(_asOf);
        rows[due1].Version.Should().Be(3);

        rows[due2].IsDeleted.Should().BeTrue();
        rows[due2].DeletedAt.Should().Be(_asOf);
        rows[due2].Version.Should().Be(12);

        rows[due3].IsDeleted.Should().BeTrue();
        rows[due3].DeletedAt.Should().Be(_asOf);
        rows[due3].Version.Should().Be(22);

        // Held row must remain completely untouched.
        rows[heldId].IsDeleted.Should().BeFalse();
        rows[heldId].DeletedAt.Should().BeNull();
        rows[heldId].Version.Should().Be(3);

        // Already-soft-deleted rows must not be re-stamped or incremented.
        rows[alreadyDeletedDue].DeletedAt.Should().Be(priorDeletedAt);
        rows[alreadyDeletedDue].Version.Should().Be(7);

        // Other tenant row must remain untouched.
        rows[otherTenantDue].IsDeleted.Should().BeFalse();
        rows[otherTenantDue].Version.Should().Be(1);

        var loggedKeys = await ReadRunRowKeysAsync(
            db.MigratorConnectionString,
            runId,
            entity.EntityId
        );
        loggedKeys
            .Should()
            .BeEquivalentTo([due1.ToString("D"), due2.ToString("D"), due3.ToString("D")]);
    }

    [Fact]
    public async Task TimestampOnly_AndBoolWithValueConverterMarker_SoftDeleteOnlyNonDeletedDueRows()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var priorDeletedAt = new DateTimeOffset(2025, 11, 1, 0, 0, 0, TimeSpan.Zero);
        var tsDue = Guid.NewGuid();
        var tsAlready = Guid.NewGuid();
        var tsRetained = Guid.NewGuid();

        context.TimestampOnlyRecords.AddRange(
            new TimestampOnlyRecord
            {
                Id = tsDue,
                ClosedAt = _cutoff.AddDays(-1),
                DeletedAt = null,
            },
            new TimestampOnlyRecord
            {
                Id = tsAlready,
                ClosedAt = _cutoff.AddDays(-5),
                DeletedAt = priorDeletedAt,
            },
            new TimestampOnlyRecord
            {
                Id = tsRetained,
                ClosedAt = _cutoff.AddDays(5),
                DeletedAt = null,
            }
        );

        var vcDue = Guid.NewGuid();
        var vcAlready = Guid.NewGuid();
        var vcRetained = Guid.NewGuid();

        context.ConvertedBoolRecords.AddRange(
            new ConvertedBoolRecord
            {
                Id = vcDue,
                ClosedAt = _cutoff.AddDays(-2),
                IsDeleted = false,
            },
            new ConvertedBoolRecord
            {
                Id = vcAlready,
                ClosedAt = _cutoff.AddDays(-10),
                IsDeleted = true,
                DeletedAt = priorDeletedAt,
            },
            new ConvertedBoolRecord
            {
                Id = vcRetained,
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = false,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var tsEntity = registry.Entities.Single(e => e.EntityType == typeof(TimestampOnlyRecord));
        var vcEntity = registry.Entities.Single(e => e.EntityType == typeof(ConvertedBoolRecord));

        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        // TimestampOnly writer
        var tsWriter = SoftDeleteWriters.TimestampOnly(nameof(TimestampOnlyRecord.DeletedAt));
        var tsAssignments = tsWriter.GetAssignments(
            new ColumnAssignmentContext(tsEntity.EntityType, tsEntity.Category, null, _asOf)
        );
        var tsCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(tsEntity, tsWriter.MarkerPropertyName, tsAssignments)
        );

        tsCount.Affected.Should().Be(1);
        tsCount.RetainedCount.Should().Be(1);

        // Bool-with-ValueConverter ("Y"/"N") marker
        var vcWriter = SoftDeleteWriters.FlagAndTimestamp(
            nameof(ConvertedBoolRecord.IsDeleted),
            nameof(ConvertedBoolRecord.DeletedAt)
        );
        var vcAssignments = vcWriter.GetAssignments(
            new ColumnAssignmentContext(vcEntity.EntityType, vcEntity.Category, null, _asOf)
        );
        var vcCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(vcEntity, vcWriter.MarkerPropertyName, vcAssignments)
        );

        vcCount.Affected.Should().Be(1);
        vcCount.RetainedCount.Should().Be(1);

        context.ChangeTracker.Clear();
        (await context.TimestampOnlyRecords.FindAsync(tsDue))!.DeletedAt.Should().Be(_asOf);
        (await context.TimestampOnlyRecords.FindAsync(tsAlready))!
            .DeletedAt.Should()
            .Be(priorDeletedAt);

        var loadedVcDue = await context.ConvertedBoolRecords.FindAsync(vcDue);
        loadedVcDue!.IsDeleted.Should().BeTrue();
        loadedVcDue.DeletedAt.Should().Be(_asOf);

        var loadedVcAlready = await context.ConvertedBoolRecords.FindAsync(vcAlready);
        loadedVcAlready!.IsDeleted.Should().BeTrue();
        loadedVcAlready.DeletedAt.Should().Be(priorDeletedAt);
    }

    [Fact]
    public async Task TptAndTpc_AndTph_SoftDeleteCorrectTablesAndRespectExcludedSubtypes()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        // TPT: Derived inherits anchor and IsDeleted from base, and has its own DeletedAt column
        // on the child table. Excluded subtype has its own [Retain] so base sweep skips it.
        var tptBaseDue = new TptBaseRecord
        {
            Id = 1,
            ClosedAt = _cutoff.AddDays(-5),
            IsDeleted = false,
            BaseNote = "base-due",
        };
        var tptBaseAlready = new TptBaseRecord
        {
            Id = 2,
            ClosedAt = _cutoff.AddDays(-5),
            IsDeleted = true,
            BaseNote = "base-already",
        };
        var tptDerivedDue = new TptDerivedRecord
        {
            Id = 3,
            ClosedAt = _cutoff.AddDays(-5),
            IsDeleted = false,
            BaseNote = "derived-due",
            DerivedDeletedAt = null,
        };
        var tptDerivedRetained = new TptDerivedRecord
        {
            Id = 4,
            ClosedAt = _cutoff.AddDays(5),
            IsDeleted = false,
            BaseNote = "derived-retained",
            DerivedDeletedAt = null,
        };
        context.TptBaseRecords.AddRange(tptBaseDue, tptBaseAlready);
        context.TptDerivedRecords.AddRange(tptDerivedDue, tptDerivedRetained);

        // TPC: two concrete tables owned by abstract retained base.
        context.TpcAlphas.AddRange(
            new TpcSoftAlpha
            {
                Id = 10,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
            },
            new TpcSoftAlpha
            {
                Id = 11,
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = false,
            }
        );
        context.TpcBetas.AddRange(
            new TpcSoftBeta
            {
                Id = 20,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
            },
            new TpcSoftBeta
            {
                Id = 21,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = true,
            }
        );

        // TPH: derived subtype has its own [Retain], so base only soft-deletes base rows.
        context.TphBaseRecords.AddRange(
            new TphBaseRecord
            {
                Id = 100,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
            },
            new TphSpecialRecord
            {
                Id = 101,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
            }
        );

        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        // 1. TPT Derived: updates IsDeleted on ancestor table AND DerivedDeletedAt on owning table.
        var tptDerivedEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TptDerivedRecord)
        );
        var tptDerivedCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(
                tptDerivedEntity,
                nameof(TptDerivedRecord.IsDeleted),
                [
                    new ColumnAssignment.Set(nameof(TptDerivedRecord.IsDeleted), true),
                    new ColumnAssignment.Set(nameof(TptDerivedRecord.DerivedDeletedAt), _asOf),
                ]
            )
        );
        tptDerivedCount.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        tptDerivedCount.Affected.Should().Be(1);
        tptDerivedCount.RetainedCount.Should().Be(1);

        // 2. TPT Base: excludes TptDerivedRecord rows (separately retained).
        var tptBaseEntity = registry.Entities.Single(e => e.EntityType == typeof(TptBaseRecord));
        var tptBaseCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(
                tptBaseEntity,
                nameof(TptBaseRecord.IsDeleted),
                [new ColumnAssignment.Set(nameof(TptBaseRecord.IsDeleted), true)]
            )
        );
        tptBaseCount.Affected.Should().Be(1);
        tptBaseCount.RetainedCount.Should().Be(0);

        // 3. TPC Base: aggregates both concrete tables into one EntitySweepCount.
        var tpcEntity = registry.Entities.Single(e => e.EntityType == typeof(TpcSoftBase));
        var tpcCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(
                tpcEntity,
                nameof(TpcSoftBase.IsDeleted),
                [
                    new ColumnAssignment.Set(nameof(TpcSoftBase.IsDeleted), true),
                    new ColumnAssignment.Set(nameof(TpcSoftBase.DeletedAt), _asOf),
                ]
            )
        );
        tpcCount.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        tpcCount.Affected.Should().Be(2);
        tpcCount.RetainedCount.Should().Be(1);

        // 4. TPH Base: only soft-deletes TphBaseRecord, leaving TphSpecialRecord untouched.
        var tphBaseEntity = registry.Entities.Single(e => e.EntityType == typeof(TphBaseRecord));
        var tphCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(
                tphBaseEntity,
                nameof(TphBaseRecord.IsDeleted),
                [new ColumnAssignment.Set(nameof(TphBaseRecord.IsDeleted), true)]
            )
        );
        tphCount.Affected.Should().Be(1);

        context.ChangeTracker.Clear();
        var loadedDerived = await context.TptDerivedRecords.FindAsync(3);
        loadedDerived!.IsDeleted.Should().BeTrue();
        loadedDerived.DerivedDeletedAt.Should().Be(_asOf);
        (await context.TptDerivedRecords.FindAsync(4))!.IsDeleted.Should().BeFalse();
        (await context.TptBaseRecords.FindAsync(1))!.IsDeleted.Should().BeTrue();

        (await context.TpcAlphas.FindAsync(10))!.IsDeleted.Should().BeTrue();
        (await context.TpcAlphas.FindAsync(10))!.DeletedAt.Should().Be(_asOf);
        (await context.TpcAlphas.FindAsync(11))!.IsDeleted.Should().BeFalse();
        (await context.TpcBetas.FindAsync(20))!.IsDeleted.Should().BeTrue();
        (await context.TpcBetas.FindAsync(20))!.DeletedAt.Should().Be(_asOf);

        (await context.TphBaseRecords.FindAsync(100))!.IsDeleted.Should().BeTrue();
        (await context.TphBaseRecords.FindAsync(101))!.IsDeleted.Should().BeFalse();
    }

    [Fact]
    public async Task InTransactionSteps_SeeUpdatedState_CommitAtomically_AndRollBackOnFailure()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var dueId = Guid.NewGuid();
        context.FlagRecords.Add(
            new FlagSoftDeleteRecord
            {
                Id = dueId,
                TenantId = null,
                ClosedAt = _cutoff.AddDays(-2),
                IsDeleted = false,
                Version = 1,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(FlagSoftDeleteRecord));
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);

        var writer = SoftDeleteWriters.FlagAndTimestamp(
            nameof(FlagSoftDeleteRecord.IsDeleted),
            nameof(FlagSoftDeleteRecord.DeletedAt)
        );
        var assignments = writer.GetAssignments(
            new ColumnAssignmentContext(entity.EntityType, entity.Category, null, _asOf)
        );

        // First run: step 1 writes to outbox, step 2 throws -> everything must roll back.
        var observedEntityDeleted = new List<bool>();
        var observedDbDeleted = new List<bool>();
        var failingExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<FlagSoftDeleteRecord, OutboxFlagStep>(
                new OutboxFlagStep(context, "step-1", observedEntityDeleted, observedDbDeleted)
            ),
            new TypedRetentionStepExecutor<FlagSoftDeleteRecord, ThrowingFlagStep>(
                new ThrowingFlagStep()
            ),
        ]);
        var failingStore = CreateStore(context, options, failingExecutor);

        var failAct = async () =>
            await failingStore.ExecuteEntityAsync(
                registry.CohortSchema,
                runId,
                null,
                _asOf,
                CreateWorkItem(entity, writer.MarkerPropertyName, assignments)
            );
        await failAct.Should().ThrowAsync<InvalidOperationException>().WithMessage("boom");

        observedEntityDeleted.Should().Equal(false);
        observedDbDeleted.Should().Equal(true);
        context.ChangeTracker.Clear();
        (await context.FlagRecords.FindAsync(dueId))!.IsDeleted.Should().BeFalse();
        (await context.Outbox.CountAsync()).Should().Be(0);
        (await ReadRunRowKeysAsync(db.MigratorConnectionString, runId, entity.EntityId))
            .Should()
            .BeEmpty();

        // Second run: succeeding step commits both soft-delete and outbox atomically.
        var traceEntity = new List<bool>();
        var traceDb = new List<bool>();
        var succeedingExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<FlagSoftDeleteRecord, OutboxFlagStep>(
                new OutboxFlagStep(context, "step-ok", traceEntity, traceDb)
            ),
        ]);
        var succeedingStore = CreateStore(context, options, succeedingExecutor);

        var count = await succeedingStore.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(entity, writer.MarkerPropertyName, assignments)
        );

        count.Affected.Should().Be(1);
        traceEntity.Should().Equal(false);
        traceDb.Should().Equal(true);
        context.ChangeTracker.Clear();
        var updated = await context.FlagRecords.FindAsync(dueId);
        updated!.IsDeleted.Should().BeTrue();
        updated.DeletedAt.Should().Be(_asOf);
        (await context.Outbox.CountAsync()).Should().Be(1);
        (await ReadRunRowKeysAsync(db.MigratorConnectionString, runId, entity.EntityId))
            .Should()
            .Equal(dueId.ToString("D"));
    }

    [Fact]
    public async Task LockedRow_IsSkippedViaSkipLocked_WhileOtherDueRowsSoftDelete()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var lockedId = Guid.Parse("00000000-0000-0000-0000-000000000010");
        var freeId = Guid.Parse("00000000-0000-0000-0000-000000000020");
        context.FlagRecords.AddRange(
            new FlagSoftDeleteRecord
            {
                Id = lockedId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            },
            new FlagSoftDeleteRecord
            {
                Id = freeId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(FlagSoftDeleteRecord));
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);

        // Hold an exclusive row lock on lockedId from a second connection.
        await using var lockerConn = new NpgsqlConnection(db.MigratorConnectionString);
        await lockerConn.OpenAsync();
        await using var lockerTx = await lockerConn.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                "SELECT 1 FROM flag_records WHERE id = @id FOR UPDATE;",
                lockerConn,
                lockerTx
            )
        )
        {
            lockCmd.Parameters.AddWithValue("id", lockedId);
            await lockCmd.ExecuteScalarAsync();
        }

        var writer = SoftDeleteWriters.FlagAndTimestamp(
            nameof(FlagSoftDeleteRecord.IsDeleted),
            nameof(FlagSoftDeleteRecord.DeletedAt)
        );
        var assignments = writer.GetAssignments(
            new ColumnAssignmentContext(entity.EntityType, entity.Category, null, _asOf)
        );
        var store = CreateStore(context, options);

        var count = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(entity, writer.MarkerPropertyName, assignments)
        );

        await lockerTx.RollbackAsync();

        count.Affected.Should().Be(1);
        count.SkippedCount.Should().Be(1);

        context.ChangeTracker.Clear();
        (await context.FlagRecords.FindAsync(lockedId))!.IsDeleted.Should().BeFalse();
        (await context.FlagRecords.FindAsync(freeId))!.IsDeleted.Should().BeTrue();
    }

    [Fact]
    public async Task LockTimeout_55P03_DefersSingleTableAndTpt_InNonDueCountAndBatchPaths()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var flagDueId = Guid.NewGuid();
        context.FlagRecords.Add(
            new FlagSoftDeleteRecord
            {
                Id = flagDueId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        context.TptDerivedRecords.AddRange(
            new TptDerivedRecord
            {
                Id = 301,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                BaseNote = "tpt-due",
                DerivedDeletedAt = null,
            },
            new TptDerivedRecord
            {
                Id = 302,
                ClosedAt = _cutoff.AddDays(5),
                IsDeleted = false,
                BaseNote = "tpt-retained",
                DerivedDeletedAt = null,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50, lockTimeout: TimeSpan.FromMilliseconds(100));
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var flagEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(FlagSoftDeleteRecord)
        );
        var tptDerivedEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TptDerivedRecord)
        );
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        var flagWorkItem = CreateWorkItem(
            flagEntity,
            nameof(FlagSoftDeleteRecord.IsDeleted),
            [
                new ColumnAssignment.Set(nameof(FlagSoftDeleteRecord.IsDeleted), true),
                new ColumnAssignment.Set(nameof(FlagSoftDeleteRecord.DeletedAt), _asOf),
            ]
        );
        var tptWorkItem = CreateWorkItem(
            tptDerivedEntity,
            nameof(TptDerivedRecord.IsDeleted),
            [
                new ColumnAssignment.Set(nameof(TptDerivedRecord.IsDeleted), true),
                new ColumnAssignment.Set(nameof(TptDerivedRecord.DerivedDeletedAt), _asOf),
            ]
        );

        // 1. Single-table non-due count hits 55P03 when the target table is locked.
        await WithAccessExclusiveTableLockAsync(
            db.MigratorConnectionString,
            "public.flag_records",
            async () =>
            {
                var count = await store.ExecuteEntityAsync(
                    registry.CohortSchema,
                    runId,
                    null,
                    _asOf,
                    flagWorkItem
                );
                count.DeferredCount.Should().Be(1);
                count.Affected.Should().Be(0);
            }
        );

        // 2. Single-table batch Statement 2 hits 55P03 when retention_run_rows is locked.
        await WithAccessExclusiveTableLockAsync(
            db.MigratorConnectionString,
            "public.retention_run_rows",
            async () =>
            {
                var count = await store.ExecuteEntityAsync(
                    registry.CohortSchema,
                    runId,
                    null,
                    _asOf,
                    flagWorkItem
                );
                count.DeferredCount.Should().Be(1);
                count.Affected.Should().Be(0);
            }
        );

        // 3. TPT non-due count hits 55P03 when the base table is locked.
        await WithAccessExclusiveTableLockAsync(
            db.MigratorConnectionString,
            "public.tpt_base_records",
            async () =>
            {
                var count = await store.ExecuteEntityAsync(
                    registry.CohortSchema,
                    runId,
                    null,
                    _asOf,
                    tptWorkItem
                );
                count.DeferredCount.Should().Be(1);
                count.Affected.Should().Be(0);
            }
        );

        // 4. TPT batch Statement 2 hits 55P03 when retention_run_rows is locked.
        await WithAccessExclusiveTableLockAsync(
            db.MigratorConnectionString,
            "public.retention_run_rows",
            async () =>
            {
                var count = await store.ExecuteEntityAsync(
                    registry.CohortSchema,
                    runId,
                    null,
                    _asOf,
                    tptWorkItem
                );
                count.DeferredCount.Should().Be(1);
                count.Affected.Should().Be(0);
                count.RetainedCount.Should().Be(1);
            }
        );

        context.ChangeTracker.Clear();
        (await context.FlagRecords.FindAsync(flagDueId))!.IsDeleted.Should().BeFalse();
        (await context.TptDerivedRecords.FindAsync(301))!.IsDeleted.Should().BeFalse();
    }

    [Fact]
    public async Task CallerSerializableTransaction_40001_PropagatesOriginalPostgresException()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var dueId = Guid.NewGuid();
        context.FlagRecords.Add(
            new FlagSoftDeleteRecord
            {
                Id = dueId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(FlagSoftDeleteRecord));
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        await using var callerTx = await context.Database.BeginTransactionAsync(
            IsolationLevel.Serializable
        );

        // Establish the SERIALIZABLE snapshot before a concurrent writer updates the due row.
        (await context.FlagRecords.CountAsync()).Should().Be(1);

        await using (var writerConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await writerConn.OpenAsync();
            await using var updateCmd = new NpgsqlCommand(
                "UPDATE public.flag_records SET version = version + 1 WHERE id = @id;",
                writerConn
            );
            updateCmd.Parameters.AddWithValue("id", dueId);
            await updateCmd.ExecuteNonQueryAsync();
        }

        var workItem = CreateWorkItem(
            entity,
            nameof(FlagSoftDeleteRecord.IsDeleted),
            [new ColumnAssignment.Set(nameof(FlagSoftDeleteRecord.IsDeleted), true)]
        );

        var act = () =>
            store.ExecuteEntityAsync(registry.CohortSchema, runId, null, _asOf, workItem);
        var thrown = await act.Should().ThrowAsync<PostgresException>();
        thrown.Which.SqlState.Should().Be(PostgresErrorCodes.SerializationFailure);
        thrown.Which.SqlState.Should().NotBe(PostgresErrorCodes.InFailedSqlTransaction);

        await callerTx.RollbackAsync();
    }

    [Fact]
    public async Task Tph_ZeroIncludedDiscriminators_FastReturnsZeroCountWithoutTouchingRows()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        context.TphAllMarkedChildren.Add(
            new TphAllMarkedChild
            {
                Id = 501,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var abstractBase = registry.Entities.Single(e =>
            e.EntityType == typeof(TphAllMarkedAbstractBase)
        );

        abstractBase.PhysicalTables.Should().NotBeEmpty();
        abstractBase.TphFilter.Should().NotBeNull();
        abstractBase.TphFilter!.MatchesAllRows.Should().BeFalse();
        abstractBase.TphFilter.IncludedDiscriminatorValues.Should().BeEmpty();

        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        var count = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(
                abstractBase,
                nameof(TphAllMarkedAbstractBase.IsDeleted),
                [new ColumnAssignment.Set(nameof(TphAllMarkedAbstractBase.IsDeleted), true)]
            )
        );

        count.Strategy.Should().Be(RetentionStrategy.SoftDelete);
        count.Affected.Should().Be(0);
        count.HeldCount.Should().Be(0);
        count.BlockedCount.Should().Be(0);
        count.SkippedCount.Should().Be(0);
        count.NullAnchorCount.Should().Be(0);
        count.RetainedCount.Should().Be(0);
        count.DeferredCount.Should().Be(0);

        context.ChangeTracker.Clear();
        (await context.TphAllMarkedChildren.FindAsync(501))!.IsDeleted.Should().BeFalse();
    }

    [Fact]
    public async Task NonUtcAsOf_SoftDeletesSingleTableAndTptRowsWithoutThrowing()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var nonUtcAsOf = new DateTimeOffset(2026, 4, 15, 14, 0, 0, TimeSpan.FromHours(2));
        var flagDueId = Guid.NewGuid();
        context.FlagRecords.Add(
            new FlagSoftDeleteRecord
            {
                Id = flagDueId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        context.TptDerivedRecords.Add(
            new TptDerivedRecord
            {
                Id = 601,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                BaseNote = "tpt-non-utc",
                DerivedDeletedAt = null,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var flagEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(FlagSoftDeleteRecord)
        );
        var tptDerivedEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TptDerivedRecord)
        );
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        var flagCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            nonUtcAsOf,
            CreateWorkItem(
                flagEntity,
                nameof(FlagSoftDeleteRecord.IsDeleted),
                [
                    new ColumnAssignment.Set(nameof(FlagSoftDeleteRecord.IsDeleted), true),
                    new ColumnAssignment.Set(nameof(FlagSoftDeleteRecord.DeletedAt), nonUtcAsOf),
                ]
            )
        );
        var tptCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            nonUtcAsOf,
            CreateWorkItem(
                tptDerivedEntity,
                nameof(TptDerivedRecord.IsDeleted),
                [
                    new ColumnAssignment.Set(nameof(TptDerivedRecord.IsDeleted), true),
                    new ColumnAssignment.Set(nameof(TptDerivedRecord.DerivedDeletedAt), nonUtcAsOf),
                ]
            )
        );

        flagCount.Affected.Should().Be(1);
        tptCount.Affected.Should().Be(1);

        context.ChangeTracker.Clear();
        var flagRow = await context.FlagRecords.FindAsync(flagDueId);
        flagRow!.IsDeleted.Should().BeTrue();
        flagRow.DeletedAt.Should().Be(nonUtcAsOf.ToUniversalTime());

        var tptRow = await context.TptDerivedRecords.FindAsync(601);
        tptRow!.IsDeleted.Should().BeTrue();
        tptRow.DerivedDeletedAt.Should().Be(nonUtcAsOf.ToUniversalTime());
    }

    [Fact]
    public async Task FlagAndTimestamp_AndTimestampOnly_CoerceDateOnlyUsingBusinessTimeZone_AndValueConvertedDateTime()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        // 2026-04-15 22:30 UTC is 2026-04-16 07:30 in Asia/Tokyo (+09:00), so DateOnly coercion
        // must stamp 2026-04-16 rather than the UTC calendar date 2026-04-15.
        var tokyoTz = TimeZoneInfo.FindSystemTimeZoneById("Asia/Tokyo");
        var lateUtcAsOf = new DateTimeOffset(2026, 4, 15, 22, 30, 0, TimeSpan.Zero);
        var expectedTokyoDate = new DateOnly(2026, 4, 16);

        var dateFlagId = Guid.NewGuid();
        var dateTsId = Guid.NewGuid();
        var vcDtFlagId = Guid.NewGuid();
        var vcDtTsId = Guid.NewGuid();

        context.DateOnlyFlagRecords.Add(
            new DateOnlySoftDeleteRecord
            {
                Id = dateFlagId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                DeletedDate = null,
            }
        );
        context.DateOnlyTimestampRecords.Add(
            new DateOnlyTimestampRecord
            {
                Id = dateTsId,
                ClosedAt = _cutoff.AddDays(-5),
                DeletedDate = null,
            }
        );
        context.ConvertedDateTimeFlagRecords.Add(
            new ConvertedDateTimeSoftDeleteRecord
            {
                Id = vcDtFlagId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                DeletedAt = null,
            }
        );
        context.ConvertedDateTimeTimestampRecords.Add(
            new ConvertedDateTimeTimestampRecord
            {
                Id = vcDtTsId,
                ClosedAt = _cutoff.AddDays(-5),
                DeletedAt = null,
            }
        );
        await context.SaveChangesAsync();

        var options = CreateOptions(batchSize: 50, timeZone: "Asia/Tokyo");
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);
        var store = CreateStore(context, options);

        // 1. FlagAndTimestamp on DateOnly column (using options.TimeZone fallback when
        // item.TimeZone is null)
        var dateFlagEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(DateOnlySoftDeleteRecord)
        );
        var dateFlagWriter = SoftDeleteWriters.FlagAndTimestamp(
            nameof(DateOnlySoftDeleteRecord.IsDeleted),
            nameof(DateOnlySoftDeleteRecord.DeletedDate)
        );
        var dateFlagAssignments = dateFlagWriter.GetAssignments(
            new ColumnAssignmentContext(
                dateFlagEntity.EntityType,
                dateFlagEntity.Category,
                null,
                lateUtcAsOf
            )
        );
        var dateFlagCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            lateUtcAsOf,
            CreateWorkItem(
                dateFlagEntity,
                dateFlagWriter.MarkerPropertyName,
                dateFlagAssignments,
                timeZone: tokyoTz
            )
        );
        dateFlagCount.Affected.Should().Be(1);

        // 2. TimestampOnly on DateOnly column (using explicit item.TimeZone)
        var dateTsEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(DateOnlyTimestampRecord)
        );
        var dateTsWriter = SoftDeleteWriters.TimestampOnly(
            nameof(DateOnlyTimestampRecord.DeletedDate)
        );
        var dateTsAssignments = dateTsWriter.GetAssignments(
            new ColumnAssignmentContext(
                dateTsEntity.EntityType,
                dateTsEntity.Category,
                null,
                lateUtcAsOf
            )
        );
        var dateTsCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            lateUtcAsOf,
            CreateWorkItem(
                dateTsEntity,
                dateTsWriter.MarkerPropertyName,
                dateTsAssignments,
                timeZone: tokyoTz
            )
        );
        dateTsCount.Affected.Should().Be(1);

        // 3. FlagAndTimestamp on ValueConverter-backed DateTime column
        var vcDtFlagEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(ConvertedDateTimeSoftDeleteRecord)
        );
        var vcDtFlagWriter = SoftDeleteWriters.FlagAndTimestamp(
            nameof(ConvertedDateTimeSoftDeleteRecord.IsDeleted),
            nameof(ConvertedDateTimeSoftDeleteRecord.DeletedAt)
        );
        var vcDtFlagAssignments = vcDtFlagWriter.GetAssignments(
            new ColumnAssignmentContext(
                vcDtFlagEntity.EntityType,
                vcDtFlagEntity.Category,
                null,
                lateUtcAsOf
            )
        );
        var vcDtFlagCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            lateUtcAsOf,
            CreateWorkItem(
                vcDtFlagEntity,
                vcDtFlagWriter.MarkerPropertyName,
                vcDtFlagAssignments,
                timeZone: tokyoTz
            )
        );
        vcDtFlagCount.Affected.Should().Be(1);

        // 4. TimestampOnly on ValueConverter-backed DateTime column
        var vcDtTsEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(ConvertedDateTimeTimestampRecord)
        );
        var vcDtTsWriter = SoftDeleteWriters.TimestampOnly(
            nameof(ConvertedDateTimeTimestampRecord.DeletedAt)
        );
        var vcDtTsAssignments = vcDtTsWriter.GetAssignments(
            new ColumnAssignmentContext(
                vcDtTsEntity.EntityType,
                vcDtTsEntity.Category,
                null,
                lateUtcAsOf
            )
        );
        var vcDtTsCount = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            lateUtcAsOf,
            CreateWorkItem(
                vcDtTsEntity,
                vcDtTsWriter.MarkerPropertyName,
                vcDtTsAssignments,
                timeZone: tokyoTz
            )
        );
        vcDtTsCount.Affected.Should().Be(1);

        context.ChangeTracker.Clear();

        var loadedDateFlag = await context.DateOnlyFlagRecords.FindAsync(dateFlagId);
        loadedDateFlag!.IsDeleted.Should().BeTrue();
        loadedDateFlag.DeletedDate.Should().Be(expectedTokyoDate);

        var loadedDateTs = await context.DateOnlyTimestampRecords.FindAsync(dateTsId);
        loadedDateTs!.DeletedDate.Should().Be(expectedTokyoDate);

        var loadedVcDtFlag = await context.ConvertedDateTimeFlagRecords.FindAsync(vcDtFlagId);
        loadedVcDtFlag!.IsDeleted.Should().BeTrue();
        loadedVcDtFlag.DeletedAt.Should().Be(lateUtcAsOf.UtcDateTime);

        var loadedVcDtTs = await context.ConvertedDateTimeTimestampRecords.FindAsync(vcDtTsId);
        loadedVcDtTs!.DeletedAt.Should().Be(lateUtcAsOf.UtcDateTime);
    }

    [Fact]
    public async Task BeforeUpdateTriggerReturningNull_ExcludesSuppressedRowsFromSingleTable_WithAndWithoutSteps()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        var suppressedWithStepsId = Guid.Parse("00000000-0000-0000-0000-000000000101");
        var allowedWithStepsId = Guid.Parse("00000000-0000-0000-0000-000000000102");
        var suppressedNoStepsId = Guid.Parse("00000000-0000-0000-0000-000000000201");
        var allowedNoStepsId = Guid.Parse("00000000-0000-0000-0000-000000000202");

        context.FlagRecords.AddRange(
            new FlagSoftDeleteRecord
            {
                Id = suppressedWithStepsId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            },
            new FlagSoftDeleteRecord
            {
                Id = allowedWithStepsId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        await context.SaveChangesAsync();

        await ExecuteSqlAsync(
            db.MigratorConnectionString,
            $"""
            CREATE OR REPLACE FUNCTION public.suppress_flag_soft_delete() RETURNS trigger AS $$
            BEGIN
                IF OLD.id IN ('{suppressedWithStepsId:D}'::uuid, '{suppressedNoStepsId:D}'::uuid) THEN
                    RETURN NULL;
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_suppress_flag_soft_delete
            BEFORE UPDATE ON public.flag_records
            FOR EACH ROW EXECUTE FUNCTION public.suppress_flag_soft_delete();
            """
        );

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var entity = registry.Entities.Single(e => e.EntityType == typeof(FlagSoftDeleteRecord));
        var writer = SoftDeleteWriters.FlagAndTimestamp(
            nameof(FlagSoftDeleteRecord.IsDeleted),
            nameof(FlagSoftDeleteRecord.DeletedAt)
        );
        var assignments = writer.GetAssignments(
            new ColumnAssignmentContext(entity.EntityType, entity.Category, null, _asOf)
        );

        // 1. With IRetentionStep<TEntity>
        var runId1 = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId1);
        var stepObserved = new List<(Guid Id, bool IsDeleted)>();
        var stepExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<FlagSoftDeleteRecord, RecordingFlagStep>(
                new RecordingFlagStep(stepObserved)
            ),
        ]);
        var storeWithSteps = CreateStore(context, options, stepExecutor);

        var count1 = await storeWithSteps.ExecuteEntityAsync(
            registry.CohortSchema,
            runId1,
            null,
            _asOf,
            CreateWorkItem(entity, writer.MarkerPropertyName, assignments)
        );

        count1.Affected.Should().Be(1);
        stepObserved.Should().Equal((allowedWithStepsId, false));
        (await ReadRunRowKeysAsync(db.MigratorConnectionString, runId1, entity.EntityId))
            .Should()
            .Equal(allowedWithStepsId.ToString("D"));

        context.ChangeTracker.Clear();
        (await context.FlagRecords.FindAsync(suppressedWithStepsId))!.IsDeleted.Should().BeFalse();
        (await context.FlagRecords.FindAsync(suppressedWithStepsId))!.DeletedAt.Should().BeNull();
        (await context.FlagRecords.FindAsync(allowedWithStepsId))!.IsDeleted.Should().BeTrue();
        (await context.FlagRecords.FindAsync(allowedWithStepsId))!.DeletedAt.Should().Be(_asOf);

        // 2. Without steps (fast atomic UPDATE path)
        context.FlagRecords.AddRange(
            new FlagSoftDeleteRecord
            {
                Id = suppressedNoStepsId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            },
            new FlagSoftDeleteRecord
            {
                Id = allowedNoStepsId,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                Version = 1,
            }
        );
        await context.SaveChangesAsync();

        var runId2 = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId2);
        var storeNoSteps = CreateStore(context, options);

        var count2 = await storeNoSteps.ExecuteEntityAsync(
            registry.CohortSchema,
            runId2,
            null,
            _asOf,
            CreateWorkItem(entity, writer.MarkerPropertyName, assignments)
        );

        count2.Affected.Should().Be(1);
        (await ReadRunRowKeysAsync(db.MigratorConnectionString, runId2, entity.EntityId))
            .Should()
            .Equal(allowedNoStepsId.ToString("D"));

        context.ChangeTracker.Clear();
        (await context.FlagRecords.FindAsync(suppressedNoStepsId))!.IsDeleted.Should().BeFalse();
        (await context.FlagRecords.FindAsync(allowedNoStepsId))!.IsDeleted.Should().BeTrue();
    }

    [Fact]
    public async Task BeforeUpdateTriggerReturningNull_OnSecondTptTable_RollsBackPartialMutation_AndExcludesSuppressedRows()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await EnsureSchemaAsync(context, db.MigratorConnectionString);

        // 701: allowed on both tables
        // 702: suppressed on tpt_derived_records (2nd updated table) -> must roll back
        //      tpt_base_records update via savepoint
        // 703: suppressed on tpt_base_records (1st updated table / marker table) -> must narrow
        //      before tpt_derived_records updates
        context.TptDerivedRecords.AddRange(
            new TptDerivedRecord
            {
                Id = 701,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                BaseNote = "allowed",
                DerivedDeletedAt = null,
            },
            new TptDerivedRecord
            {
                Id = 702,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                BaseNote = "suppressed-second-table",
                DerivedDeletedAt = null,
            },
            new TptDerivedRecord
            {
                Id = 703,
                ClosedAt = _cutoff.AddDays(-5),
                IsDeleted = false,
                BaseNote = "suppressed-first-table",
                DerivedDeletedAt = null,
            }
        );
        await context.SaveChangesAsync();

        await ExecuteSqlAsync(
            db.MigratorConnectionString,
            """
            CREATE OR REPLACE FUNCTION public.suppress_tpt_base() RETURNS trigger AS $$
            BEGIN
                IF OLD."Id" = 703 THEN
                    RETURN NULL;
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_suppress_tpt_base
            BEFORE UPDATE ON public.tpt_base_records
            FOR EACH ROW EXECUTE FUNCTION public.suppress_tpt_base();

            CREATE OR REPLACE FUNCTION public.suppress_tpt_derived() RETURNS trigger AS $$
            BEGIN
                IF OLD."Id" = 702 THEN
                    RETURN NULL;
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_suppress_tpt_derived
            BEFORE UPDATE ON public.tpt_derived_records
            FOR EACH ROW EXECUTE FUNCTION public.suppress_tpt_derived();
            """
        );

        var options = CreateOptions(batchSize: 50);
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var tptDerivedEntity = registry.Entities.Single(e =>
            e.EntityType == typeof(TptDerivedRecord)
        );
        var runId = Guid.NewGuid();
        await SeedRunRowAsync(db.MigratorConnectionString, runId);

        var stepObserved = new List<(int Id, bool IsDeleted, DateTimeOffset? DerivedDeletedAt)>();
        var stepExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<TptDerivedRecord, RecordingTptDerivedStep>(
                new RecordingTptDerivedStep(stepObserved)
            ),
        ]);
        var store = CreateStore(context, options, stepExecutor);

        // Intentionally list DerivedDeletedAt (owning table) before IsDeleted (ancestor marker
        // table) to also verify that TPT SoftDelete orders the marker-column table group first.
        var count = await store.ExecuteEntityAsync(
            registry.CohortSchema,
            runId,
            null,
            _asOf,
            CreateWorkItem(
                tptDerivedEntity,
                nameof(TptDerivedRecord.IsDeleted),
                [
                    new ColumnAssignment.Set(nameof(TptDerivedRecord.DerivedDeletedAt), _asOf),
                    new ColumnAssignment.Set(nameof(TptDerivedRecord.IsDeleted), true),
                ]
            )
        );

        count.Affected.Should().Be(1);
        stepObserved.Should().Equal((701, false, (DateTimeOffset?)null));
        (await ReadRunRowKeysAsync(db.MigratorConnectionString, runId, tptDerivedEntity.EntityId))
            .Should()
            .Equal("701");

        context.ChangeTracker.Clear();
        var row701 = await context.TptDerivedRecords.FindAsync(701);
        row701!.IsDeleted.Should().BeTrue();
        row701.DerivedDeletedAt.Should().Be(_asOf);

        var row702 = await context.TptDerivedRecords.FindAsync(702);
        row702!.IsDeleted.Should().BeFalse();
        row702.DerivedDeletedAt.Should().BeNull();

        var row703 = await context.TptDerivedRecords.FindAsync(703);
        row703!.IsDeleted.Should().BeFalse();
        row703.DerivedDeletedAt.Should().BeNull();
    }

    private static async Task WithAccessExclusiveTableLockAsync(
        string connectionString,
        string qualifiedTable,
        Func<Task> action
    )
    {
        await using var blockerConn = new NpgsqlConnection(connectionString);
        await blockerConn.OpenAsync();
        await using var blockerTx = await blockerConn.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                $"LOCK TABLE {qualifiedTable} IN ACCESS EXCLUSIVE MODE;",
                blockerConn,
                blockerTx
            )
        )
        {
            await lockCmd.ExecuteNonQueryAsync();
        }

        try
        {
            await action();
        }
        finally
        {
            await blockerTx.RollbackAsync();
        }
    }

    private static CohortOptions CreateOptions(
        int batchSize = 50,
        TenancyMode tenancyMode = TenancyMode.SingleTenant,
        string? tenantPropertyName = null,
        TimeSpan? lockTimeout = null,
        string timeZone = "UTC"
    ) =>
        new(
            tenancyMode: tenancyMode,
            tenantPropertyName: tenantPropertyName,
            softDeleteWriter: null,
            anonymisedAtPropertyName: null,
            anonymiseUpdateHook: null,
            batchSize: batchSize,
            lockTimeout: lockTimeout ?? TimeSpan.FromSeconds(5),
            schedule: null,
            timeZone: timeZone
        );

    private static SoftDeleteEntityWorkItem CreateWorkItem(
        RetainedEntityMetadata entity,
        string markerPropertyName,
        IReadOnlyList<ColumnAssignment> assignments,
        TimeZoneInfo? timeZone = null
    ) =>
        new(
            entity,
            _cutoff,
            _cutoffDate,
            markerPropertyName,
            assignments,
            timeZone ?? TimeZoneInfo.Utc
        );

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static PostgresSoftDeleteBatchStore CreateStore(
        SoftDeleteStoreTestDbContext context,
        CohortOptions options,
        RetentionStepBatchExecutor? stepExecutor = null
    ) =>
        new(
            new FixedDbContextAccessor(context),
            options,
            new HoldSqlContract(),
            stepExecutor ?? new RetentionStepBatchExecutor([])
        );

    private static async Task EnsureSchemaAsync(
        SoftDeleteStoreTestDbContext context,
        string connectionString
    )
    {
        await context.Database.EnsureCreatedAsync();
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CohortHoldGuardSql.BuildCreateHoldGuardFunctionsSql(),
            conn
        );
        await cmd.ExecuteNonQueryAsync();
    }

    private static SoftDeleteStoreTestDbContext CreateDbContext(string connectionString)
    {
        var options = new DbContextOptionsBuilder<SoftDeleteStoreTestDbContext>()
            .UseNpgsql(connectionString)
            .Options;
        return new SoftDeleteStoreTestDbContext(options);
    }

    private static async Task SeedRunRowAsync(string connectionString, Guid runId)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO public.retention_runs (run_id, tenant_id, run_kind, status, started_at)
            VALUES (@runId, NULL, 'sweep', 'running', @startedAt);
            """,
            conn
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("startedAt", _asOf);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task SeedActiveHoldAsync(
        string connectionString,
        Guid entityId,
        string recordKey,
        Guid? tenantId
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO public.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at)
            VALUES (@holdId, @entityId, @recordKey, @tenantId, 'legal hold', @createdAt);
            """,
            conn
        );
        cmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
        cmd.Parameters.AddWithValue("entityId", entityId);
        cmd.Parameters.AddWithValue("recordKey", recordKey);
        cmd.Parameters.AddWithValue("tenantId", (object?)tenantId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("createdAt", _asOf.AddDays(-1));
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<List<string>> ReadRunRowKeysAsync(
        string connectionString,
        Guid runId,
        Guid entityId
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT record_key
            FROM public.retention_run_rows
            WHERE run_id = @runId AND entity_id = @entityId
            ORDER BY record_key;
            """,
            conn
        );
        cmd.Parameters.AddWithValue("runId", runId);
        cmd.Parameters.AddWithValue("entityId", entityId);
        var keys = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            keys.Add(reader.GetString(0));
        }

        return keys;
    }

    private sealed class FixedDbContextAccessor(DbContext dbContext) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => dbContext;

        public IDbContextOptions? GetDbContextOptions() => null;
    }

    private sealed class OutboxFlagStep(
        SoftDeleteStoreTestDbContext dbContext,
        string tag,
        List<bool> observedEntityDeleted,
        List<bool> observedDbDeleted
    ) : IRetentionStep<FlagSoftDeleteRecord>
    {
        public async Task ExecuteAsync(
            FlagSoftDeleteRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observedEntityDeleted.Add(row.IsDeleted);
            var dbIsDeleted = await dbContext
                .FlagRecords.AsNoTracking()
                .Where(r => r.Id == row.Id)
                .Select(r => r.IsDeleted)
                .SingleAsync(cancellationToken);
            observedDbDeleted.Add(dbIsDeleted);
            dbContext.Outbox.Add(
                new OutboxEntry
                {
                    Id = Guid.NewGuid(),
                    Payload = string.Create(
                        CultureInfo.InvariantCulture,
                        $"{tag}:{row.Id}:{context.Strategy}"
                    ),
                }
            );
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class RecordingFlagStep(List<(Guid Id, bool IsDeleted)> observed)
        : IRetentionStep<FlagSoftDeleteRecord>
    {
        public Task ExecuteAsync(
            FlagSoftDeleteRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((row.Id, row.IsDeleted));
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingTptDerivedStep(
        List<(int Id, bool IsDeleted, DateTimeOffset? DerivedDeletedAt)> observed
    ) : IRetentionStep<TptDerivedRecord>
    {
        public Task ExecuteAsync(
            TptDerivedRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            observed.Add((row.Id, row.IsDeleted, row.DerivedDeletedAt));
            return Task.CompletedTask;
        }
    }

    private sealed class ThrowingFlagStep : IRetentionStep<FlagSoftDeleteRecord>
    {
        public Task ExecuteAsync(
            FlagSoftDeleteRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("boom");
    }

    [Retain("flag-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111101")]
    private sealed class FlagSoftDeleteRecord
    {
        public Guid Id { get; set; }

        public Guid? TenantId { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }

        public int Version { get; set; }
    }

    [Retain("ts-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111102")]
    [RetentionTenantless]
    private sealed class TimestampOnlyRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [Retain("vc-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111103")]
    [RetentionTenantless]
    private sealed class ConvertedBoolRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    [Retain("tpt-base", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111104")]
    [RetentionTenantless]
    private class TptBaseRecord
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public string BaseNote { get; set; } = string.Empty;
    }

    [Retain("tpt-derived", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111105")]
    [RetentionTenantless]
    private sealed class TptDerivedRecord : TptBaseRecord
    {
        public DateTimeOffset? DerivedDeletedAt { get; set; }
    }

    [Retain("tpc-soft", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111106")]
    [RetentionTenantless]
    private abstract class TpcSoftBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    private sealed class TpcSoftAlpha : TpcSoftBase;

    private sealed class TpcSoftBeta : TpcSoftBase;

    [Retain("tph-base", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111107")]
    [RetentionTenantless]
    private class TphBaseRecord
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }
    }

    [Retain("tph-special", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111108")]
    [RetentionTenantless]
    private sealed class TphSpecialRecord : TphBaseRecord;

    [Retain("tph-all-marked-base", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111109")]
    [RetentionTenantless]
    private abstract class TphAllMarkedAbstractBase
    {
        public int Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }
    }

    [Retain("tph-all-marked-child", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111110")]
    [RetentionTenantless]
    private sealed class TphAllMarkedChild : TphAllMarkedAbstractBase;

    [Retain("date-flag-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111111")]
    [RetentionTenantless]
    private sealed class DateOnlySoftDeleteRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateOnly? DeletedDate { get; set; }
    }

    [Retain("date-ts-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111112")]
    [RetentionTenantless]
    private sealed class DateOnlyTimestampRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public DateOnly? DeletedDate { get; set; }
    }

    [Retain("vc-dt-flag-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111113")]
    [RetentionTenantless]
    private sealed class ConvertedDateTimeSoftDeleteRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTime? DeletedAt { get; set; }
    }

    [Retain("vc-dt-ts-records", nameof(ClosedAt))]
    [RetentionEntityId("11111111-1111-1111-1111-111111111114")]
    [RetentionTenantless]
    private sealed class ConvertedDateTimeTimestampRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset? ClosedAt { get; set; }

        public DateTime? DeletedAt { get; set; }
    }

    private sealed class OutboxEntry
    {
        public Guid Id { get; set; }

        public string Payload { get; set; } = string.Empty;
    }

    private sealed class SoftDeleteStoreTestDbContext(
        DbContextOptions<SoftDeleteStoreTestDbContext> options
    ) : DbContext(options)
    {
        public DbSet<FlagSoftDeleteRecord> FlagRecords => Set<FlagSoftDeleteRecord>();

        public DbSet<TimestampOnlyRecord> TimestampOnlyRecords => Set<TimestampOnlyRecord>();

        public DbSet<ConvertedBoolRecord> ConvertedBoolRecords => Set<ConvertedBoolRecord>();

        public DbSet<TptBaseRecord> TptBaseRecords => Set<TptBaseRecord>();

        public DbSet<TptDerivedRecord> TptDerivedRecords => Set<TptDerivedRecord>();

        public DbSet<TpcSoftAlpha> TpcAlphas => Set<TpcSoftAlpha>();

        public DbSet<TpcSoftBeta> TpcBetas => Set<TpcSoftBeta>();

        public DbSet<TphBaseRecord> TphBaseRecords => Set<TphBaseRecord>();

        public DbSet<TphAllMarkedChild> TphAllMarkedChildren => Set<TphAllMarkedChild>();

        public DbSet<DateOnlySoftDeleteRecord> DateOnlyFlagRecords =>
            Set<DateOnlySoftDeleteRecord>();

        public DbSet<DateOnlyTimestampRecord> DateOnlyTimestampRecords =>
            Set<DateOnlyTimestampRecord>();

        public DbSet<ConvertedDateTimeSoftDeleteRecord> ConvertedDateTimeFlagRecords =>
            Set<ConvertedDateTimeSoftDeleteRecord>();

        public DbSet<ConvertedDateTimeTimestampRecord> ConvertedDateTimeTimestampRecords =>
            Set<ConvertedDateTimeTimestampRecord>();

        public DbSet<OutboxEntry> Outbox => Set<OutboxEntry>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();

            modelBuilder.Entity<FlagSoftDeleteRecord>(e =>
            {
                e.ToTable("flag_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.TenantId).HasColumnName("tenant_id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted).HasColumnName("is_deleted");
                e.Property(x => x.DeletedAt).HasColumnName("deleted_at");
                e.Property(x => x.Version).HasColumnName("version");
            });

            modelBuilder.Entity<TimestampOnlyRecord>(e =>
            {
                e.ToTable("ts_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.DeletedAt).HasColumnName("deleted_at");
            });

            modelBuilder.Entity<ConvertedBoolRecord>(e =>
            {
                e.ToTable("vc_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted)
                    .HasColumnName("is_deleted_yn")
                    .HasConversion(v => v ? "Y" : "N", s => s == "Y");
                e.Property(x => x.DeletedAt).HasColumnName("deleted_at");
            });

            modelBuilder.Entity<TptBaseRecord>(e =>
            {
                e.ToTable("tpt_base_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TptDerivedRecord>(e => e.ToTable("tpt_derived_records"));

            modelBuilder.Entity<TpcSoftBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TpcSoftAlpha>(e => e.ToTable("tpc_soft_alphas"));
            modelBuilder.Entity<TpcSoftBeta>(e => e.ToTable("tpc_soft_betas"));

            modelBuilder.Entity<TphBaseRecord>(e =>
            {
                e.ToTable("tph_soft_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.HasDiscriminator<string>("kind")
                    .HasValue<TphBaseRecord>("base")
                    .HasValue<TphSpecialRecord>("special");
            });
            modelBuilder.Entity<TphSpecialRecord>();

            modelBuilder.Entity<TphAllMarkedAbstractBase>(e =>
            {
                e.ToTable("tph_all_marked_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.HasDiscriminator<string>("kind").HasValue<TphAllMarkedChild>("child");
            });
            modelBuilder.Entity<TphAllMarkedChild>();

            modelBuilder.Entity<DateOnlySoftDeleteRecord>(e =>
            {
                e.ToTable("date_flag_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted).HasColumnName("is_deleted");
                e.Property(x => x.DeletedDate).HasColumnName("deleted_date").HasColumnType("date");
            });

            modelBuilder.Entity<DateOnlyTimestampRecord>(e =>
            {
                e.ToTable("date_ts_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.DeletedDate).HasColumnName("deleted_date").HasColumnType("date");
            });

            modelBuilder.Entity<ConvertedDateTimeSoftDeleteRecord>(e =>
            {
                e.ToTable("vc_dt_flag_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.IsDeleted).HasColumnName("is_deleted");
                e.Property(x => x.DeletedAt)
                    .HasColumnName("deleted_at_epoch_ms")
                    .HasConversion(
                        v =>
                            v.HasValue
                                ? new DateTimeOffset(
                                    DateTime.SpecifyKind(v.Value, DateTimeKind.Utc)
                                ).ToUnixTimeMilliseconds()
                                : (long?)null,
                        ms =>
                            ms.HasValue
                                ? DateTimeOffset.FromUnixTimeMilliseconds(ms.Value).UtcDateTime
                                : (DateTime?)null
                    );
            });

            modelBuilder.Entity<ConvertedDateTimeTimestampRecord>(e =>
            {
                e.ToTable("vc_dt_ts_records");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).HasColumnName("id");
                e.Property(x => x.ClosedAt).HasColumnName("closed_at");
                e.Property(x => x.DeletedAt)
                    .HasColumnName("deleted_at_epoch_ms")
                    .HasConversion(
                        v =>
                            v.HasValue
                                ? new DateTimeOffset(
                                    DateTime.SpecifyKind(v.Value, DateTimeKind.Utc)
                                ).ToUnixTimeMilliseconds()
                                : (long?)null,
                        ms =>
                            ms.HasValue
                                ? DateTimeOffset.FromUnixTimeMilliseconds(ms.Value).UtcDateTime
                                : (DateTime?)null
                    );
            });

            modelBuilder.Entity<OutboxEntry>(e =>
            {
                e.ToTable("sd_outbox");
                e.HasKey(x => x.Id);
            });
        }
    }
}
