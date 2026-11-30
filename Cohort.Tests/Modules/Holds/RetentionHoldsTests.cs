using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Holds.Application;
using Cohort.Modules.Holds.Application.Ports;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Holds.Infrastructure;
using Cohort.Modules.Registry.Contracts;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Holds;

[Collection(PostgresCollection.Name)]
public sealed class RetentionHoldsTests(PostgresContainerFixture fixture)
{
    private static readonly Guid _tenantedEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _tenantlessEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _guardedIdentityEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _compositeEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000004"
    );
    private static readonly Guid _tphBaseEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000005"
    );
    private static readonly Guid _tphChildEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000007"
    );
    private static readonly Guid _tphEmptyBaseEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000008"
    );
    private static readonly Guid _tphEmptyChildEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000009"
    );
    private static readonly Guid _tptBaseEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-00000000000a"
    );
    private static readonly Guid _tptChildEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-00000000000b"
    );
    private static readonly Guid _tpcBaseEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-00000000000c"
    );
    private static readonly Guid _tpcEmptyBaseEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-00000000000e"
    );
    private static readonly Guid _splitMainEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-00000000000d"
    );
    private static readonly Guid _partitionedEntityId = Guid.Parse(
        "b3000000-0000-0000-0000-000000000006"
    );
    private static readonly Guid _tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    private static readonly Guid _tenantB = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
    private static readonly DateTimeOffset _baseTime = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task PlaceAsync_rejects_non_null_tenant_in_single_tenant_mode()
    {
        await using var host = await CreateHostAsync(o => o.SingleTenant());
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var act = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, _tenantA, 1),
                    "single-tenant mismatch"
                )
            );

        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PlaceAsync_rejects_non_null_tenant_on_tenantless_entity_in_multi_tenant_mode()
    {
        await using var host = await CreateHostAsync(o => o.MultiTenant("TenantId"));
        host.Context.Set<TenantlessHoldItem>()
            .Add(new TenantlessHoldItem { Id = 1, CreatedAt = _baseTime });
        await host.Context.SaveChangesAsync();

        var act = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantlessEntityId, _tenantA, 1),
                    "tenantless mismatch"
                )
            );

        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PlaceAsync_rejects_null_or_empty_tenant_on_tenanted_entity_in_multi_tenant_mode()
    {
        await using var host = await CreateHostAsync(o => o.MultiTenant("TenantId"));
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var nullTenantAct = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "missing tenant"
                )
            );
        await nullTenantAct.Should().ThrowAsync<ArgumentException>();

        var emptyTenantAct = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, Guid.Empty, 1),
                    "empty tenant"
                )
            );
        await emptyTenantAct.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PlaceAsync_returns_RowNotFound_for_unregistered_entity_wrong_key_arity_null_key_or_wrong_tenant()
    {
        await using var host = await CreateHostAsync(o => o.MultiTenant("TenantId"));
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var unknownEntity = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(Guid.NewGuid(), _tenantA, 1),
                "unknown"
            )
        );
        unknownEntity.Should().Be(PlaceHoldOutcome.RowNotFound);

        var wrongArity = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_tenantedEntityId, _tenantA, 1, 2),
                "wrong arity"
            )
        );
        wrongArity.Should().Be(PlaceHoldOutcome.RowNotFound);

        var nullKey = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_tenantedEntityId, _tenantA, [null!]),
                "null key"
            )
        );
        nullKey.Should().Be(PlaceHoldOutcome.RowNotFound);

        var wrongTenant = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_tenantedEntityId, _tenantB, 1),
                "wrong tenant"
            )
        );
        wrongTenant.Should().Be(PlaceHoldOutcome.RowNotFound);
    }

    [Fact]
    public async Task PlaceAsync_inside_caller_transaction_uses_savepoints_for_commit_and_rollback()
    {
        await using var host = await CreateHostAsync(o => o.SingleTenant());
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        // Prime readiness outside the caller transaction so trigger auto-install does not contend
        // with the caller's open transaction.
        var primeHoldId = Guid.NewGuid();
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    primeHoldId,
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "prime"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // 1. Inside a caller transaction: RowNotFound and HoldIdInUse roll back only their
        //    savepoint, leaving prior caller writes intact, and Placed commits only with the
        //    caller transaction.
        var committedHoldId = Guid.NewGuid();
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            await SeedTenantedItemAsync(host.Context, 2, _tenantA);

            var missingOutcome = await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, null, 999),
                    "missing row in caller tx"
                )
            );
            missingOutcome.Should().Be(PlaceHoldOutcome.RowNotFound);

            var duplicateOutcome = await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    primeHoldId,
                    RetainedRow.ForKey(_tenantedEntityId, null, 2),
                    "duplicate hold_id in caller tx"
                )
            );
            duplicateOutcome.Should().Be(PlaceHoldOutcome.HoldIdInUse);

            var placedOutcome = await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    committedHoldId,
                    RetainedRow.ForKey(_tenantedEntityId, null, 2),
                    "valid hold in caller tx"
                )
            );
            placedOutcome.Should().Be(PlaceHoldOutcome.Placed);

            // Not yet visible from an independent connection before caller commit.
            (await HoldExistsAsync(host.Database.AdminConnectionString, committedHoldId))
                .Should()
                .BeFalse();

            await tx.CommitAsync();
        }

        (await HoldExistsAsync(host.Database.AdminConnectionString, committedHoldId))
            .Should()
            .BeTrue();

        // 2. Rolling back the caller transaction also rolls back a Placed hold from that tx.
        var rolledBackHoldId = Guid.NewGuid();
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            var placedOutcome = await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    rolledBackHoldId,
                    RetainedRow.ForKey(_tenantedEntityId, null, 2),
                    "rolled back caller tx"
                )
            );
            placedOutcome.Should().Be(PlaceHoldOutcome.Placed);

            await tx.RollbackAsync();
        }

        (await HoldExistsAsync(host.Database.AdminConnectionString, rolledBackHoldId))
            .Should()
            .BeFalse();
    }

    [Fact]
    public async Task PlaceAsync_inside_caller_transaction_preserves_caller_lock_timeout_after_Placed()
    {
        await using var host = await CreateHostAsync(o =>
            o.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(1234))
        );
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);
        await SeedTenantedItemAsync(host.Context, 2, _tenantA);

        // Prime readiness outside the caller transaction.
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "prime"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        await using var tx = await host.Context.Database.BeginTransactionAsync();
        var conn = (NpgsqlConnection)host.Context.Database.GetDbConnection();
        var npgsqlTx = (NpgsqlTransaction)tx.GetDbTransaction();

        await using (
            var setCmd = new NpgsqlCommand("SET LOCAL lock_timeout = '7777ms';", conn, npgsqlTx)
        )
        {
            await setCmd.ExecuteNonQueryAsync();
        }

        var outcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_tenantedEntityId, null, 2),
                "preserve caller lock_timeout"
            )
        );
        outcome.Should().Be(PlaceHoldOutcome.Placed);

        await using var readCmd = new NpgsqlCommand(
            "SELECT current_setting('lock_timeout');",
            conn,
            npgsqlTx
        );
        var effectiveLockTimeout = (string)(await readCmd.ExecuteScalarAsync())!;
        effectiveLockTimeout.Should().Be("7777ms");

        await tx.CommitAsync();
    }

    [Fact]
    public async Task PlaceAsync_cancelled_inside_caller_transaction_rolls_back_savepoint_and_leaves_transaction_usable()
    {
        await using var host = await CreateHostAsync(o =>
            o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
        );
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);
        await SeedTenantedItemAsync(host.Context, 2, _tenantA);

        // Prime readiness outside the caller transaction.
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "prime"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var cancelledHoldId = Guid.NewGuid();
        var afterCancelHoldId = Guid.NewGuid();

        await using var blockerConn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await blockerConn.OpenAsync();
        await using var blockerTx = await blockerConn.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                """SELECT 1 FROM public.tenanted_hold_items WHERE "Id" = 2 FOR UPDATE;""",
                blockerConn,
                blockerTx
            )
        )
        {
            await lockCmd.ExecuteScalarAsync();
        }

        await using var callerTx = await host.Context.Database.BeginTransactionAsync();
        await SeedTenantedItemAsync(host.Context, 3, _tenantA);

        using var cts = new CancellationTokenSource();
        var placeTask = host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                cancelledHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 2),
                "cancelled while waiting for row lock"
            ),
            cts.Token
        );

        // Wait until PostgreSQL records the blocked FOR UPDATE lock wait on our database, then
        // cancel the token so cancellation hits inside the savepoint.
        await PgLockWaiter.WaitForBlockedBackendAsync(host.Database.AdminConnectionString);
        await cts.CancelAsync();

        var act = async () => await placeTask;
        await act.Should().ThrowAsync<OperationCanceledException>();

        await blockerTx.RollbackAsync();

        // The caller's transaction must still be usable (not in PostgreSQL 25P02 aborted state)
        // and must preserve the caller's earlier write of item 3.
        var followUpOutcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                afterCancelHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 3),
                "hold after cancelled savepoint"
            )
        );
        followUpOutcome.Should().Be(PlaceHoldOutcome.Placed);

        await callerTx.CommitAsync();

        (await HoldExistsAsync(host.Database.AdminConnectionString, cancelledHoldId))
            .Should()
            .BeFalse();
        (await HoldExistsAsync(host.Database.AdminConnectionString, afterCancelHoldId))
            .Should()
            .BeTrue();
    }

    [Fact]
    public async Task PlaceAsync_locks_with_for_update_without_firing_update_triggers_or_touching_identity_columns()
    {
        await using var host = await CreateHostAsync(o => o.SingleTenant());

        // Add GENERATED ALWAYS AS IDENTITY and a strict BEFORE UPDATE trigger that rejects every
        // UPDATE with P0001.
        await using (var admin = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await admin.OpenAsync();
            await using var ddl = new NpgsqlCommand(
                """
                ALTER TABLE public.guarded_identity_items
                    ALTER COLUMN "Id" DROP IDENTITY IF EXISTS,
                    ALTER COLUMN "Id" ADD GENERATED ALWAYS AS IDENTITY;

                CREATE OR REPLACE FUNCTION public.reject_all_updates()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    RAISE EXCEPTION 'history rewrite rejected' USING ERRCODE = 'P0001';
                END;
                $$;

                CREATE TRIGGER trg_reject_all_updates
                    BEFORE UPDATE ON public.guarded_identity_items
                    FOR EACH ROW
                    EXECUTE FUNCTION public.reject_all_updates();

                INSERT INTO public.guarded_identity_items ("CreatedAt")
                VALUES ('2026-06-15T12:00:00Z');
                """,
                admin
            );
            await ddl.ExecuteNonQueryAsync();
        }

        var holdId = Guid.NewGuid();
        var outcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_guardedIdentityEntityId, null, 1),
                "immutable table hold"
            )
        );

        outcome.Should().Be(PlaceHoldOutcome.Placed);
        (await HoldExistsAsync(host.Database.AdminConnectionString, holdId)).Should().BeTrue();
    }

    [Fact]
    public async Task PlaceAsync_supports_composite_keys_and_value_converters()
    {
        await using var host = await CreateHostAsync(o => o.SingleTenant());
        host.Context.Set<CompositeHoldItem>()
            .Add(
                new CompositeHoldItem
                {
                    PartA = new TypedKey("a|b"),
                    PartB = 2,
                    CreatedAt = _baseTime,
                }
            );
        await host.Context.SaveChangesAsync();

        var holdId = Guid.NewGuid();
        var outcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_compositeEntityId, null, new TypedKey("a|b"), 2),
                "composite key hold"
            )
        );

        outcome.Should().Be(PlaceHoldOutcome.Placed);

        var recordKey = await ReadHoldRecordKeyAsync(host.Database.AdminConnectionString, holdId);
        recordKey.Should().Be("""["a|b", "2"]""");
    }

    [Fact]
    public async Task RemoveAsync_is_idempotent_and_preserves_original_removed_at_timestamp()
    {
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(o => o.SingleTenant(), clock);
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var holdId = Guid.NewGuid();
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdId,
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "idempotent removal"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var firstRemovedAt = _baseTime.AddMinutes(10);
        clock.SetUtcNow(firstRemovedAt);
        await host.Holds.RemoveAsync(holdId);

        var recordedFirst = await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdId);
        recordedFirst.Should().Be(firstRemovedAt);

        clock.SetUtcNow(_baseTime.AddHours(2));
        await host.Holds.RemoveAsync(holdId);

        var recordedSecond = await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdId);
        recordedSecond.Should().Be(firstRemovedAt);

        // Removing an unknown hold_id is a no-op.
        await host.Holds.RemoveAsync(Guid.NewGuid());
    }

    [Fact]
    public async Task RemoveAsync_enforces_multi_tenant_isolation_and_validates_tenant_before_readiness()
    {
        var recordedScopes = new List<RetentionExecutionContext>();
        var recordingScope = new RecordingExecutionScope(recordedScopes);

        await using var host = await CreateHostAsync(
            o => o.MultiTenant("TenantId"),
            extraRegistrations: services =>
                services.AddSingleton<IRetentionExecutionScope>(recordingScope)
        );
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);
        await SeedTenantedItemAsync(host.Context, 2, _tenantB);
        host.Context.Set<TenantlessHoldItem>()
            .Add(new TenantlessHoldItem { Id = 10, CreatedAt = _baseTime });
        await host.Context.SaveChangesAsync();

        var holdA = Guid.NewGuid();
        var holdB = Guid.NewGuid();
        var holdTenantless = Guid.NewGuid();

        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdA,
                    RetainedRow.ForKey(_tenantedEntityId, _tenantA, 1),
                    "tenant A hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdB,
                    RetainedRow.ForKey(_tenantedEntityId, _tenantB, 2),
                    "tenant B hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdTenantless,
                    RetainedRow.ForKey(_tenantlessEntityId, null, 10),
                    "tenantless hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        recordedScopes.Clear();

        // Tenant B cannot remove Tenant A's hold.
        await host.Holds.RemoveAsync(holdA, new TenantContext(_tenantB));
        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdA)).Should().BeNull();
        recordedScopes
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.Tenant(_tenantB));

        recordedScopes.Clear();

        // Tenantless removal (tenant: null) in MultiTenant mode cannot remove Tenant A's hold.
        await host.Holds.RemoveAsync(holdA, tenant: null);
        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdA)).Should().BeNull();
        recordedScopes
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));

        recordedScopes.Clear();

        // Tenantless removal (tenant: null) DOES remove a tenantless hold.
        await host.Holds.RemoveAsync(holdTenantless, tenant: null);
        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdTenantless))
            .Should()
            .NotBeNull();
        recordedScopes
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));

        recordedScopes.Clear();

        // Tenant A CAN remove Tenant A's own hold, leaving Tenant B's hold intact.
        await host.Holds.RemoveAsync(holdA, new TenantContext(_tenantA));
        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdA)).Should().NotBeNull();
        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdB)).Should().BeNull();
        recordedScopes
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.Tenant(_tenantA));

        // Validation runs before readiness / DB calls in both SingleTenant and MultiTenant modes.
        var readiness = new CountingThrowingReadiness();
        var singleService = new RetentionHoldsService(
            readiness,
            new ThrowingHoldStore(),
            new CohortOptionsBuilder().SingleTenant().Build(),
            TimeProvider.System
        );
        var multiService = new RetentionHoldsService(
            readiness,
            new ThrowingHoldStore(),
            new CohortOptionsBuilder().MultiTenant("TenantId").Build(),
            TimeProvider.System
        );

        await FluentActions
            .Awaiting(() => singleService.RemoveAsync(holdA, new TenantContext(_tenantA)))
            .Should()
            .ThrowAsync<ArgumentException>();
        await FluentActions
            .Awaiting(() => multiService.RemoveAsync(holdA, new TenantContext(Guid.Empty)))
            .Should()
            .ThrowAsync<ArgumentException>();
        readiness.CallCount.Should().Be(0);
    }

    [Fact]
    public async Task PlaceAsync_rejects_empty_hold_id_and_blank_reason()
    {
        await using var host = await CreateHostAsync(o => o.SingleTenant());
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var emptyHoldIdAct = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.Empty,
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "valid reason"
                )
            );
        await emptyHoldIdAct.Should().ThrowAsync<ArgumentException>();

        var emptyReasonAct = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    ""
                )
            );
        await emptyReasonAct.Should().ThrowAsync<ArgumentException>();

        var whitespaceReasonAct = () =>
            host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "   \t\r\n "
                )
            );
        await whitespaceReasonAct.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PlaceAsync_supports_tph_dual_marked_hierarchy_with_nearest_retain_isolation_and_ch001()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        var services = new ServiceCollection();
        services.AddDbContext<TphHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddCohort<TphHoldsTestDbContext>(o => o.SingleTenant());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TphHoldsTestDbContext>();
        await context.Database.EnsureCreatedAsync();

        context
            .Set<TphBaseHoldItem>()
            .AddRange(
                new TphBaseHoldItem { Id = 1, CreatedAt = _baseTime },
                new TphChildHoldItem { Id = 2, CreatedAt = _baseTime },
                new TphBaseHoldItem { Id = 3, CreatedAt = _baseTime }
            );
        context
            .Set<TphEmptyChildHoldItem>()
            .Add(new TphEmptyChildHoldItem { Id = 10, CreatedAt = _baseTime });
        await context.SaveChangesAsync();

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        // Placing under the wrong entity id in a dual-marked TPH hierarchy returns RowNotFound.
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tphBaseEntityId, null, 2),
                    "child row under base id"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tphChildEntityId, null, 1),
                    "base row under child id"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        // Abstract [Retain] base whose only concrete subtype also has [Retain] owns 0 values,
        // while the concrete subtype owns row 10.
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tphEmptyBaseEntityId, null, 10),
                    "zero owned discriminators"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tphEmptyChildEntityId, null, 10),
                    "concrete child owns row"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // Placing under the owning entity ids succeeds.
        var baseHoldId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    baseHoldId,
                    RetainedRow.ForKey(_tphBaseEntityId, null, 1),
                    "tph base hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var childHoldId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    childHoldId,
                    RetainedRow.ForKey(_tphChildEntityId, null, 2),
                    "tph child hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        (await HoldExistsAsync(database.AdminConnectionString, baseHoldId)).Should().BeTrue();
        (await HoldExistsAsync(database.AdminConnectionString, childHoldId)).Should().BeTrue();

        // Direct DELETE of held base and child rows raises CH001; unheld row deletes cleanly.
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tph_hold_items WHERE "Id" = 1;"""
        );
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tph_hold_items WHERE "Id" = 2;"""
        );
        await ExecuteSqlAsync(
            database.AdminConnectionString,
            """DELETE FROM public.tph_hold_items WHERE "Id" = 3;"""
        );
    }

    [Fact]
    public async Task PlaceAsync_supports_tpt_dual_marked_hierarchy_with_nearest_retain_isolation_and_ch001()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        var services = new ServiceCollection();
        services.AddDbContext<TptHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddCohort<TptHoldsTestDbContext>(o => o.MultiTenant("TenantId"));

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TptHoldsTestDbContext>();
        await context.Database.EnsureCreatedAsync();

        context
            .Set<TptBaseHoldItem>()
            .AddRange(
                new TptBaseHoldItem
                {
                    Id = 1,
                    TenantId = _tenantA,
                    CreatedAt = _baseTime,
                },
                new TptChildHoldItem
                {
                    Id = 2,
                    TenantId = _tenantA,
                    CreatedAt = _baseTime,
                    Extra = "child",
                },
                new TptBaseHoldItem
                {
                    Id = 3,
                    TenantId = _tenantA,
                    CreatedAt = _baseTime,
                }
            );
        await context.SaveChangesAsync();

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        // Wrong entity id returns RowNotFound (including NOT EXISTS exclusion for base over child).
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tptBaseEntityId, _tenantA, 2),
                    "child row under base id"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tptChildEntityId, _tenantA, 1),
                    "base row under child id"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        // Wrong tenant on ancestor table returns RowNotFound.
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tptChildEntityId, _tenantB, 2),
                    "wrong ancestor tenant"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        // Correct entity ids and tenants place holds cleanly.
        var baseHoldId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    baseHoldId,
                    RetainedRow.ForKey(_tptBaseEntityId, _tenantA, 1),
                    "tpt base hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var childHoldId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    childHoldId,
                    RetainedRow.ForKey(_tptChildEntityId, _tenantA, 2),
                    "tpt child hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        (await HoldExistsAsync(database.AdminConnectionString, baseHoldId)).Should().BeTrue();
        (await HoldExistsAsync(database.AdminConnectionString, childHoldId)).Should().BeTrue();

        // Direct DELETE of held child row from EITHER base or subtype table raises CH001.
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tpt_base_hold_items WHERE "Id" = 2;"""
        );
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tpt_child_hold_items WHERE "Id" = 2;"""
        );

        // Direct DELETE of held base row raises CH001; unheld base row deletes cleanly.
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tpt_base_hold_items WHERE "Id" = 1;"""
        );
        await ExecuteSqlAsync(
            database.AdminConnectionString,
            """DELETE FROM public.tpt_base_hold_items WHERE "Id" = 3;"""
        );
    }

    [Fact]
    public async Task PlaceAsync_supports_tpc_abstract_base_across_concrete_tables_and_ch001()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        var services = new ServiceCollection();
        services.AddDbContext<TpcHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddCohort<TpcHoldsTestDbContext>(o => o.SingleTenant());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TpcHoldsTestDbContext>();
        await context.Database.EnsureCreatedAsync();

        context
            .Set<TpcAlphaHoldItem>()
            .AddRange(
                new TpcAlphaHoldItem { Id = 1, CreatedAt = _baseTime },
                new TpcAlphaHoldItem { Id = 3, CreatedAt = _baseTime }
            );
        context.Set<TpcBetaHoldItem>().Add(new TpcBetaHoldItem { Id = 2, CreatedAt = _baseTime });
        await context.SaveChangesAsync();

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        var alphaHoldId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    alphaHoldId,
                    RetainedRow.ForKey(_tpcBaseEntityId, null, 1),
                    "tpc alpha hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var betaHoldId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    betaHoldId,
                    RetainedRow.ForKey(_tpcBaseEntityId, null, 2),
                    "tpc beta hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tpcBaseEntityId, null, 999),
                    "absent from all concrete tables"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.RowNotFound);

        (await HoldExistsAsync(database.AdminConnectionString, alphaHoldId)).Should().BeTrue();
        (await HoldExistsAsync(database.AdminConnectionString, betaHoldId)).Should().BeTrue();

        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tpc_alpha_hold_items WHERE "Id" = 1;"""
        );
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.tpc_beta_hold_items WHERE "Id" = 2;"""
        );
        await ExecuteSqlAsync(
            database.AdminConnectionString,
            """DELETE FROM public.tpc_alpha_hold_items WHERE "Id" = 3;"""
        );
    }

    [Fact]
    public async Task PlaceAsync_supports_table_splitting_and_ch001()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        var services = new ServiceCollection();
        services.AddDbContext<TableSplittingHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddCohort<TableSplittingHoldsTestDbContext>(o => o.SingleTenant());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TableSplittingHoldsTestDbContext>();
        await context.Database.EnsureCreatedAsync();

        context
            .Set<SplitMainHoldItem>()
            .AddRange(
                new SplitMainHoldItem
                {
                    Id = 1,
                    CreatedAt = _baseTime,
                    Detail = new SplitDetailHoldItem { Id = 1, Notes = "held" },
                },
                new SplitMainHoldItem
                {
                    Id = 2,
                    CreatedAt = _baseTime,
                    Detail = new SplitDetailHoldItem { Id = 2, Notes = "unheld" },
                }
            );
        await context.SaveChangesAsync();

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        var holdId = Guid.NewGuid();
        (
            await holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdId,
                    RetainedRow.ForKey(_splitMainEntityId, null, 1),
                    "table splitting hold"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        (await HoldExistsAsync(database.AdminConnectionString, holdId)).Should().BeTrue();

        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.split_hold_items WHERE "Id" = 1;"""
        );
        await ExecuteSqlAsync(
            database.AdminConnectionString,
            """DELETE FROM public.split_hold_items WHERE "Id" = 2;"""
        );
    }

    [Fact]
    public async Task PlaceAsync_supports_partitioned_table_and_blocks_delete_and_truncate_with_ch001()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        var services = new ServiceCollection();
        services.AddDbContext<PartitionedHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddCohort<PartitionedHoldsTestDbContext>(o => o.SingleTenant());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<PartitionedHoldsTestDbContext>();
        await context.Database.EnsureCreatedAsync();

        // Replace the regular table created by EnsureCreated with a declaratively partitioned
        // table owned by the migrator role so readiness can install triggers on it.
        await ExecuteSqlAsync(
            database.MigratorConnectionString,
            """
            DROP TABLE public.partitioned_hold_items;
            CREATE TABLE public.partitioned_hold_items (
                "Id" integer NOT NULL,
                "CreatedAt" timestamptz NOT NULL,
                PRIMARY KEY ("Id", "CreatedAt")
            ) PARTITION BY RANGE ("CreatedAt");

            CREATE TABLE public.partitioned_hold_items_2026
                PARTITION OF public.partitioned_hold_items
                FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z');

            INSERT INTO public.partitioned_hold_items ("Id", "CreatedAt")
            VALUES (1, '2026-06-15T12:00:00Z'),
                   (2, '2026-06-15T12:00:00Z');
            """
        );

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        var holdId = Guid.NewGuid();
        var outcome = await holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_partitionedEntityId, null, 1, _baseTime),
                "partitioned hold"
            )
        );

        outcome.Should().Be(PlaceHoldOutcome.Placed);
        (await HoldExistsAsync(database.AdminConnectionString, holdId)).Should().BeTrue();

        // Direct DELETE (via parent or leaf) and TRUNCATE (via parent or leaf) raise CH001.
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.partitioned_hold_items WHERE "Id" = 1;"""
        );
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            """DELETE FROM public.partitioned_hold_items_2026 WHERE "Id" = 1;"""
        );
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            "TRUNCATE public.partitioned_hold_items;"
        );
        await AssertSqlBlockedWithCh001Async(
            database.AdminConnectionString,
            "TRUNCATE public.partitioned_hold_items_2026;"
        );

        // Unheld row in the same leaf partition deletes cleanly.
        await ExecuteSqlAsync(
            database.AdminConnectionString,
            """DELETE FROM public.partitioned_hold_items WHERE "Id" = 2;"""
        );
    }

    [Fact]
    public async Task PlaceAsync_validates_tenant_compatibility_before_empty_tpc_physical_tables_short_circuit()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        // 1. Multi-tenant host: abstract TPC base whose concrete subtypes all declare their own
        //    [Retain] has PhysicalTables.Count == 0, yet null/empty TenantId must throw
        //    ArgumentException instead of returning RowNotFound.
        var multiTenantServices = new ServiceCollection();
        multiTenantServices.AddDbContext<TpcEmptyHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        multiTenantServices.AddCohort<TpcEmptyHoldsTestDbContext>(o => o.MultiTenant("TenantId"));

        await using (var provider = multiTenantServices.BuildServiceProvider())
        await using (var scope = provider.CreateAsyncScope())
        {
            var context = scope.ServiceProvider.GetRequiredService<TpcEmptyHoldsTestDbContext>();
            await context.Database.EnsureCreatedAsync();

            var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

            var nullTenantAct = () =>
                holds.PlaceAsync(
                    new PlaceHoldRequest(
                        Guid.NewGuid(),
                        RetainedRow.ForKey(_tpcEmptyBaseEntityId, null, 1),
                        "null tenant on empty TPC base"
                    )
                );
            await nullTenantAct.Should().ThrowAsync<ArgumentException>();

            var emptyTenantAct = () =>
                holds.PlaceAsync(
                    new PlaceHoldRequest(
                        Guid.NewGuid(),
                        RetainedRow.ForKey(_tpcEmptyBaseEntityId, Guid.Empty, 1),
                        "empty tenant on empty TPC base"
                    )
                );
            await emptyTenantAct.Should().ThrowAsync<ArgumentException>();

            var validTenantOutcome = await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(_tpcEmptyBaseEntityId, _tenantA, 1),
                    "valid tenant on empty TPC base"
                )
            );
            validTenantOutcome.Should().Be(PlaceHoldOutcome.RowNotFound);
        }

        // 2. Single-tenant host: non-null TenantId on the same empty abstract TPC base must throw
        //    ArgumentException instead of returning RowNotFound.
        var singleTenantServices = new ServiceCollection();
        singleTenantServices.AddDbContext<TpcEmptyHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        singleTenantServices.AddCohort<TpcEmptyHoldsTestDbContext>(o => o.SingleTenant());

        await using (var provider = singleTenantServices.BuildServiceProvider())
        await using (var scope = provider.CreateAsyncScope())
        {
            var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

            var nonNullTenantAct = () =>
                holds.PlaceAsync(
                    new PlaceHoldRequest(
                        Guid.NewGuid(),
                        RetainedRow.ForKey(_tpcEmptyBaseEntityId, _tenantA, 1),
                        "non-null tenant in single-tenant mode on empty TPC base"
                    )
                );
            await nonNullTenantAct.Should().ThrowAsync<ArgumentException>();
        }
    }

    [Fact]
    public async Task PlaceAsync_locks_tpt_owning_and_ancestor_tables_in_child_to_root_order_and_serialises_with_purge_sweep()
    {
        var database = await fixture.CreateDatabaseAsync();
        await using var _ = database;

        var services = new ServiceCollection();
        services.AddDbContext<TptHoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddSingleton<IRetentionRuleProvider>(
            new FixedRuleProvider(
                new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
            )
        );
        services.AddCohort<TptHoldsTestDbContext>(o =>
            o.MultiTenant("TenantId").LockTimeout(TimeSpan.FromSeconds(10))
        );

        await using var provider = services.BuildServiceProvider();
        await using (var setupScope = provider.CreateAsyncScope())
        {
            var context = setupScope.ServiceProvider.GetRequiredService<TptHoldsTestDbContext>();
            await context.Database.EnsureCreatedAsync();

            context
                .Set<TptBaseHoldItem>()
                .AddRange(
                    new TptChildHoldItem
                    {
                        Id = 1,
                        TenantId = _tenantA,
                        CreatedAt = _baseTime,
                        Extra = "prime",
                    },
                    new TptChildHoldItem
                    {
                        Id = 2,
                        TenantId = _tenantA,
                        CreatedAt = _baseTime,
                        Extra = "child-lock-first",
                    },
                    new TptChildHoldItem
                    {
                        Id = 4,
                        TenantId = _tenantA,
                        CreatedAt = _baseTime,
                        Extra = "ancestor-lock",
                    },
                    new TptChildHoldItem
                    {
                        Id = 5,
                        TenantId = _tenantA,
                        CreatedAt = _baseTime.AddDays(-60),
                        Extra = "concurrent-sweep-target",
                    }
                );
            await context.SaveChangesAsync();

            // Prime readiness so trigger auto-install completes before row-lock probes.
            var holds = setupScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
            (
                await holds.PlaceAsync(
                    new PlaceHoldRequest(
                        Guid.NewGuid(),
                        RetainedRow.ForKey(_tptChildEntityId, _tenantA, 1),
                        "prime"
                    )
                )
            )
                .Should()
                .Be(PlaceHoldOutcome.Placed);
        }

        // 1. Holding a FOR UPDATE lock on the child table blocks PlaceAsync BEFORE it locks the
        //    ancestor table, and the blocked SQL carries child-to-root FOR UPDATE OF t, a0.
        await using (var blockerConn = new NpgsqlConnection(database.AdminConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await using (
                var lockCmd = new NpgsqlCommand(
                    """SELECT 1 FROM public.tpt_child_hold_items WHERE "Id" = 2 FOR UPDATE;""",
                    blockerConn,
                    blockerTx
                )
            )
            {
                await lockCmd.ExecuteScalarAsync();
            }

            var childFirstHoldId = Guid.NewGuid();
            var placeTask = Task.Run(async () =>
            {
                await using var scope = provider.CreateAsyncScope();
                var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                return await holds.PlaceAsync(
                    new PlaceHoldRequest(
                        childFirstHoldId,
                        RetainedRow.ForKey(_tptChildEntityId, _tenantA, 2),
                        "blocked on child table first"
                    )
                );
            });

            var blockedSql = await PgLockWaiter.WaitForBlockedQueryAsync(
                database.AdminConnectionString
            );
            blockedSql.Should().Contain("FOR UPDATE OF t, a0");
            placeTask.IsCompleted.Should().BeFalse();

            // Because PlaceAsync acquires t (child) before a0 (ancestor), the ancestor row is not
            // yet locked while PlaceAsync waits on the child row.
            await using (var probeConn = new NpgsqlConnection(database.AdminConnectionString))
            {
                await probeConn.OpenAsync();
                await using var probeTx = await probeConn.BeginTransactionAsync();
                await using var probeCmd = new NpgsqlCommand(
                    """SELECT 1 FROM public.tpt_base_hold_items WHERE "Id" = 2 FOR UPDATE NOWAIT;""",
                    probeConn,
                    probeTx
                );
                (await probeCmd.ExecuteScalarAsync()).Should().Be(1);
                await probeTx.RollbackAsync();
            }

            await blockerTx.RollbackAsync();
            (await placeTask).Should().Be(PlaceHoldOutcome.Placed);
            (await HoldExistsAsync(database.AdminConnectionString, childFirstHoldId))
                .Should()
                .BeTrue();
        }

        // 2. Holding a FOR UPDATE lock on ONLY the ancestor table also blocks PlaceAsync, proving
        //    the ancestor table (a0) is included in FOR UPDATE OF.
        await using (var blockerConn = new NpgsqlConnection(database.AdminConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await using (
                var lockCmd = new NpgsqlCommand(
                    """SELECT 1 FROM public.tpt_base_hold_items WHERE "Id" = 4 FOR UPDATE;""",
                    blockerConn,
                    blockerTx
                )
            )
            {
                await lockCmd.ExecuteScalarAsync();
            }

            var ancestorLockHoldId = Guid.NewGuid();
            var placeTask = Task.Run(async () =>
            {
                await using var scope = provider.CreateAsyncScope();
                var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                return await holds.PlaceAsync(
                    new PlaceHoldRequest(
                        ancestorLockHoldId,
                        RetainedRow.ForKey(_tptChildEntityId, _tenantA, 4),
                        "blocked on ancestor table"
                    )
                );
            });

            await PgLockWaiter.WaitForBlockedBackendAsync(database.AdminConnectionString);
            placeTask.IsCompleted.Should().BeFalse();

            await blockerTx.RollbackAsync();
            (await placeTask).Should().Be(PlaceHoldOutcome.Placed);
            (await HoldExistsAsync(database.AdminConnectionString, ancestorLockHoldId))
                .Should()
                .BeTrue();
        }

        // 3. Concurrent PlaceAsync and Purge sweep targeting due TPT child row 5 serialise
        //    deadlock-free and leave a consistent durable outcome. Install a test-only RLS
        //    advisory-lock gate on public.tpt_child_hold_items so sweepTask pauses at Statement 1
        //    (FOR UPDATE OF t, a0 SKIP LOCKED) while placeTask waits on the row lock on Id = 5;
        //    rolling back gateTx then releases both tasks in PostgreSQL simultaneously.
        const long sweepGateAdvisoryLockKey = 88776655;
        var sweepGateKeyLiteral = sweepGateAdvisoryLockKey.ToString(CultureInfo.InvariantCulture);
        await ExecuteSqlAsync(
            database.AdminConnectionString,
            $"""
            CREATE OR REPLACE FUNCTION public.tpt_sweep_gate()
            RETURNS boolean
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF current_query() LIKE '%FOR UPDATE OF t, a0 SKIP LOCKED%'
                   AND COALESCE(current_setting('cohort_test.tpt_sweep_gated', true), '') <> '1' THEN
                    PERFORM set_config('cohort_test.tpt_sweep_gated', '1', true);
                    PERFORM pg_advisory_lock_shared({sweepGateKeyLiteral});
                    PERFORM pg_advisory_unlock_shared({sweepGateKeyLiteral});
                END IF;
                RETURN true;
            END;
            $$;

            ALTER TABLE public.tpt_child_hold_items ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.tpt_child_hold_items FORCE ROW LEVEL SECURITY;
            CREATE POLICY tpt_sweep_gate_all ON public.tpt_child_hold_items
                FOR ALL USING (true) WITH CHECK (true);
            CREATE POLICY tpt_sweep_gate_select ON public.tpt_child_hold_items
                AS RESTRICTIVE FOR SELECT USING (public.tpt_sweep_gate());
            """
        );

        var concurrentHoldId = Guid.NewGuid();
        PlaceHoldOutcome concurrentPlaceOutcome;
        RetentionSweepResult sweepResult;

        await using (var gateConn = new NpgsqlConnection(database.AdminConnectionString))
        {
            await gateConn.OpenAsync();
            await using var gateTx = await gateConn.BeginTransactionAsync();
            await using (
                var gateCmd = new NpgsqlCommand(
                    $"""
                    SELECT 1 FROM public.tpt_child_hold_items WHERE "Id" = 5 FOR UPDATE;
                    SELECT pg_advisory_xact_lock({sweepGateKeyLiteral});
                    """,
                    gateConn,
                    gateTx
                )
            )
            {
                await gateCmd.ExecuteNonQueryAsync();
            }

            var placeTask = Task.Run(async () =>
            {
                await using var scope = provider.CreateAsyncScope();
                var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                return await holds.PlaceAsync(
                    new PlaceHoldRequest(
                        concurrentHoldId,
                        RetainedRow.ForKey(_tptChildEntityId, _tenantA, 5),
                        "concurrent with purge sweep"
                    )
                );
            });

            await PgLockWaiter.WaitForBlockedBackendAsync(database.AdminConnectionString);

            var sweepTask = Task.Run(async () =>
            {
                await using var scope = provider.CreateAsyncScope();
                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                return await sweep.ExecuteAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(_tenantA), _baseTime)
                );
            });

            await PgLockWaiter.WaitForAdvisoryLockWaiterAsync(
                database.AdminConnectionString,
                sweepGateAdvisoryLockKey
            );
            placeTask.IsCompleted.Should().BeFalse();
            sweepTask.IsCompleted.Should().BeFalse();

            await gateTx.RollbackAsync();

            concurrentPlaceOutcome = await placeTask;
            sweepResult = await sweepTask;
        }

        sweepResult.EntityFailures.Should().BeEmpty();
        var childCount = sweepResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TptChildHoldItem))
            .Subject;
        (childCount.Affected + childCount.HeldCount + childCount.SkippedCount).Should().Be(1);

        var baseExists = await RowExistsAsync(
            database.AdminConnectionString,
            """SELECT EXISTS (SELECT 1 FROM public.tpt_base_hold_items WHERE "Id" = 5);"""
        );
        var childExists = await RowExistsAsync(
            database.AdminConnectionString,
            """SELECT EXISTS (SELECT 1 FROM public.tpt_child_hold_items WHERE "Id" = 5);"""
        );
        var holdExists = await HoldExistsAsync(database.AdminConnectionString, concurrentHoldId);

        if (concurrentPlaceOutcome == PlaceHoldOutcome.Placed)
        {
            childCount.Affected.Should().Be(0);
            holdExists.Should().BeTrue();
            baseExists.Should().BeTrue();
            childExists.Should().BeTrue();
        }
        else
        {
            concurrentPlaceOutcome.Should().Be(PlaceHoldOutcome.RowNotFound);
            childCount.Affected.Should().Be(1);
            childCount.HeldCount.Should().Be(0);
            holdExists.Should().BeFalse();
            baseExists.Should().BeFalse();
            childExists.Should().BeFalse();
        }
    }

    [Fact]
    public async Task PlaceAsync_acquires_for_update_row_lock_across_tph_tpc_table_splitting_and_partitioned_tables()
    {
        // 1. TPH
        {
            var database = await fixture.CreateDatabaseAsync();
            await using var _ = database;

            var services = new ServiceCollection();
            services.AddDbContext<TphHoldsTestDbContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<TphHoldsTestDbContext>(o =>
                o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
            );

            await using var provider = services.BuildServiceProvider();
            await using (var setupScope = provider.CreateAsyncScope())
            {
                var context =
                    setupScope.ServiceProvider.GetRequiredService<TphHoldsTestDbContext>();
                await context.Database.EnsureCreatedAsync();
                context
                    .Set<TphBaseHoldItem>()
                    .AddRange(
                        new TphBaseHoldItem { Id = 1, CreatedAt = _baseTime },
                        new TphChildHoldItem { Id = 2, CreatedAt = _baseTime }
                    );
                await context.SaveChangesAsync();

                var holds = setupScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                (
                    await holds.PlaceAsync(
                        new PlaceHoldRequest(
                            Guid.NewGuid(),
                            RetainedRow.ForKey(_tphBaseEntityId, null, 1),
                            "prime"
                        )
                    )
                )
                    .Should()
                    .Be(PlaceHoldOutcome.Placed);
            }

            await AssertPlaceBlocksBehindRowLockAsync(
                database.AdminConnectionString,
                """SELECT 1 FROM public.tph_hold_items WHERE "Id" = 2 FOR UPDATE;""",
                provider,
                RetainedRow.ForKey(_tphChildEntityId, null, 2),
                "tph row lock contention"
            );
        }

        // 2. TPC
        {
            var database = await fixture.CreateDatabaseAsync();
            await using var _ = database;

            var services = new ServiceCollection();
            services.AddDbContext<TpcHoldsTestDbContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<TpcHoldsTestDbContext>(o =>
                o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
            );

            await using var provider = services.BuildServiceProvider();
            await using (var setupScope = provider.CreateAsyncScope())
            {
                var context =
                    setupScope.ServiceProvider.GetRequiredService<TpcHoldsTestDbContext>();
                await context.Database.EnsureCreatedAsync();
                context
                    .Set<TpcAlphaHoldItem>()
                    .Add(new TpcAlphaHoldItem { Id = 1, CreatedAt = _baseTime });
                context
                    .Set<TpcBetaHoldItem>()
                    .Add(new TpcBetaHoldItem { Id = 2, CreatedAt = _baseTime });
                await context.SaveChangesAsync();

                var holds = setupScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                (
                    await holds.PlaceAsync(
                        new PlaceHoldRequest(
                            Guid.NewGuid(),
                            RetainedRow.ForKey(_tpcBaseEntityId, null, 1),
                            "prime"
                        )
                    )
                )
                    .Should()
                    .Be(PlaceHoldOutcome.Placed);
            }

            await AssertPlaceBlocksBehindRowLockAsync(
                database.AdminConnectionString,
                """SELECT 1 FROM public.tpc_beta_hold_items WHERE "Id" = 2 FOR UPDATE;""",
                provider,
                RetainedRow.ForKey(_tpcBaseEntityId, null, 2),
                "tpc row lock contention"
            );
        }

        // 3. TableSplitting
        {
            var database = await fixture.CreateDatabaseAsync();
            await using var _ = database;

            var services = new ServiceCollection();
            services.AddDbContext<TableSplittingHoldsTestDbContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<TableSplittingHoldsTestDbContext>(o =>
                o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
            );

            await using var provider = services.BuildServiceProvider();
            await using (var setupScope = provider.CreateAsyncScope())
            {
                var context =
                    setupScope.ServiceProvider.GetRequiredService<TableSplittingHoldsTestDbContext>();
                await context.Database.EnsureCreatedAsync();
                context
                    .Set<SplitMainHoldItem>()
                    .AddRange(
                        new SplitMainHoldItem
                        {
                            Id = 1,
                            CreatedAt = _baseTime,
                            Detail = new SplitDetailHoldItem { Id = 1, Notes = "prime" },
                        },
                        new SplitMainHoldItem
                        {
                            Id = 2,
                            CreatedAt = _baseTime,
                            Detail = new SplitDetailHoldItem { Id = 2, Notes = "locked" },
                        }
                    );
                await context.SaveChangesAsync();

                var holds = setupScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                (
                    await holds.PlaceAsync(
                        new PlaceHoldRequest(
                            Guid.NewGuid(),
                            RetainedRow.ForKey(_splitMainEntityId, null, 1),
                            "prime"
                        )
                    )
                )
                    .Should()
                    .Be(PlaceHoldOutcome.Placed);
            }

            await AssertPlaceBlocksBehindRowLockAsync(
                database.AdminConnectionString,
                """SELECT 1 FROM public.split_hold_items WHERE "Id" = 2 FOR UPDATE;""",
                provider,
                RetainedRow.ForKey(_splitMainEntityId, null, 2),
                "table splitting row lock contention"
            );
        }

        // 4. Partitioned table
        {
            var database = await fixture.CreateDatabaseAsync();
            await using var _ = database;

            var services = new ServiceCollection();
            services.AddDbContext<PartitionedHoldsTestDbContext>(options =>
                options.UseNpgsql(database.MigratorConnectionString)
            );
            services.AddCohort<PartitionedHoldsTestDbContext>(o =>
                o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
            );

            await using var provider = services.BuildServiceProvider();
            await using (var setupScope = provider.CreateAsyncScope())
            {
                var context =
                    setupScope.ServiceProvider.GetRequiredService<PartitionedHoldsTestDbContext>();
                await context.Database.EnsureCreatedAsync();

                await ExecuteSqlAsync(
                    database.MigratorConnectionString,
                    """
                    DROP TABLE public.partitioned_hold_items;
                    CREATE TABLE public.partitioned_hold_items (
                        "Id" integer NOT NULL,
                        "CreatedAt" timestamptz NOT NULL,
                        PRIMARY KEY ("Id", "CreatedAt")
                    ) PARTITION BY RANGE ("CreatedAt");

                    CREATE TABLE public.partitioned_hold_items_2026
                        PARTITION OF public.partitioned_hold_items
                        FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z');

                    INSERT INTO public.partitioned_hold_items ("Id", "CreatedAt")
                    VALUES (1, '2026-06-15T12:00:00Z'),
                           (2, '2026-06-15T12:00:00Z');
                    """
                );

                var holds = setupScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
                (
                    await holds.PlaceAsync(
                        new PlaceHoldRequest(
                            Guid.NewGuid(),
                            RetainedRow.ForKey(_partitionedEntityId, null, 1, _baseTime),
                            "prime"
                        )
                    )
                )
                    .Should()
                    .Be(PlaceHoldOutcome.Placed);
            }

            await AssertPlaceBlocksBehindRowLockAsync(
                database.AdminConnectionString,
                """SELECT 1 FROM public.partitioned_hold_items_2026 WHERE "Id" = 2 FOR UPDATE;""",
                provider,
                RetainedRow.ForKey(_partitionedEntityId, null, 2, _baseTime),
                "partitioned row lock contention"
            );
        }
    }

    [Fact]
    public async Task RemoveAsync_enlists_in_caller_transaction_and_restores_lock_timeout()
    {
        await using var host = await CreateHostAsync(o =>
            o.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(1234))
        );
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var holdId = Guid.NewGuid();
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(
                    holdId,
                    RetainedRow.ForKey(_tenantedEntityId, null, 1),
                    "remove in caller tx"
                )
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // 1. Rollback leaves the hold active and preserves the caller's lock_timeout.
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            var conn = (NpgsqlConnection)host.Context.Database.GetDbConnection();
            var npgsqlTx = (NpgsqlTransaction)tx.GetDbTransaction();

            await using (
                var setCmd = new NpgsqlCommand("SET LOCAL lock_timeout = '7777ms';", conn, npgsqlTx)
            )
            {
                await setCmd.ExecuteNonQueryAsync();
            }

            await host.Holds.RemoveAsync(holdId);

            await using (
                var readCmd = new NpgsqlCommand(
                    "SELECT current_setting('lock_timeout');",
                    conn,
                    npgsqlTx
                )
            )
            {
                ((string)(await readCmd.ExecuteScalarAsync())!).Should().Be("7777ms");
            }

            // Removal is not visible outside the uncommitted caller transaction.
            (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdId))
                .Should()
                .BeNull();

            await tx.RollbackAsync();
        }

        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdId)).Should().BeNull();

        // 2. Commit persists the removal and preserves the caller's lock_timeout.
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            var conn = (NpgsqlConnection)host.Context.Database.GetDbConnection();
            var npgsqlTx = (NpgsqlTransaction)tx.GetDbTransaction();

            await using (
                var setCmd = new NpgsqlCommand("SET LOCAL lock_timeout = '6666ms';", conn, npgsqlTx)
            )
            {
                await setCmd.ExecuteNonQueryAsync();
            }

            await host.Holds.RemoveAsync(holdId);

            await using (
                var readCmd = new NpgsqlCommand(
                    "SELECT current_setting('lock_timeout');",
                    conn,
                    npgsqlTx
                )
            )
            {
                ((string)(await readCmd.ExecuteScalarAsync())!).Should().Be("6666ms");
            }

            await tx.CommitAsync();
        }

        (await ReadRemovedAtAsync(host.Database.AdminConnectionString, holdId))
            .Should()
            .NotBeNull();
    }

    [Fact]
    public async Task HoldSqlContract_builds_active_hold_predicates_and_matches_active_only_in_postgres()
    {
        var contract = new HoldSqlContract();

        contract.QualifiedHoldsTable("public").Should().Be("\"public\".\"retention_holds\"");
        contract
            .QualifiedHoldsTable("cohort_meta")
            .Should()
            .Be("\"cohort_meta\".\"retention_holds\"");

        var expectedExistsSql =
            "EXISTS (SELECT 1 FROM \"public\".\"retention_holds\" h WHERE h.entity_id = @entityId AND h.record_key = k.record_key AND h.removed_at IS NULL AND (h.expires_at IS NULL OR h.expires_at > LEAST(@asOf, clock_timestamp())))";

        var existsSql = contract.ActiveHoldExistsPredicate(
            "public",
            "entityId",
            "k.record_key",
            "asOf"
        );
        existsSql.Should().Be(expectedExistsSql);

        contract
            .ActiveHoldExistsPredicate("public", "@entityId", "k.record_key", "@asOf")
            .Should()
            .Be(expectedExistsSql);

        // Verify predicate semantics against real PostgreSQL for active, expiring-at-asOf,
        // future-expiring, future-asOf (clock_timestamp() bound), and removed holds.
        await using var host = await CreateHostAsync(o => o.SingleTenant());
        var resolvedContract = host.Services.GetRequiredService<IHoldSqlContract>();
        var resolvedExistsSql = resolvedContract.ActiveHoldExistsPredicate(
            "public",
            "entityId",
            "k.record_key",
            "asOf"
        );
        resolvedExistsSql.Should().Be(expectedExistsSql);

        await SeedTenantedItemAsync(host.Context, 1, _tenantA);
        await SeedTenantedItemAsync(host.Context, 2, _tenantA);
        await SeedTenantedItemAsync(host.Context, 3, _tenantA);
        await SeedTenantedItemAsync(host.Context, 4, _tenantA);
        await SeedTenantedItemAsync(host.Context, 5, _tenantA);

        var pastAsOf = DateTimeOffset.UtcNow.AddDays(-10);
        var activeHoldId = Guid.NewGuid();
        var futureExpiryHoldId = Guid.NewGuid();
        var expiredAtAsOfHoldId = Guid.NewGuid();
        var removedHoldId = Guid.NewGuid();
        var wallClockFutureHoldId = Guid.NewGuid();

        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                activeHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 1),
                "active"
            )
        );
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                futureExpiryHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 2),
                "future relative to pastAsOf",
                pastAsOf.AddMinutes(5)
            )
        );
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                expiredAtAsOfHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 3),
                "expired at boundary",
                pastAsOf
            )
        );
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                removedHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 4),
                "removed"
            )
        );
        await host.Holds.RemoveAsync(removedHoldId);
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                wallClockFutureHoldId,
                RetainedRow.ForKey(_tenantedEntityId, null, 5),
                "expires after clock_timestamp() but before future asOf",
                DateTimeOffset.UtcNow.AddDays(1)
            )
        );

        await using var conn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await conn.OpenAsync();

        // Historical asOf: LEAST(@asOf, clock_timestamp()) == pastAsOf.
        await using (
            var cmd = new NpgsqlCommand(
                $"""
                SELECT k.record_key
                FROM (VALUES ('1'), ('2'), ('3'), ('4'), ('5')) AS k(record_key)
                WHERE {resolvedExistsSql}
                ORDER BY k.record_key;
                """,
                conn
            )
        )
        {
            cmd.Parameters.AddWithValue("entityId", _tenantedEntityId);
            cmd.Parameters.AddWithValue("asOf", pastAsOf);

            var matchedKeys = new List<string>();
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                matchedKeys.Add(reader.GetString(0));
            }

            matchedKeys.Should().Equal("1", "2", "5");
        }

        // Future asOf (beyond row 5's expiry): LEAST(@asOf, clock_timestamp()) ==
        // clock_timestamp(), so row 5 (expiring in +1 day) still matches as actively held.
        await using (
            var futureCmd = new NpgsqlCommand(
                $"""
                SELECT k.record_key
                FROM (VALUES ('1'), ('2'), ('3'), ('4'), ('5')) AS k(record_key)
                WHERE {resolvedExistsSql}
                ORDER BY k.record_key;
                """,
                conn
            )
        )
        {
            futureCmd.Parameters.AddWithValue("entityId", _tenantedEntityId);
            futureCmd.Parameters.AddWithValue("asOf", DateTimeOffset.UtcNow.AddDays(30));

            var futureMatchedKeys = new List<string>();
            await using var reader = await futureCmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                futureMatchedKeys.Add(reader.GetString(0));
            }

            futureMatchedKeys.Should().Equal("1", "5");
        }
    }

    [Fact]
    public async Task ListActiveAsync_in_single_tenant_mode_returns_active_holds_empty_when_none_rejects_tenant_and_uses_tenantless_scope()
    {
        var recordedContexts = new List<RetentionExecutionContext>();
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(
            o => o.SingleTenant(),
            timeProvider: clock,
            extraRegistrations: s =>
                s.AddScoped<IRetentionExecutionScope>(_ => new RecordingExecutionScope(
                    recordedContexts
                ))
        );
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var row = RetainedRow.ForKey(_tenantedEntityId, null, 1);

        var empty = await host.Holds.ListActiveAsync(row);
        empty.Should().BeEmpty();

        var holdId = Guid.NewGuid();
        var expiresAt = _baseTime.AddDays(7);
        (
            await host.Holds.PlaceAsync(
                new PlaceHoldRequest(holdId, row, "litigation hold", expiresAt)
            )
        )
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        recordedContexts.Clear();
        var active = await host.Holds.ListActiveAsync(row);
        active.Should().ContainSingle();
        active[0]
            .Should()
            .Be(new RetentionHold(holdId, row, "litigation hold", _baseTime, expiresAt));
        recordedContexts
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));

        var wrongTenantAct = () =>
            host.Holds.ListActiveAsync(RetainedRow.ForKey(_tenantedEntityId, _tenantA, 1));
        await wrongTenantAct.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task ListActiveAsync_in_multi_tenant_mode_enforces_tenant_isolation_validates_tenant_and_uses_tenant_scope()
    {
        var recordedContexts = new List<RetentionExecutionContext>();
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(
            o => o.MultiTenant("TenantId"),
            timeProvider: clock,
            extraRegistrations: s =>
                s.AddScoped<IRetentionExecutionScope>(_ => new RecordingExecutionScope(
                    recordedContexts
                ))
        );
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);
        await SeedTenantedItemAsync(host.Context, 2, _tenantB);

        var rowA = RetainedRow.ForKey(_tenantedEntityId, _tenantA, 1);
        var rowB = RetainedRow.ForKey(_tenantedEntityId, _tenantB, 2);

        var holdA = Guid.NewGuid();
        var holdB = Guid.NewGuid();
        (await host.Holds.PlaceAsync(new PlaceHoldRequest(holdA, rowA, "tenant A hold")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (await host.Holds.PlaceAsync(new PlaceHoldRequest(holdB, rowB, "tenant B hold")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // Insert a hold row for tenant B with row A's key directly to prove tenant_id predicate
        // enforces isolation even when entity_id and record_key collide across tenants.
        await using (var conn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO public.retention_holds
                    (hold_id, entity_id, record_key, tenant_id, reason, created_at)
                VALUES
                    (@holdId, @entityId, '1', @tenantId, 'cross-tenant collision', @createdAt);
                """,
                conn
            );
            cmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
            cmd.Parameters.AddWithValue("entityId", _tenantedEntityId);
            cmd.Parameters.AddWithValue("tenantId", _tenantB);
            cmd.Parameters.AddWithValue("createdAt", _baseTime);
            await cmd.ExecuteNonQueryAsync();
        }

        recordedContexts.Clear();
        var tenantAHolds = await host.Holds.ListActiveAsync(rowA);
        tenantAHolds.Should().ContainSingle();
        tenantAHolds[0]
            .Should()
            .Be(new RetentionHold(holdA, rowA, "tenant A hold", _baseTime, null));
        recordedContexts
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.Tenant(_tenantA));

        // Tenant A cannot see Tenant B's hold on row 2.
        var crossTenantLookup = await host.Holds.ListActiveAsync(
            RetainedRow.ForKey(_tenantedEntityId, _tenantA, 2)
        );
        crossTenantLookup.Should().BeEmpty();

        var nullTenantAct = () =>
            host.Holds.ListActiveAsync(RetainedRow.ForKey(_tenantedEntityId, null, 1));
        await nullTenantAct.Should().ThrowAsync<ArgumentException>();

        var emptyTenantAct = () =>
            host.Holds.ListActiveAsync(RetainedRow.ForKey(_tenantedEntityId, Guid.Empty, 1));
        await emptyTenantAct.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task ListActiveAsync_for_tenantless_entity_in_multi_tenant_mode_uses_tenantless_scope_and_rejects_tenant()
    {
        var recordedContexts = new List<RetentionExecutionContext>();
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(
            o => o.MultiTenant("TenantId"),
            timeProvider: clock,
            extraRegistrations: s =>
                s.AddScoped<IRetentionExecutionScope>(_ => new RecordingExecutionScope(
                    recordedContexts
                ))
        );
        host.Context.Set<TenantlessHoldItem>()
            .Add(new TenantlessHoldItem { Id = 1, CreatedAt = _baseTime });
        await host.Context.SaveChangesAsync();

        var row = RetainedRow.ForKey(_tenantlessEntityId, null, 1);
        var holdId = Guid.NewGuid();
        (await host.Holds.PlaceAsync(new PlaceHoldRequest(holdId, row, "tenantless hold")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // Insert a hold row with a non-null tenant_id for the same key to verify tenant_id IS NULL.
        await using (var conn = new NpgsqlConnection(host.Database.AdminConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO public.retention_holds
                    (hold_id, entity_id, record_key, tenant_id, reason, created_at)
                VALUES
                    (@holdId, @entityId, '1', @tenantId, 'stray tenanted hold', @createdAt);
                """,
                conn
            );
            cmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
            cmd.Parameters.AddWithValue("entityId", _tenantlessEntityId);
            cmd.Parameters.AddWithValue("tenantId", _tenantA);
            cmd.Parameters.AddWithValue("createdAt", _baseTime);
            await cmd.ExecuteNonQueryAsync();
        }

        recordedContexts.Clear();
        var active = await host.Holds.ListActiveAsync(row);
        active.Should().ContainSingle();
        active[0].Should().Be(new RetentionHold(holdId, row, "tenantless hold", _baseTime, null));
        recordedContexts
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));

        var nonNullTenantAct = () =>
            host.Holds.ListActiveAsync(RetainedRow.ForKey(_tenantlessEntityId, _tenantA, 1));
        await nonNullTenantAct.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task ListActiveAsync_supports_composite_primary_keys_without_false_matches()
    {
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(o => o.SingleTenant(), timeProvider: clock);
        host.Context.Set<CompositeHoldItem>()
            .AddRange(
                new CompositeHoldItem
                {
                    PartA = new TypedKey("a,b"),
                    PartB = 1,
                    CreatedAt = _baseTime,
                },
                new CompositeHoldItem
                {
                    PartA = new TypedKey("a"),
                    PartB = 2,
                    CreatedAt = _baseTime,
                },
                new CompositeHoldItem
                {
                    PartA = new TypedKey("a,b"),
                    PartB = 2,
                    CreatedAt = _baseTime,
                }
            );
        await host.Context.SaveChangesAsync();

        var rowOne = RetainedRow.ForKey(_compositeEntityId, null, new TypedKey("a,b"), 1);
        var rowTwo = RetainedRow.ForKey(_compositeEntityId, null, new TypedKey("a"), 2);
        var rowUnheld = RetainedRow.ForKey(_compositeEntityId, null, new TypedKey("a,b"), 2);

        var holdOne = Guid.NewGuid();
        var holdTwo = Guid.NewGuid();
        (await host.Holds.PlaceAsync(new PlaceHoldRequest(holdOne, rowOne, "composite one")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);
        (await host.Holds.PlaceAsync(new PlaceHoldRequest(holdTwo, rowTwo, "composite two")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        var activeOne = await host.Holds.ListActiveAsync(rowOne);
        activeOne.Should().ContainSingle();
        activeOne[0].HoldId.Should().Be(holdOne);
        activeOne[0].Row.Should().Be(rowOne);

        var activeTwo = await host.Holds.ListActiveAsync(rowTwo);
        activeTwo.Should().ContainSingle();
        activeTwo[0].HoldId.Should().Be(holdTwo);

        (await host.Holds.ListActiveAsync(rowUnheld)).Should().BeEmpty();
    }

    [Fact]
    public async Task ListActiveAsync_excludes_removed_and_expired_holds_and_orders_deterministically()
    {
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(o => o.SingleTenant(), timeProvider: clock);
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var row = RetainedRow.ForKey(_tenantedEntityId, null, 1);

        var removedHoldId = Guid.Parse("00000000-0000-0000-0000-000000000010");
        var expiredBeforeHoldId = Guid.Parse("00000000-0000-0000-0000-000000000011");
        var expiredExactHoldId = Guid.Parse("00000000-0000-0000-0000-000000000012");
        var earlierActiveHoldId = Guid.Parse("00000000-0000-0000-0000-000000000099");
        var tieHoldLowId = Guid.Parse("00000000-0000-0000-0000-000000000001");
        var tieHoldHighId = Guid.Parse("00000000-0000-0000-0000-000000000002");

        await host.Holds.PlaceAsync(new PlaceHoldRequest(removedHoldId, row, "removed"));
        await host.Holds.RemoveAsync(removedHoldId);

        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                expiredBeforeHoldId,
                row,
                "expired before",
                _baseTime.AddMinutes(5)
            )
        );
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                expiredExactHoldId,
                row,
                "expired at boundary",
                _baseTime.AddMinutes(10)
            )
        );
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(earlierActiveHoldId, row, "earlier", _baseTime.AddMinutes(15))
        );

        // Advance 1 minute and place two holds with the same CreatedAt in reverse HoldId order.
        clock.Advance(TimeSpan.FromMinutes(1));
        var tieTime = clock.GetUtcNow();
        await host.Holds.PlaceAsync(new PlaceHoldRequest(tieHoldHighId, row, "tie high", null));
        await host.Holds.PlaceAsync(
            new PlaceHoldRequest(tieHoldLowId, row, "tie low", _baseTime.AddMinutes(20))
        );

        // Advance to exactly +10 minutes from _baseTime so expiredBefore (< now) and expiredExact
        // (== now) are excluded while earlier (+15m), tieLow (+20m), and tieHigh (null) remain.
        clock.Advance(TimeSpan.FromMinutes(9));

        var active = await host.Holds.ListActiveAsync(row);
        active
            .Should()
            .Equal(
                new RetentionHold(
                    earlierActiveHoldId,
                    row,
                    "earlier",
                    _baseTime,
                    _baseTime.AddMinutes(15)
                ),
                new RetentionHold(tieHoldLowId, row, "tie low", tieTime, _baseTime.AddMinutes(20)),
                new RetentionHold(tieHoldHighId, row, "tie high", tieTime, null)
            );
    }

    [Fact]
    public async Task ListActiveAsync_handles_null_row_unknown_entity_wrong_arity_null_key_empty_tpc_and_caller_transaction()
    {
        var clock = new FakeTimeProvider(_baseTime);
        await using var host = await CreateHostAsync(o => o.SingleTenant(), timeProvider: clock);
        await SeedTenantedItemAsync(host.Context, 1, _tenantA);

        var nullRowAct = () => host.Holds.ListActiveAsync(null!);
        await nullRowAct.Should().ThrowAsync<ArgumentNullException>();

        (await host.Holds.ListActiveAsync(RetainedRow.ForKey(Guid.NewGuid(), null, 1)))
            .Should()
            .BeEmpty();
        (await host.Holds.ListActiveAsync(RetainedRow.ForKey(_tenantedEntityId, null, 1, 2)))
            .Should()
            .BeEmpty();
        (await host.Holds.ListActiveAsync(RetainedRow.ForKey(_tenantedEntityId, null, [null!])))
            .Should()
            .BeEmpty();

        // Enlists in caller transaction without opening a write transaction.
        var row = RetainedRow.ForKey(_tenantedEntityId, null, 1);
        var txHoldId = Guid.NewGuid();
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            (await host.Holds.PlaceAsync(new PlaceHoldRequest(txHoldId, row, "in caller tx")))
                .Should()
                .Be(PlaceHoldOutcome.Placed);

            var visibleInTx = await host.Holds.ListActiveAsync(row);
            visibleInTx.Should().ContainSingle().Which.HoldId.Should().Be(txHoldId);

            await tx.RollbackAsync();
        }

        (await host.Holds.ListActiveAsync(row)).Should().BeEmpty();

        // Empty PhysicalTables (abstract TPC base whose subtypes are separately retained) returns
        // an empty list.
        await using var tpcDb = await fixture.CreateDatabaseAsync();
        var tpcServices = new ServiceCollection();
        tpcServices.AddDbContext<TpcEmptyHoldsTestDbContext>(o =>
            o.UseNpgsql(tpcDb.MigratorConnectionString)
        );
        tpcServices.AddCohort<TpcEmptyHoldsTestDbContext>(o => o.MultiTenant("TenantId"));
        await using var tpcProvider = tpcServices.BuildServiceProvider();
        await using var tpcScope = tpcProvider.CreateAsyncScope();
        var tpcContext = tpcScope.ServiceProvider.GetRequiredService<TpcEmptyHoldsTestDbContext>();
        await tpcContext.Database.EnsureCreatedAsync();

        var tpcHolds = tpcScope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        (await tpcHolds.ListActiveAsync(RetainedRow.ForKey(_tpcEmptyBaseEntityId, _tenantA, 1)))
            .Should()
            .BeEmpty();
    }

    private async Task<HoldsTestHost> CreateHostAsync(
        Action<CohortOptionsBuilder> configureOptions,
        TimeProvider? timeProvider = null,
        Action<IServiceCollection>? extraRegistrations = null
    )
    {
        var database = await fixture.CreateDatabaseAsync();
        var services = new ServiceCollection();
        services.AddDbContext<HoldsTestDbContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        if (timeProvider is not null)
        {
            services.AddSingleton(timeProvider);
        }

        services.AddCohort<HoldsTestDbContext>(configureOptions);
        extraRegistrations?.Invoke(services);

        var provider = services.BuildServiceProvider();
        var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<HoldsTestDbContext>();
        await context.Database.EnsureCreatedAsync();

        return new HoldsTestHost(database, provider, scope, context);
    }

    private sealed class RecordingExecutionScope(List<RetentionExecutionContext> recorded)
        : IRetentionExecutionScope
    {
        public Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            recorded.Add(context);
            return work();
        }
    }

    private sealed class CountingThrowingReadiness : ICohortReadiness
    {
        public int CallCount { get; private set; }

        public Task<IRetentionRegistry> EnsureReadyAsync(
            CancellationToken cancellationToken = default
        )
        {
            CallCount++;
            throw new InvalidOperationException("Readiness should not have been called.");
        }
    }

    private sealed class ThrowingHoldStore : IHoldStore
    {
        public Task<PlaceHoldOutcome> PlaceAsync(
            string cohortSchema,
            RetainedEntityMetadata entity,
            PlaceHoldRequest request,
            DateTimeOffset createdAt,
            CancellationToken cancellationToken = default
        ) => throw new NotImplementedException();

        public Task RemoveAsync(
            string cohortSchema,
            Guid holdId,
            Guid? tenantId,
            DateTimeOffset removedAt,
            CancellationToken cancellationToken = default
        ) => throw new NotImplementedException();

        public Task<IReadOnlyList<RetentionHold>> ListActiveAsync(
            string cohortSchema,
            RetainedEntityMetadata entity,
            RetainedRow row,
            DateTimeOffset now,
            CancellationToken cancellationToken = default
        ) => throw new NotImplementedException();
    }

    private static async Task SeedTenantedItemAsync(
        HoldsTestDbContext context,
        int id,
        Guid tenantId
    )
    {
        context
            .Set<TenantedHoldItem>()
            .Add(
                new TenantedHoldItem
                {
                    Id = id,
                    TenantId = tenantId,
                    CreatedAt = _baseTime,
                }
            );
        await context.SaveChangesAsync();
    }

    private static async Task AssertPlaceBlocksBehindRowLockAsync(
        string adminConnectionString,
        string lockSql,
        ServiceProvider provider,
        RetainedRow row,
        string reason
    )
    {
        await using var blockerConn = new NpgsqlConnection(adminConnectionString);
        await blockerConn.OpenAsync();
        await using var blockerTx = await blockerConn.BeginTransactionAsync();
        await using (var lockCmd = new NpgsqlCommand(lockSql, blockerConn, blockerTx))
        {
            await lockCmd.ExecuteScalarAsync();
        }

        var holdId = Guid.NewGuid();
        var placeTask = Task.Run(async () =>
        {
            await using var scope = provider.CreateAsyncScope();
            var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
            return await holds.PlaceAsync(new PlaceHoldRequest(holdId, row, reason));
        });

        await PgLockWaiter.WaitForBlockedBackendAsync(adminConnectionString);
        placeTask.IsCompleted.Should().BeFalse();

        await blockerTx.RollbackAsync();

        (await placeTask).Should().Be(PlaceHoldOutcome.Placed);
        (await HoldExistsAsync(adminConnectionString, holdId)).Should().BeTrue();
    }

    private static async Task<bool> RowExistsAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (bool)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task AssertSqlBlockedWithCh001Async(string connectionString, string sql)
    {
        var act = () => ExecuteSqlAsync(connectionString, sql);
        var ex = (await act.Should().ThrowAsync<PostgresException>()).Which;
        ex.SqlState.Should().Be(HoldGuard.SqlState);
    }

    private static async Task<bool> HoldExistsAsync(string connectionString, Guid holdId)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM public.retention_holds WHERE hold_id = @holdId);",
            conn
        );
        cmd.Parameters.AddWithValue("holdId", holdId);
        return (bool)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<string?> ReadHoldRecordKeyAsync(string connectionString, Guid holdId)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT record_key FROM public.retention_holds WHERE hold_id = @holdId;",
            conn
        );
        cmd.Parameters.AddWithValue("holdId", holdId);
        return await cmd.ExecuteScalarAsync() as string;
    }

    private static async Task<DateTimeOffset?> ReadRemovedAtAsync(
        string connectionString,
        Guid holdId
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT removed_at FROM public.retention_holds WHERE hold_id = @holdId;",
            conn
        );
        cmd.Parameters.AddWithValue("holdId", holdId);
        var result = await cmd.ExecuteScalarAsync();
        return result is DateTime dt
            ? new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero)
            : null;
    }

    private sealed class HoldsTestHost(
        TestPostgresDatabase database,
        ServiceProvider provider,
        AsyncServiceScope scope,
        HoldsTestDbContext context
    ) : IAsyncDisposable
    {
        public TestPostgresDatabase Database { get; } = database;

        public HoldsTestDbContext Context { get; } = context;

        public IServiceProvider Services => scope.ServiceProvider;

        public IRetentionHolds Holds => scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await provider.DisposeAsync();
            await Database.DisposeAsync();
        }
    }

    private sealed class FixedRuleProvider(RetentionRule rule) : IRetentionRuleProvider
    {
        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        ) => Task.FromResult<RetentionRule?>(rule);
    }

    private sealed record TypedKey(string Value);

    [RetentionEntityId("b3000000-0000-0000-0000-000000000001")]
    [Retain("tenanted-holds", "CreatedAt")]
    private sealed class TenantedHoldItem
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000002")]
    [Retain("tenantless-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class TenantlessHoldItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000003")]
    [Retain("guarded-identity-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class GuardedIdentityItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000004")]
    [Retain("composite-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class CompositeHoldItem
    {
        public TypedKey PartA { get; set; } = new(string.Empty);

        public int PartB { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class HoldsTestDbContext(DbContextOptions<HoldsTestDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TenantedHoldItem>(entity =>
            {
                entity.ToTable("tenanted_hold_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TenantlessHoldItem>(entity =>
            {
                entity.ToTable("tenantless_hold_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<GuardedIdentityItem>(entity =>
            {
                entity.ToTable("guarded_identity_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<CompositeHoldItem>(entity =>
            {
                entity.ToTable("composite_hold_items");
                entity.HasKey(e => new { e.PartA, e.PartB });
                entity.Property(e => e.PartA).HasConversion(k => k.Value, s => new TypedKey(s));
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000005")]
    [Retain("tph-base-holds", "CreatedAt")]
    [RetentionTenantless]
    private class TphBaseHoldItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000007")]
    [Retain("tph-child-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class TphChildHoldItem : TphBaseHoldItem;

    [RetentionEntityId("b3000000-0000-0000-0000-000000000008")]
    [Retain("tph-empty-base-holds", "CreatedAt")]
    [RetentionTenantless]
    private abstract class TphEmptyBaseHoldItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000009")]
    [Retain("tph-empty-child-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class TphEmptyChildHoldItem : TphEmptyBaseHoldItem;

    private sealed class TphHoldsTestDbContext(DbContextOptions<TphHoldsTestDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphBaseHoldItem>(entity =>
            {
                entity.ToTable("tph_hold_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TphChildHoldItem>();
            modelBuilder.Entity<TphEmptyBaseHoldItem>(entity =>
            {
                entity.ToTable("tph_empty_hold_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TphEmptyChildHoldItem>();
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-00000000000a")]
    [Retain("tpt-base-holds", "CreatedAt")]
    private class TptBaseHoldItem
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-00000000000b")]
    [Retain("tpt-child-holds", "CreatedAt")]
    private sealed class TptChildHoldItem : TptBaseHoldItem
    {
        public string Extra { get; set; } = string.Empty;
    }

    private sealed class TptHoldsTestDbContext(DbContextOptions<TptHoldsTestDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptBaseHoldItem>(entity =>
            {
                entity.UseTptMappingStrategy();
                entity.ToTable("tpt_base_hold_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TptChildHoldItem>(entity =>
            {
                entity.ToTable("tpt_child_hold_items");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-00000000000c")]
    [Retain("tpc-base-holds", "CreatedAt")]
    [RetentionTenantless]
    private abstract class TpcBaseHoldItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TpcAlphaHoldItem : TpcBaseHoldItem;

    private sealed class TpcBetaHoldItem : TpcBaseHoldItem;

    private sealed class TpcHoldsTestDbContext(DbContextOptions<TpcHoldsTestDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TpcBaseHoldItem>(entity =>
            {
                entity.UseTpcMappingStrategy();
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TpcAlphaHoldItem>(entity =>
            {
                entity.ToTable("tpc_alpha_hold_items");
            });
            modelBuilder.Entity<TpcBetaHoldItem>(entity =>
            {
                entity.ToTable("tpc_beta_hold_items");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-00000000000e")]
    [Retain("tpc-empty-base-holds", "CreatedAt")]
    private abstract class TpcEmptyBaseHoldItem
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-00000000000f")]
    [Retain("tpc-empty-child-holds", "CreatedAt")]
    private sealed class TpcEmptyChildHoldItem : TpcEmptyBaseHoldItem;

    private sealed class TpcEmptyHoldsTestDbContext(
        DbContextOptions<TpcEmptyHoldsTestDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TpcEmptyBaseHoldItem>(entity =>
            {
                entity.UseTpcMappingStrategy();
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<TpcEmptyChildHoldItem>(entity =>
            {
                entity.ToTable("tpc_empty_child_hold_items");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-00000000000d")]
    [Retain("split-main-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class SplitMainHoldItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }

        public SplitDetailHoldItem Detail { get; set; } = null!;
    }

    private sealed class SplitDetailHoldItem
    {
        public int Id { get; set; }

        public string Notes { get; set; } = string.Empty;
    }

    private sealed class TableSplittingHoldsTestDbContext(
        DbContextOptions<TableSplittingHoldsTestDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SplitMainHoldItem>(entity =>
            {
                entity.ToTable("split_hold_items");
                entity.HasKey(e => e.Id);
                entity
                    .HasOne(e => e.Detail)
                    .WithOne()
                    .HasForeignKey<SplitDetailHoldItem>(d => d.Id);
            });
            modelBuilder.Entity<SplitDetailHoldItem>(entity =>
            {
                entity.ToTable("split_hold_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("b3000000-0000-0000-0000-000000000006")]
    [Retain("partitioned-holds", "CreatedAt")]
    [RetentionTenantless]
    private sealed class PartitionedHoldItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class PartitionedHoldsTestDbContext(
        DbContextOptions<PartitionedHoldsTestDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PartitionedHoldItem>(entity =>
            {
                entity.ToTable("partitioned_hold_items");
                entity.HasKey(e => new { e.Id, e.CreatedAt });
            });
            modelBuilder.ConfigureCohortTables();
        }
    }
}
