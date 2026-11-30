using System.Collections.Concurrent;
using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Infrastructure;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;
using static Cohort.Tests.Support.TestSqlHelpers;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class HostDeleteGuardTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _fixedNow = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    private static readonly Guid _jurisdictionEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _transParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _transLeafEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _transRetLeafEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000005"
    );
    private static readonly Guid _matchSimpleParentId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000006"
    );
    private static readonly Guid _matchSimpleChildId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000007"
    );
    private static readonly Guid _selfRefNodeEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000008"
    );
    private static readonly Guid _boundaryDtoEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000009"
    );
    private static readonly Guid _boundaryDateEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000000a"
    );
    private static readonly Guid _boundaryZeroEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000000b"
    );
    private static readonly Guid _simpleRowEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000000c"
    );
    private static readonly Guid _tphRetainedEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000000d"
    );
    private static readonly Guid _tptSubEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000000e"
    );
    private static readonly Guid _tpcBaseEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000000f"
    );
    private static readonly Guid _tptOwnedBaseEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000010"
    );
    private static readonly Guid _mtParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000012"
    );
    private static readonly Guid _cycAEntityId = Guid.Parse("6a000000-0000-0000-0000-000000000014");
    private static readonly Guid _dualTphBaseEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000016"
    );
    private static readonly Guid _dualTptBaseEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000018"
    );
    private static readonly Guid _dualTptMtBaseEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000001a"
    );
    private static readonly Guid _orderParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000001c"
    );
    private static readonly Guid _cycTptAEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000001f"
    );
    private static readonly Guid _mtStrongParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000022"
    );

    [Fact]
    public async Task Jurisdiction_dependent_legal_min_forwards_TenantContext_verbatim_and_protects_UK_while_executing_US()
    {
        var ukTenantId = Guid.Parse("77000000-0000-0000-0000-000000000001");
        var usTenantId = Guid.Parse("77000000-0000-0000-0000-000000000002");
        var ukTenant = new TenantContext(
            ukTenantId,
            "UK",
            new Dictionary<string, string> { ["tier"] = "regulated" }
        );
        var usTenant = new TenantContext(
            usTenantId,
            "US",
            new Dictionary<string, string> { ["tier"] = "standard" }
        );

        var received = new ConcurrentQueue<RetentionResolutionContext>();
        var provider = new DelegateRuleProvider(ctx =>
        {
            received.Enqueue(ctx);
            var legalMin =
                ctx.Tenant?.Jurisdiction == "UK"
                    ? RetentionPeriod.FromDays(30)
                    : RetentionPeriod.Zero;
            return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge, legalMin);
        });

        await using var scenario = await CreateFixedClockScenarioAsync<JurisdictionDbContext>(
            provider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                ctx.Set<JurisdictionRecord>()
                    .AddRange([
                        new JurisdictionRecord
                        {
                            Id = 1,
                            TenantId = ukTenantId,
                            Anchor = _fixedNow.AddDays(-10),
                        },
                        new JurisdictionRecord
                        {
                            Id = 2,
                            TenantId = usTenantId,
                            Anchor = _fixedNow.AddDays(-10),
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_jurisdictionEntityId, ukTenantId, 1),
            ukTenant
        );

        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_jurisdictionEntityId, usTenantId, 2),
            """DELETE FROM public.hd_jurisdiction WHERE "Id" = 2;""",
            usTenant
        );

        received
            .Should()
            .Contain(c =>
                c.Category == "hd-jurisdiction"
                && c.Tenant != null
                && c.Tenant.Id == ukTenantId
                && c.Tenant.Jurisdiction == "UK"
                && c.Tenant.Tags != null
                && c.Tenant.Tags["tier"] == "regulated"
            );
        received
            .Should()
            .Contain(c =>
                c.Category == "hd-jurisdiction"
                && c.Tenant != null
                && c.Tenant.Id == usTenantId
                && c.Tenant.Jurisdiction == "US"
                && c.Tenant.Tags != null
                && c.Tenant.Tags["tier"] == "standard"
            );

        var remainingIds = await scenario
            .Context.Set<JurisdictionRecord>()
            .AsNoTracking()
            .Select(r => r.Id)
            .ToListAsync();
        remainingIds.Should().Equal([1]);
    }

    [Fact]
    public async Task Transitive_cascade_protects_through_unmarked_middle_and_unprotected_retained_middle_for_hold_and_legal_min()
    {
        var provider = new StaticRuleProvider(
            ("hd-trans-parent", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-trans-leaf",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            ("hd-trans-ret-mid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-trans-ret-leaf",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        await using var scenario = await CreateFixedClockScenarioAsync<TransitiveCascadeDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                // Parent 1: unmarked middle -> held leaf (old anchor, protected by hold)
                // Parent 2: unmarked middle -> LegalMin leaf (recent anchor, protected by LegalMin)
                // Parent 3: unprotected retained middle -> held retained leaf
                // Parent 4: unprotected retained middle -> LegalMin retained leaf
                // Parent 5: both paths unprotected -> Executed
                var oldAnchor = _fixedNow.AddDays(-60);
                var recentAnchor = _fixedNow.AddDays(-5);

                ctx.Set<TransParent>()
                    .AddRange([
                        new TransParent { Id = 1, Anchor = oldAnchor },
                        new TransParent { Id = 2, Anchor = oldAnchor },
                        new TransParent { Id = 3, Anchor = oldAnchor },
                        new TransParent { Id = 4, Anchor = oldAnchor },
                        new TransParent { Id = 5, Anchor = oldAnchor },
                    ]);
                ctx.Set<TransUnmarkedMid>()
                    .AddRange([
                        new TransUnmarkedMid { Id = 1, ParentId = 1 },
                        new TransUnmarkedMid { Id = 2, ParentId = 2 },
                        new TransUnmarkedMid { Id = 5, ParentId = 5 },
                    ]);
                ctx.Set<TransLeaf>()
                    .AddRange([
                        new TransLeaf
                        {
                            Id = 1,
                            MidId = 1,
                            Anchor = oldAnchor,
                        },
                        new TransLeaf
                        {
                            Id = 2,
                            MidId = 2,
                            Anchor = recentAnchor,
                        },
                        new TransLeaf
                        {
                            Id = 5,
                            MidId = 5,
                            Anchor = oldAnchor,
                        },
                    ]);
                ctx.Set<TransRetainedMid>()
                    .AddRange([
                        new TransRetainedMid
                        {
                            Id = 3,
                            ParentId = 3,
                            Anchor = oldAnchor,
                        },
                        new TransRetainedMid
                        {
                            Id = 4,
                            ParentId = 4,
                            Anchor = oldAnchor,
                        },
                        new TransRetainedMid
                        {
                            Id = 5,
                            ParentId = 5,
                            Anchor = oldAnchor,
                        },
                    ]);
                ctx.Set<TransRetainedLeaf>()
                    .AddRange([
                        new TransRetainedLeaf
                        {
                            Id = 3,
                            MidId = 3,
                            Anchor = oldAnchor,
                        },
                        new TransRetainedLeaf
                        {
                            Id = 4,
                            MidId = 4,
                            Anchor = recentAnchor,
                        },
                        new TransRetainedLeaf
                        {
                            Id = 5,
                            MidId = 5,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        var hold1 = await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(_transLeafEntityId, null, 1),
            "hold on leaf via unmarked mid"
        );
        hold1.Should().Be(PlaceHoldOutcome.Placed);

        var hold3 = await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(_transRetLeafEntityId, null, 3),
            "hold on leaf via retained mid"
        );
        hold3.Should().Be(PlaceHoldOutcome.Placed);

        foreach (var protectedId in new[] { 1, 2, 3, 4 })
        {
            await AssertProtectedAsync(
                scenario.Guard,
                RetainedRow.ForKey(_transParentEntityId, null, protectedId),
                because: $"parent {protectedId} has a protected transitive cascade descendant"
            );
        }

        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_transParentEntityId, null, 5),
            """DELETE FROM public.hd_trans_parents WHERE "Id" = 5;"""
        );

        var remainingParents = await scenario
            .Context.Set<TransParent>()
            .AsNoTracking()
            .OrderBy(p => p.Id)
            .Select(p => p.Id)
            .ToListAsync();
        remainingParents.Should().Equal([1, 2, 3, 4]);
    }

    [Fact]
    public async Task Composite_foreign_key_with_MATCH_SIMPLE_null_does_not_falsely_block()
    {
        var provider = new StaticRuleProvider(
            ("hd-ms-parent", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("hd-ms-child", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<MatchSimpleDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<MatchSimpleParent>()
                    .Add(
                        new MatchSimpleParent
                        {
                            KeyA = 10,
                            KeyB = 20,
                            Anchor = _fixedNow.AddDays(-60),
                        }
                    );
                ctx.Set<MatchSimpleChild>()
                    .Add(
                        new MatchSimpleChild
                        {
                            Id = 1,
                            ParentKeyA = 10,
                            ParentKeyB = null,
                            Anchor = _fixedNow.AddDays(-1),
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        var hold = await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(_matchSimpleChildId, null, 1),
            "held child with partial NULL composite FK"
        );
        hold.Should().Be(PlaceHoldOutcome.Placed);

        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_matchSimpleParentId, null, 10, 20),
            """DELETE FROM public.hd_ms_parents WHERE "KeyA" = 10 AND "KeyB" = 20;"""
        );

        (await scenario.Context.Set<MatchSimpleParent>().CountAsync()).Should().Be(0);
        (await scenario.Context.Set<MatchSimpleChild>().CountAsync()).Should().Be(1);
    }

    [Fact]
    public async Task Self_referencing_cascade_chain_protects_held_descendant_and_allows_unprotected_subtree()
    {
        var provider = new StaticRuleProvider(
            ("hd-self-node", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<SelfRefDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                var oldAnchor = _fixedNow.AddDays(-60);
                // Tree A: 1 -> 2 -> 3 (3 is held)
                // Tree B: 10 -> 11 -> 12 (unprotected)
                ctx.Set<SelfRefNode>()
                    .AddRange([
                        new SelfRefNode
                        {
                            Id = 1,
                            ParentId = null,
                            Anchor = oldAnchor,
                        },
                        new SelfRefNode
                        {
                            Id = 2,
                            ParentId = 1,
                            Anchor = oldAnchor,
                        },
                        new SelfRefNode
                        {
                            Id = 3,
                            ParentId = 2,
                            Anchor = oldAnchor,
                        },
                        new SelfRefNode
                        {
                            Id = 10,
                            ParentId = null,
                            Anchor = oldAnchor,
                        },
                        new SelfRefNode
                        {
                            Id = 11,
                            ParentId = 10,
                            Anchor = oldAnchor,
                        },
                        new SelfRefNode
                        {
                            Id = 12,
                            ParentId = 11,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        var hold = await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(_selfRefNodeEntityId, null, 3),
            "held grandchild in self-ref tree"
        );
        hold.Should().Be(PlaceHoldOutcome.Placed);

        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_selfRefNodeEntityId, null, 1)
        );

        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_selfRefNodeEntityId, null, 10),
            """DELETE FROM public.hd_self_nodes WHERE "Id" = 10;"""
        );

        var remaining = await scenario
            .Context.Set<SelfRefNode>()
            .AsNoTracking()
            .OrderBy(n => n.Id)
            .Select(n => n.Id)
            .ToListAsync();
        remaining.Should().Equal([1, 2, 3]);
    }

    [Fact]
    public async Task Caller_owned_EF_transaction_recovers_via_savepoint_preserving_lock_timeout_and_keeps_executed_changes_uncommitted_until_caller_commits()
    {
        var provider = new StaticRuleProvider(
            ("hd-simple", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<SimpleRowDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(3)),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>()
                    .AddRange([
                        new SimpleRow { Id = 1, Anchor = _fixedNow.AddDays(-60) },
                        new SimpleRow { Id = 2, Anchor = _fixedNow.AddDays(-60) },
                        new SimpleRow { Id = 3, Anchor = _fixedNow.AddDays(-60) },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        (await scenario.PlaceHoldAsync(RetainedRow.ForKey(_simpleRowEntityId, null, 1), "held"))
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // 1) Caller transaction with custom lock_timeout: Protected rolls back savepoint,
        // preserves lock_timeout, and leaves caller transaction usable; Executed stays uncommitted
        // when caller rolls back.
        await using (var tx = await scenario.Context.Database.BeginTransactionAsync())
        {
            await ExecuteSqlAsync(scenario.Context, "SET LOCAL lock_timeout = '17s';");

            var protectedOutcome = await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_simpleRowEntityId, null, 1)],
                async _ => throw new InvalidOperationException("must not run")
            );
            protectedOutcome.Should().Be(HostDeleteOutcome.Protected);

            var lockTimeoutAfterProtected = await ReadScalarStringAsync(
                scenario.Context,
                "SELECT current_setting('lock_timeout');"
            );
            lockTimeoutAfterProtected.Should().Be("17s");

            var executedOutcome = await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_simpleRowEntityId, null, 2)],
                async ct =>
                {
                    await ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_simple WHERE "Id" = 2;""",
                        ct
                    );
                }
            );
            executedOutcome.Should().Be(HostDeleteOutcome.Executed);

            var lockTimeoutAfterExecuted = await ReadScalarStringAsync(
                scenario.Context,
                "SELECT current_setting('lock_timeout');"
            );
            lockTimeoutAfterExecuted.Should().Be("17s");

            // Roll back caller transaction: row 2 deletion must NOT have committed.
            await tx.RollbackAsync();
        }

        var idsAfterRollback = await scenario
            .Context.Set<SimpleRow>()
            .AsNoTracking()
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();
        idsAfterRollback.Should().Equal([1, 2, 3]);

        // 2) When caller commits, Executed changes persist.
        await using (var tx = await scenario.Context.Database.BeginTransactionAsync())
        {
            var outcome = await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_simpleRowEntityId, null, 3)],
                async ct =>
                {
                    await ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_simple WHERE "Id" = 3;""",
                        ct
                    );
                }
            );
            outcome.Should().Be(HostDeleteOutcome.Executed);
            await tx.CommitAsync();
        }

        var idsAfterCommit = await scenario
            .Context.Set<SimpleRow>()
            .AsNoTracking()
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();
        idsAfterCommit.Should().Equal([1, 2]);
    }

    [Fact]
    public async Task LegalMin_boundary_instant_executes_at_exact_cutoff_and_protects_strictly_after_and_null_anchor_for_DateTimeOffset_and_DateOnly_while_allowing_zero()
    {
        var provider = new StaticRuleProvider(
            (
                "hd-boundary-dto",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-boundary-date",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-boundary-zero",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.Zero
                )
            )
        );

        var cutoffUtc = _fixedNow.AddDays(-30);
        var cutoffDate = DateOnly.FromDateTime(cutoffUtc.UtcDateTime);

        await using var scenario = await CreateFixedClockScenarioAsync<LegalMinBoundaryDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<BoundaryDtoRow>()
                    .AddRange([
                        new BoundaryDtoRow { Id = 1, Anchor = cutoffUtc },
                        new BoundaryDtoRow { Id = 2, Anchor = cutoffUtc.AddTicks(10) },
                        new BoundaryDtoRow { Id = 3, Anchor = null },
                    ]);
                ctx.Set<BoundaryDateRow>()
                    .AddRange([
                        new BoundaryDateRow { Id = 1, Anchor = cutoffDate },
                        new BoundaryDateRow { Id = 2, Anchor = cutoffDate.AddDays(1) },
                        new BoundaryDateRow { Id = 3, Anchor = null },
                    ]);
                ctx.Set<BoundaryZeroRow>()
                    .AddRange([
                        new BoundaryZeroRow { Id = 1, Anchor = _fixedNow },
                        new BoundaryZeroRow { Id = 2, Anchor = null },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        // DateTimeOffset: anchor == cutoff -> Executed; anchor > cutoff -> Protected;
        // NULL anchor under positive LegalMin -> Protected.
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_boundaryDtoEntityId, null, 1),
            """DELETE FROM public.hd_boundary_dto WHERE "Id" = 1;"""
        );
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_boundaryDtoEntityId, null, 2)
        );
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_boundaryDtoEntityId, null, 3)
        );

        // DateOnly: anchor == cutoffDate -> Executed; anchor > cutoffDate -> Protected;
        // NULL anchor under positive LegalMin -> Protected.
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_boundaryDateEntityId, null, 1),
            """DELETE FROM public.hd_boundary_date WHERE "Id" = 1;"""
        );
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_boundaryDateEntityId, null, 2)
        );
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_boundaryDateEntityId, null, 3)
        );

        // LegalMin == RetentionPeriod.Zero -> Executed for both anchor == asOf and NULL anchor.
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_boundaryZeroEntityId, null, 1),
            """DELETE FROM public.hd_boundary_zero WHERE "Id" = 1;"""
        );
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_boundaryZeroEntityId, null, 2),
            """DELETE FROM public.hd_boundary_zero WHERE "Id" = 2;"""
        );

        (
            await scenario
                .Context.Set<BoundaryDtoRow>()
                .OrderBy(r => r.Id)
                .Select(r => r.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2, 3]);
        (
            await scenario
                .Context.Set<BoundaryDateRow>()
                .OrderBy(r => r.Id)
                .Select(r => r.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2, 3]);
        (await scenario.Context.Set<BoundaryZeroRow>().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task EfCore_Remove_and_SaveChangesAsync_inside_deleteAction_commits_atomically_and_rolls_back_on_exception()
    {
        var provider = new StaticRuleProvider(
            ("hd-simple", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<SimpleRowDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>()
                    .AddRange([
                        new SimpleRow { Id = 1, Anchor = _fixedNow.AddDays(-60) },
                        new SimpleRow { Id = 2, Anchor = _fixedNow.AddDays(-60) },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        // 1) Normal EF Core Remove + SaveChangesAsync runs under Cohort's enlisted transaction.
        var outcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_simpleRowEntityId, null, 1)],
            async ct =>
            {
                scenario.Context.Database.CurrentTransaction.Should().NotBeNull();
                var row = await scenario.Context.Set<SimpleRow>().FindAsync([1], ct);
                scenario.Context.Remove(row!);
                await scenario.Context.SaveChangesAsync(ct);
            }
        );

        outcome.Should().Be(HostDeleteOutcome.Executed);
        scenario.Context.Database.CurrentTransaction.Should().BeNull();
        (await scenario.Context.Set<SimpleRow>().AsNoTracking().Select(r => r.Id).ToListAsync())
            .Should()
            .Equal([2]);

        // 2) If deleteAction throws after SaveChangesAsync, Cohort rolls back the transaction.
        var act = () =>
            scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_simpleRowEntityId, null, 2)],
                async ct =>
                {
                    var row = await scenario.Context.Set<SimpleRow>().FindAsync([2], ct);
                    scenario.Context.Remove(row!);
                    await scenario.Context.SaveChangesAsync(ct);
                    throw new InvalidOperationException("boom after SaveChanges");
                }
            );

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*boom*");
        scenario.Context.Database.CurrentTransaction.Should().BeNull();
        scenario.Context.ChangeTracker.Clear();
        (await scenario.Context.Set<SimpleRow>().AsNoTracking().Select(r => r.Id).ToListAsync())
            .Should()
            .Equal([2]);
    }

    [Fact]
    public async Task SqlState_CH001_from_direct_PostgresException_or_EfCore_DbUpdateException_rolls_back_and_returns_Protected()
    {
        var provider = new StaticRuleProvider(
            ("hd-simple", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<SimpleRowDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>()
                    .AddRange([
                        new SimpleRow { Id = 1, Anchor = _fixedNow.AddDays(-60) },
                        new SimpleRow { Id = 2, Anchor = _fixedNow.AddDays(-60) },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        // Install a real PostgreSQL trigger that raises CH001 on row 2 (simulating a concurrent
        // descendant hold trigger firing during deleteAction).
        await ExecuteSqlAsync(
            scenario.Database.MigratorConnectionString,
            $"""
            CREATE OR REPLACE FUNCTION public.test_raise_ch001_on_row_2()
            RETURNS trigger AS $$
            BEGIN
                IF OLD."Id" = 2 THEN
                    RAISE EXCEPTION 'Simulated hold guard trigger' USING ERRCODE = '{HoldGuard.SqlState}';
                END IF;
                RETURN OLD;
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_test_raise_ch001
            BEFORE DELETE ON public.hd_simple
            FOR EACH ROW
            EXECUTE FUNCTION public.test_raise_ch001_on_row_2();
            """
        );

        // 1) Direct PostgresException with CH001 (row 1 deleted before row 2 raises CH001 -> whole
        // transaction must roll back and both rows survive).
        var directOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_simpleRowEntityId, null, 1)],
            async ct =>
            {
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_simple WHERE "Id" = 1;""",
                    ct
                );
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_simple WHERE "Id" = 2;""",
                    ct
                );
            }
        );

        directOutcome.Should().Be(HostDeleteOutcome.Protected);
        scenario.Context.Database.CurrentTransaction.Should().BeNull();
        (
            await scenario
                .Context.Set<SimpleRow>()
                .AsNoTracking()
                .OrderBy(r => r.Id)
                .Select(r => r.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([1, 2]);

        // 2) EF Core DbUpdateException wrapping PostgresException CH001.
        var efOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_simpleRowEntityId, null, 2)],
            async ct =>
            {
                var row1 = await scenario.Context.Set<SimpleRow>().FindAsync([1], ct);
                var row2 = await scenario.Context.Set<SimpleRow>().FindAsync([2], ct);
                scenario.Context.Remove(row1!);
                scenario.Context.Remove(row2!);
                await scenario.Context.SaveChangesAsync(ct);
            }
        );

        efOutcome.Should().Be(HostDeleteOutcome.Protected);
        scenario.Context.Database.CurrentTransaction.Should().BeNull();
        scenario.Context.ChangeTracker.Clear();
        (
            await scenario
                .Context.Set<SimpleRow>()
                .AsNoTracking()
                .OrderBy(r => r.Id)
                .Select(r => r.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([1, 2]);
    }

    [Fact]
    public async Task Concurrent_PlaceHold_winning_before_guard_FOR_UPDATE_returns_Protected_with_row_intact()
    {
        var provider = new StaticRuleProvider(
            ("hd-simple", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<SimpleRowDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>().Add(new SimpleRow { Id = 1, Anchor = _fixedNow.AddDays(-60) });
                await ctx.SaveChangesAsync();
            }
        );

        await ApplyHoldGuardTriggerAsync(scenario.Database, ("hd_simple", _simpleRowEntityId));

        // Actor 1 opens a caller transaction and places a hold (locking row 1 FOR UPDATE and
        // inserting the hold row, uncommitted so Actor 2 blocks on FOR UPDATE).
        await using var tx = await scenario.Context.Database.BeginTransactionAsync();
        var holdOutcome = await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(_simpleRowEntityId, null, 1),
            "concurrent hold"
        );
        holdOutcome.Should().Be(PlaceHoldOutcome.Placed);

        // Actor 2 runs IHostDeleteGuard on a separate scope/connection. It blocks on Actor 1's
        // FOR UPDATE lock.
        await using var secondProvider = BuildServiceProvider<SimpleRowDbContext>(
            scenario.Database.MigratorConnectionString,
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
        );
        await using var secondScope = secondProvider.CreateAsyncScope();
        var secondGuard = secondScope.ServiceProvider.GetRequiredService<IHostDeleteGuard>();
        var secondContext = secondScope.ServiceProvider.GetRequiredService<SimpleRowDbContext>();

        var deleteRuns = 0;
        var guardTask = secondGuard.ExecuteAsync(
            [RetainedRow.ForKey(_simpleRowEntityId, null, 1)],
            async ct =>
            {
                deleteRuns++;
                await ExecuteSqlAsync(
                    secondContext,
                    """DELETE FROM public.hd_simple WHERE "Id" = 1;""",
                    ct
                );
            }
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(scenario.Database.AdminConnectionString);

        // Commit Actor 1's hold; Actor 2 unblocks, re-checks in a fresh READ COMMITTED snapshot,
        // sees the hold, and returns Protected without invoking deleteAction.
        await tx.CommitAsync();

        var guardOutcome = await guardTask;
        guardOutcome.Should().Be(HostDeleteOutcome.Protected);
        deleteRuns.Should().Be(0);
        (await secondContext.Set<SimpleRow>().AsNoTracking().CountAsync()).Should().Be(1);
    }

    [Fact]
    public async Task Concurrent_guard_winning_before_PlaceHold_deletes_row_and_PlaceHold_returns_RowNotFound()
    {
        var provider = new StaticRuleProvider(
            ("hd-simple", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        await using var scenario = await CreateFixedClockScenarioAsync<SimpleRowDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>().Add(new SimpleRow { Id = 1, Anchor = _fixedNow.AddDays(-60) });
                await ctx.SaveChangesAsync();
            }
        );

        await ApplyHoldGuardTriggerAsync(scenario.Database, ("hd_simple", _simpleRowEntityId));

        var enteredDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        // Actor 1 runs IHostDeleteGuard, acquires FOR UPDATE on row 1, passes checks, and pauses
        // inside deleteAction while holding the lock.
        var guardTask = scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_simpleRowEntityId, null, 1)],
            async ct =>
            {
                enteredDeleteAction.SetResult();
                await releaseDeleteAction.Task.WaitAsync(ct);
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_simple WHERE "Id" = 1;""",
                    ct
                );
            }
        );

        await enteredDeleteAction.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Actor 2 calls PlaceHold on a separate scope/connection and blocks on row 1's FOR UPDATE.
        await using var secondProvider = BuildServiceProvider<SimpleRowDbContext>(
            scenario.Database.MigratorConnectionString,
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10))
        );
        await using var secondScope = secondProvider.CreateAsyncScope();
        var secondHolds = secondScope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        var holdTask = secondHolds.PlaceAsync(
            new PlaceHoldRequest(
                Guid.NewGuid(),
                RetainedRow.ForKey(_simpleRowEntityId, null, 1),
                "late hold"
            )
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(scenario.Database.AdminConnectionString);

        // Release Actor 1 so it deletes row 1 and commits.
        releaseDeleteAction.SetResult();

        var guardOutcome = await guardTask;
        var holdOutcome = await holdTask;

        guardOutcome.Should().Be(HostDeleteOutcome.Executed);
        holdOutcome.Should().Be(PlaceHoldOutcome.RowNotFound);

        var secondContext = secondScope.ServiceProvider.GetRequiredService<SimpleRowDbContext>();
        (await secondContext.Set<SimpleRow>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task Mapping_shapes_TPH_TPT_and_TPC_enforce_holds_and_LegalMin_accurately()
    {
        var provider = new StaticRuleProvider(
            (
                "hd-tph-retained",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-tpt-sub",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-tpc-base",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario = await CreateFixedClockScenarioAsync<MappingShapesDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<TphRetainedSub>()
                    .AddRange([
                        new TphRetainedSub { Id = 1, Anchor = recentAnchor },
                        new TphRetainedSub { Id = 2, Anchor = oldAnchor },
                    ]);
                ctx.Set<TptSub>()
                    .AddRange([
                        new TptSub { Id = 1, Anchor = recentAnchor },
                        new TptSub { Id = 2, Anchor = oldAnchor },
                    ]);
                ctx.Set<TpcSubA>().Add(new TpcSubA { Id = 1, Anchor = recentAnchor });
                ctx.Set<TpcSubB>().Add(new TpcSubB { Id = 2, Anchor = oldAnchor });
                await ctx.SaveChangesAsync();
            }
        );

        // TPH: row 1 inside LegalMin -> Protected; row 2 past LegalMin -> Executed.
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_tphRetainedEntityId, null, 1)
        );
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_tphRetainedEntityId, null, 2),
            """DELETE FROM public.hd_tph WHERE "Id" = 2;"""
        );

        // TPT: anchor lives on base table; row 1 inside LegalMin -> Protected; row 2 -> Executed.
        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_tptSubEntityId, null, 1));
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_tptSubEntityId, null, 2),
            """DELETE FROM public.hd_tpt_base WHERE "Id" = 2;"""
        );

        // TPC: row 1 in concrete table A inside LegalMin -> Protected;
        // row 2 in concrete table B -> Executed.
        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_tpcBaseEntityId, null, 1));
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_tpcBaseEntityId, null, 2),
            """DELETE FROM public.hd_tpc_b WHERE "Id" = 2;"""
        );
    }

    [Fact]
    public async Task Self_referencing_cascade_locks_concurrently_updated_and_inserted_descendants_across_check_and_delete()
    {
        var provider = new StaticRuleProvider(
            (
                "hd-self-node",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var updatedOldAnchor = _fixedNow.AddDays(-59);
        var recentAnchor = _fixedNow.AddDays(-1);

        await using var scenario = await CreateFixedClockScenarioAsync<SelfRefDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
            seedAsync: async ctx =>
            {
                ctx.Set<SelfRefNode>()
                    .AddRange([
                        new SelfRefNode
                        {
                            Id = 1,
                            ParentId = null,
                            Anchor = oldAnchor,
                        },
                        new SelfRefNode
                        {
                            Id = 2,
                            ParentId = 1,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        // Actor A updates node 2 (moving its ctid once committed) and inserts node 3 under node 2,
        // holding its transaction open so Actor B's first recursive findCmd sees only node 2 at its
        // old ctid and Actor B's lockCmd blocks on node 2.
        await using var actorAConn = new NpgsqlConnection(
            scenario.Database.MigratorConnectionString
        );
        await actorAConn.OpenAsync();
        await using var actorATx = await actorAConn.BeginTransactionAsync();

        await using (
            var updateNode2 = new NpgsqlCommand(
                """UPDATE public.hd_self_nodes SET "Anchor" = @anchor WHERE "Id" = 2;""",
                actorAConn,
                actorATx
            )
        )
        {
            updateNode2.Parameters.AddWithValue("anchor", updatedOldAnchor);
            (await updateNode2.ExecuteNonQueryAsync()).Should().Be(1);
        }

        await using (
            var insertNode3 = new NpgsqlCommand(
                """INSERT INTO public.hd_self_nodes ("Id", "ParentId", "Anchor") VALUES (3, 2, @anchor);""",
                actorAConn,
                actorATx
            )
        )
        {
            insertNode3.Parameters.AddWithValue("anchor", oldAnchor);
            (await insertNode3.ExecuteNonQueryAsync()).Should().Be(1);
        }

        var enteredDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        // Actor B runs IHostDeleteGuard on node 1. It locks node 1, discovers node 2 at its old
        // ctid, and blocks in lockCmd waiting for Actor A.
        var guardTask = scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_selfRefNodeEntityId, null, 1)],
            async ct =>
            {
                enteredDeleteAction.SetResult();
                await releaseDeleteAction.Task.WaitAsync(ct);
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_self_nodes WHERE "Id" = 1;""",
                    ct
                );
            }
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(scenario.Database.AdminConnectionString);

        // Commit Actor A: node 2's ctid has now moved and node 3 is visible under node 2.
        // Actor B must re-discover and lock BOTH node 2 (new ctid) and node 3 before Statement 2
        // and deleteAction.
        await actorATx.CommitAsync();

        await enteredDeleteAction.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // While Actor B is paused inside deleteAction, Actors C and D try to extend node 2 and
        // node 3 into LegalMin. Both MUST block on Actor B's FOR UPDATE locks.
        var updateNode2Task = ExecuteUpdateAsync(
            scenario.Database.MigratorConnectionString,
            """UPDATE public.hd_self_nodes SET "Anchor" = @anchor WHERE "Id" = 2;""",
            recentAnchor
        );
        var updateNode3Task = ExecuteUpdateAsync(
            scenario.Database.MigratorConnectionString,
            """UPDATE public.hd_self_nodes SET "Anchor" = @anchor WHERE "Id" = 3;""",
            recentAnchor
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: """WHERE "Id" = 2"""
        );
        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: """WHERE "Id" = 3"""
        );

        releaseDeleteAction.SetResult();

        var guardOutcome = await guardTask;
        var updatedNode2Rows = await updateNode2Task;
        var updatedNode3Rows = await updateNode3Task;

        guardOutcome.Should().Be(HostDeleteOutcome.Executed);
        updatedNode2Rows.Should().Be(0);
        updatedNode3Rows.Should().Be(0);
        (await scenario.Context.Set<SelfRefNode>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task Tpt_target_with_owned_descendant_cascade_locks_owned_descendants_against_concurrent_child_insert()
    {
        var provider = new StaticRuleProvider(
            ("hd-tpt-owned-base", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-tpt-owned-child",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-1);

        await using var scenario = await CreateFixedClockScenarioAsync<TptOwnedCascadeDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
            seedAsync: async ctx =>
            {
                ctx.Set<TptOwnedLeaf>()
                    .Add(
                        new TptOwnedLeaf
                        {
                            Id = 1,
                            Anchor = oldAnchor,
                            MidNote = "initial",
                            LeafNote = "leaf",
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        var enteredDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        // Actor 1 guards TptOwnedBase row 1 and pauses inside deleteAction after Statement 1 locks
        // and Statement 2 checks complete.
        var guardTask = scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_tptOwnedBaseEntityId, null, 1)],
            async ct =>
            {
                enteredDeleteAction.SetResult();
                await releaseDeleteAction.Task.WaitAsync(ct);
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_tpt_owned_base WHERE "Id" = 1;""",
                    ct
                );
            }
        );

        await enteredDeleteAction.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Actor 2 tries to INSERT a LegalMin-protected child referencing hd_tpt_owned_leaf(1);
        // Actor 3 tries to UPDATE the intermediate owned descendant hd_tpt_owned_mid(1).
        // Both MUST block on Actor 1's FOR UPDATE locks on hd_tpt_owned_mid and hd_tpt_owned_leaf.
        var insertChildTask = ExecuteInsertExpectingSqlStateAsync(
            scenario.Database.MigratorConnectionString,
            """INSERT INTO public.hd_tpt_owned_children ("Id", "LeafId", "Anchor") VALUES (1, 1, @anchor);""",
            recentAnchor
        );
        var updateMidTask = ExecuteUpdateAsync(
            scenario.Database.MigratorConnectionString,
            """UPDATE public.hd_tpt_owned_mid SET "MidNote" = 'concurrent' WHERE "Id" = 1;"""
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: "hd_tpt_owned_children"
        );
        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: "hd_tpt_owned_mid"
        );

        releaseDeleteAction.SetResult();

        var guardOutcome = await guardTask;
        var insertSqlState = await insertChildTask;
        var updatedMidRows = await updateMidTask;

        guardOutcome.Should().Be(HostDeleteOutcome.Executed);
        insertSqlState.Should().Be(PostgresErrorCodes.ForeignKeyViolation);
        updatedMidRows.Should().Be(0);
        (await scenario.Context.Set<TptOwnedChild>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task MultiTenant_tenantless_parent_cascading_to_tenanted_children_with_ValueConverter_enforces_per_tenant_LegalMin()
    {
        var tenantA = Guid.Parse("77000000-0000-0000-0000-000000000101");
        var tenantB = Guid.Parse("77000000-0000-0000-0000-000000000102");
        var received = new ConcurrentQueue<RetentionResolutionContext>();

        var provider = CreatePerTenantCascadeRuleProvider(
            "hd-mt-child",
            tenantA,
            tenantB,
            received
        );

        await using var scenario = await CreateFixedClockScenarioAsync<MtCascadeDbContext>(
            provider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                var oldAnchor = _fixedNow.AddDays(-120);
                // Parent 1: tenantA child inside 30d LegalMin (-10d), tenantB child past 90d
                // (-100d) -> Protected
                // Parent 2: tenantA child past 30d (-45d), tenantB child inside 90d (-45d) ->
                // Protected
                // Parent 3: tenantA child past 30d (-45d), tenantB child past 90d (-100d) ->
                // Executed
                ctx.Set<MtTenantlessParent>()
                    .AddRange([
                        new MtTenantlessParent { Id = 1, Anchor = oldAnchor },
                        new MtTenantlessParent { Id = 2, Anchor = oldAnchor },
                        new MtTenantlessParent { Id = 3, Anchor = oldAnchor },
                    ]);
                ctx.Set<MtTenantedChild>()
                    .AddRange([
                        new MtTenantedChild
                        {
                            Id = 1,
                            ParentId = 1,
                            TenantId = tenantA,
                            Anchor = _fixedNow.AddDays(-10),
                        },
                        new MtTenantedChild
                        {
                            Id = 2,
                            ParentId = 1,
                            TenantId = tenantB,
                            Anchor = _fixedNow.AddDays(-100),
                        },
                        new MtTenantedChild
                        {
                            Id = 3,
                            ParentId = 2,
                            TenantId = tenantA,
                            Anchor = _fixedNow.AddDays(-45),
                        },
                        new MtTenantedChild
                        {
                            Id = 4,
                            ParentId = 2,
                            TenantId = tenantB,
                            Anchor = _fixedNow.AddDays(-45),
                        },
                        new MtTenantedChild
                        {
                            Id = 5,
                            ParentId = 3,
                            TenantId = tenantA,
                            Anchor = _fixedNow.AddDays(-45),
                        },
                        new MtTenantedChild
                        {
                            Id = 6,
                            ParentId = 3,
                            TenantId = tenantB,
                            Anchor = _fixedNow.AddDays(-100),
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_mtParentEntityId, null, 1));
        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_mtParentEntityId, null, 2));
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_mtParentEntityId, null, 3),
            """DELETE FROM public.hd_mt_parents WHERE "Id" = 3;"""
        );

        received.Where(c => c.Category == "hd-mt-child").Should().NotContain(c => c.Tenant == null);
        received
            .Should()
            .Contain(c =>
                c.Category == "hd-mt-child" && c.Tenant != null && c.Tenant.Id == tenantA
            );
        received
            .Should()
            .Contain(c =>
                c.Category == "hd-mt-child" && c.Tenant != null && c.Tenant.Id == tenantB
            );

        var remainingParents = await scenario
            .Context.Set<MtTenantlessParent>()
            .AsNoTracking()
            .OrderBy(p => p.Id)
            .Select(p => p.Id)
            .ToListAsync();
        remainingParents.Should().Equal([1, 2]);
    }

    [Fact]
    public async Task MultiTenant_tenantless_parent_cascading_to_tenanted_children_with_strongly_typed_Guid_ValueConverter_enforces_per_tenant_LegalMin()
    {
        var tenantA = Guid.Parse("77000000-0000-0000-0000-000000000201");
        var tenantB = Guid.Parse("77000000-0000-0000-0000-000000000202");

        var provider = CreatePerTenantCascadeRuleProvider("hd-mt-strong-child", tenantA, tenantB);

        await using var scenario =
            await CreateFixedClockScenarioAsync<MtStrongTenantCascadeDbContext>(
                provider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async ctx =>
                {
                    var oldAnchor = _fixedNow.AddDays(-120);
                    ctx.Set<MtStrongTenantParent>()
                        .AddRange([
                            new MtStrongTenantParent { Id = 1, Anchor = oldAnchor },
                            new MtStrongTenantParent { Id = 2, Anchor = oldAnchor },
                            new MtStrongTenantParent { Id = 3, Anchor = oldAnchor },
                        ]);
                    ctx.Set<MtStrongTenantChild>()
                        .AddRange([
                            new MtStrongTenantChild
                            {
                                Id = 1,
                                ParentId = 1,
                                TenantId = new StrongTenantId(tenantA),
                                Anchor = _fixedNow.AddDays(-10),
                            },
                            new MtStrongTenantChild
                            {
                                Id = 2,
                                ParentId = 1,
                                TenantId = new StrongTenantId(tenantB),
                                Anchor = _fixedNow.AddDays(-100),
                            },
                            new MtStrongTenantChild
                            {
                                Id = 3,
                                ParentId = 2,
                                TenantId = new StrongTenantId(tenantA),
                                Anchor = _fixedNow.AddDays(-45),
                            },
                            new MtStrongTenantChild
                            {
                                Id = 4,
                                ParentId = 2,
                                TenantId = new StrongTenantId(tenantB),
                                Anchor = _fixedNow.AddDays(-45),
                            },
                            new MtStrongTenantChild
                            {
                                Id = 5,
                                ParentId = 3,
                                TenantId = new StrongTenantId(tenantA),
                                Anchor = _fixedNow.AddDays(-45),
                            },
                            new MtStrongTenantChild
                            {
                                Id = 6,
                                ParentId = 3,
                                TenantId = new StrongTenantId(tenantB),
                                Anchor = _fixedNow.AddDays(-100),
                            },
                        ]);
                    await ctx.SaveChangesAsync();
                }
            );

        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_mtStrongParentEntityId, null, 1)
        );
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_mtStrongParentEntityId, null, 2)
        );
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_mtStrongParentEntityId, null, 3),
            """DELETE FROM public.hd_mt_strong_parents WHERE "Id" = 3;"""
        );

        var remainingParents = await scenario
            .Context.Set<MtStrongTenantParent>()
            .AsNoTracking()
            .OrderBy(p => p.Id)
            .Select(p => p.Id)
            .ToListAsync();
        remainingParents.Should().Equal([1, 2]);
    }

    [Fact]
    public async Task Multi_table_cascade_cycle_protects_held_and_LegalMin_descendants_beyond_depth_2_and_executes_when_unprotected()
    {
        var provider = new StaticRuleProvider(
            (
                "hd-cyc-a",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-cyc-b",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario = await CreateFixedClockScenarioAsync<CyclicCascadeDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                // Chain 1 (a1 -> b1 -> a2 -> b2 -> a3): a3 will be held at depth 4
                // Chain 2 (a11 -> b11 -> a12 -> b12 -> a13): a13 inside LegalMin at depth 4
                // Chain 3 (a21 -> b21 -> a22 -> b22 -> a23): unprotected -> Executed
                // Chain 4 (a31 <-> b31): true data cycle, unprotected -> terminates and Executed
                ctx.Set<CycNodeA>()
                    .AddRange([
                        new CycNodeA { Id = 1, Anchor = oldAnchor },
                        new CycNodeA { Id = 11, Anchor = oldAnchor },
                        new CycNodeA { Id = 21, Anchor = oldAnchor },
                        new CycNodeA { Id = 31, Anchor = oldAnchor },
                    ]);
                await ctx.SaveChangesAsync();

                ctx.Set<CycNodeB>()
                    .AddRange([
                        new CycNodeB
                        {
                            Id = 1,
                            AId = 1,
                            Anchor = oldAnchor,
                        },
                        new CycNodeB
                        {
                            Id = 11,
                            AId = 11,
                            Anchor = oldAnchor,
                        },
                        new CycNodeB
                        {
                            Id = 21,
                            AId = 21,
                            Anchor = oldAnchor,
                        },
                        new CycNodeB
                        {
                            Id = 31,
                            AId = 31,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();

                await ExecuteSqlAsync(
                    ctx,
                    """UPDATE public.hd_cyc_a SET "BId" = 31 WHERE "Id" = 31;"""
                );

                ctx.Set<CycNodeA>()
                    .AddRange([
                        new CycNodeA
                        {
                            Id = 2,
                            BId = 1,
                            Anchor = oldAnchor,
                        },
                        new CycNodeA
                        {
                            Id = 12,
                            BId = 11,
                            Anchor = oldAnchor,
                        },
                        new CycNodeA
                        {
                            Id = 22,
                            BId = 21,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();

                ctx.Set<CycNodeB>()
                    .AddRange([
                        new CycNodeB
                        {
                            Id = 2,
                            AId = 2,
                            Anchor = oldAnchor,
                        },
                        new CycNodeB
                        {
                            Id = 12,
                            AId = 12,
                            Anchor = oldAnchor,
                        },
                        new CycNodeB
                        {
                            Id = 22,
                            AId = 22,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();

                ctx.Set<CycNodeA>()
                    .AddRange([
                        new CycNodeA
                        {
                            Id = 3,
                            BId = 2,
                            Anchor = oldAnchor,
                        },
                        new CycNodeA
                        {
                            Id = 13,
                            BId = 12,
                            Anchor = recentAnchor,
                        },
                        new CycNodeA
                        {
                            Id = 23,
                            BId = 22,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        var hold = await scenario.PlaceHoldAsync(
            RetainedRow.ForKey(_cycAEntityId, null, 3),
            "held row at depth 4 of A->B->A cycle"
        );
        hold.Should().Be(PlaceHoldOutcome.Placed);

        // Chain 1: held at a3 -> Protected
        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_cycAEntityId, null, 1));

        // Chain 2: LegalMin at a13 -> Protected
        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_cycAEntityId, null, 11));

        // Chain 3: unprotected 5-node chain -> Executed
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_cycAEntityId, null, 21),
            """DELETE FROM public.hd_cyc_a WHERE "Id" = 21;"""
        );

        // Chain 4: true data cycle a31 <-> b31 -> terminates and Executed
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_cycAEntityId, null, 31),
            """DELETE FROM public.hd_cyc_a WHERE "Id" = 31;"""
        );

        var remainingA = await scenario
            .Context.Set<CycNodeA>()
            .AsNoTracking()
            .OrderBy(a => a.Id)
            .Select(a => a.Id)
            .ToListAsync();
        remainingA.Should().Equal([1, 2, 3, 11, 12, 13]);
    }

    [Fact]
    public async Task Multi_table_cascade_cycle_locks_concurrently_updated_and_inserted_descendants_and_emits_ordered_FOR_UPDATE()
    {
        var provider = new StaticRuleProvider(
            (
                "hd-cyc-a",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-cyc-b",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var updatedOldAnchor = _fixedNow.AddDays(-59);
        var recentAnchor = _fixedNow.AddDays(-1);

        await using var scenario = await CreateFixedClockScenarioAsync<CyclicCascadeDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
            seedAsync: async ctx =>
            {
                ctx.Set<CycNodeA>()
                    .AddRange([
                        new CycNodeA { Id = 1, Anchor = oldAnchor },
                        new CycNodeA { Id = 10, Anchor = oldAnchor },
                    ]);
                await ctx.SaveChangesAsync();

                ctx.Set<CycNodeB>()
                    .AddRange([
                        new CycNodeB
                        {
                            Id = 1,
                            AId = 1,
                            Anchor = oldAnchor,
                        },
                        new CycNodeB
                        {
                            Id = 10,
                            AId = 10,
                            Anchor = oldAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();

                ctx.Set<CycNodeA>()
                    .Add(
                        new CycNodeA
                        {
                            Id = 11,
                            BId = 10,
                            Anchor = oldAnchor,
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        // Actor A updates b1 (moving its ctid on commit) and inserts a2 -> b2 under b1, holding its
        // transaction open so Actor B's first cyclic findCmd sees only b1 at its old ctid and
        // blocks in LockCyclicCascadeAsync waiting for Actor A.
        await using var actorAConn = new NpgsqlConnection(
            scenario.Database.MigratorConnectionString
        );
        await actorAConn.OpenAsync();
        await using var actorATx = await actorAConn.BeginTransactionAsync();

        await using (
            var updateB1 = new NpgsqlCommand(
                """UPDATE public.hd_cyc_b SET "Anchor" = @anchor WHERE "Id" = 1;""",
                actorAConn,
                actorATx
            )
        )
        {
            updateB1.Parameters.AddWithValue("anchor", updatedOldAnchor);
            (await updateB1.ExecuteNonQueryAsync()).Should().Be(1);
        }

        await using (
            var insertA2 = new NpgsqlCommand(
                """INSERT INTO public.hd_cyc_a ("Id", "BId", "Anchor") VALUES (2, 1, @anchor);""",
                actorAConn,
                actorATx
            )
        )
        {
            insertA2.Parameters.AddWithValue("anchor", oldAnchor);
            (await insertA2.ExecuteNonQueryAsync()).Should().Be(1);
        }

        await using (
            var insertB2 = new NpgsqlCommand(
                """INSERT INTO public.hd_cyc_b ("Id", "AId", "Anchor") VALUES (2, 2, @anchor);""",
                actorAConn,
                actorATx
            )
        )
        {
            insertB2.Parameters.AddWithValue("anchor", oldAnchor);
            (await insertB2.ExecuteNonQueryAsync()).Should().Be(1);
        }

        var enteredDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDeleteAction = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var guardTask = scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_cycAEntityId, null, 1)],
            async ct =>
            {
                enteredDeleteAction.SetResult();
                await releaseDeleteAction.Task.WaitAsync(ct);
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_cyc_a WHERE "Id" = 1;""",
                    ct
                );
            }
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(scenario.Database.AdminConnectionString);
        enteredDeleteAction.Task.IsCompleted.Should().BeFalse();

        // Commit Actor A: b1's ctid has moved and a2 -> b2 are now visible. Actor B's fixpoint loop
        // must re-discover and lock b1 (new ctid), a2, and b2 before Statement 2 and deleteAction.
        await actorATx.CommitAsync();

        await enteredDeleteAction.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // While Actor B pauses inside deleteAction, Actors C, D, and E try to extend b1, a2, and b2
        // into LegalMin. All three MUST block on Actor B's FOR UPDATE locks.
        var updateB1Task = ExecuteUpdateAsync(
            scenario.Database.MigratorConnectionString,
            """UPDATE public.hd_cyc_b SET "Anchor" = @anchor WHERE "Id" = 1;""",
            recentAnchor
        );
        var updateA2Task = ExecuteUpdateAsync(
            scenario.Database.MigratorConnectionString,
            """UPDATE public.hd_cyc_a SET "Anchor" = @anchor WHERE "Id" = 2;""",
            recentAnchor
        );
        var updateB2Task = ExecuteUpdateAsync(
            scenario.Database.MigratorConnectionString,
            """UPDATE public.hd_cyc_b SET "Anchor" = @anchor WHERE "Id" = 2;""",
            recentAnchor
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: """hd_cyc_b%WHERE "Id" = 1"""
        );
        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: """hd_cyc_a%WHERE "Id" = 2"""
        );
        await PgLockWaiter.WaitForBlockedBackendAsync(
            scenario.Database.AdminConnectionString,
            querySubstring: """hd_cyc_b%WHERE "Id" = 2"""
        );

        releaseDeleteAction.SetResult();

        var guardOutcome = await guardTask;
        var updatedB1Rows = await updateB1Task;
        var updatedA2Rows = await updateA2Task;
        var updatedB2Rows = await updateB2Task;

        guardOutcome.Should().Be(HostDeleteOutcome.Executed);
        updatedB1Rows.Should().Be(0);
        updatedA2Rows.Should().Be(0);
        updatedB2Rows.Should().Be(0);

        // Also assert StatementLogCapture emits deterministic ORDER BY before FOR UPDATE on both
        // cycle node tables in ascending node_id order (hd_cyc_a before hd_cyc_b).
        var statements = await RunWithStatementCaptureAsync<CyclicCascadeDbContext>(
            scenario.Database.MigratorConnectionString,
            provider,
            o => o.SingleTenant(),
            (sp, dbContext) =>
                AssertExecutedDeleteAsync(
                    sp.GetRequiredService<IHostDeleteGuard>(),
                    dbContext,
                    RetainedRow.ForKey(_cycAEntityId, null, 10),
                    """DELETE FROM public.hd_cyc_a WHERE "Id" = 10;"""
                )
        );
        var lockAIndex = statements
            .Select((s, i) => (s, i))
            .FirstOrDefault(x =>
                x.s.Contains("hd_cyc_a", StringComparison.Ordinal)
                && x.s.Contains("ORDER BY lock_t.tableoid, lock_t.ctid", StringComparison.Ordinal)
                && x.s.Contains("FOR UPDATE OF lock_t", StringComparison.Ordinal)
            );
        var lockBIndex = statements
            .Select((s, i) => (s, i))
            .FirstOrDefault(x =>
                x.s.Contains("hd_cyc_b", StringComparison.Ordinal)
                && x.s.Contains("ORDER BY lock_t.tableoid, lock_t.ctid", StringComparison.Ordinal)
                && x.s.Contains("FOR UPDATE OF lock_t", StringComparison.Ordinal)
            );

        lockAIndex.s.Should().NotBeNull();
        lockBIndex.s.Should().NotBeNull();
        lockAIndex.i.Should().BeLessThan(lockBIndex.i);
    }

    [Fact]
    public async Task Multi_table_cascade_cycle_with_TPT_descendant_locks_TPT_ancestor_against_concurrent_anchor_update()
    {
        var provider = new StaticRuleProvider(
            (
                "hd-cyc-tpt-a",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-cyc-tpt-b-leaf",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-1);

        await using var scenario = await CreateFixedClockScenarioAsync<CyclicTptCascadeDbContext>(
            provider,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
            seedAsync: async ctx =>
            {
                ctx.Set<CycTptNodeA>()
                    .AddRange([
                        new CycTptNodeA { Id = 1, Anchor = oldAnchor },
                        new CycTptNodeA { Id = 2, Anchor = oldAnchor },
                    ]);
                await ctx.SaveChangesAsync();

                ctx.Set<CycTptNodeBLeaf>()
                    .AddRange([
                        new CycTptNodeBLeaf
                        {
                            Id = 1,
                            AId = 1,
                            Anchor = oldAnchor,
                            LeafNote = "row-1",
                        },
                        new CycTptNodeBLeaf
                        {
                            Id = 2,
                            AId = 2,
                            Anchor = oldAnchor,
                            LeafNote = "row-2",
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        // Actor A updates the TPT ancestor table hd_cyc_tpt_b_base(1) to bring b1 inside LegalMin,
        // holding its transaction open.
        await using var actorAConn = new NpgsqlConnection(
            scenario.Database.MigratorConnectionString
        );
        await actorAConn.OpenAsync();
        await using var actorATx = await actorAConn.BeginTransactionAsync();

        await using (
            var updateAncestor = new NpgsqlCommand(
                """UPDATE public.hd_cyc_tpt_b_base SET "Anchor" = @anchor WHERE "Id" = 1;""",
                actorAConn,
                actorATx
            )
        )
        {
            updateAncestor.Parameters.AddWithValue("anchor", recentAnchor);
            (await updateAncestor.ExecuteNonQueryAsync()).Should().Be(1);
        }

        // Actor B runs IHostDeleteGuard on a1. LockCyclicCascadeAsync locks hd_cyc_tpt_b_leaf(1)
        // and then MUST block in LockTptDescendantAncestorsAsync waiting on hd_cyc_tpt_b_base(1).
        var deleteRuns = 0;
        var guardTask = scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_cycTptAEntityId, null, 1)],
            async ct =>
            {
                deleteRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_cyc_tpt_a WHERE "Id" = 1;""",
                    ct
                );
            }
        );

        await PgLockWaiter.WaitForBlockedBackendAsync(scenario.Database.AdminConnectionString);
        guardTask.IsCompleted.Should().BeFalse();
        deleteRuns.Should().Be(0);

        // Commit Actor A: Actor B unblocks, re-evaluates Statement 2 in a fresh READ COMMITTED
        // snapshot, sees Anchor = recentAnchor on hd_cyc_tpt_b_base(1), and returns Protected.
        await actorATx.CommitAsync();

        var protectedOutcome = await guardTask;
        protectedOutcome.Should().Be(HostDeleteOutcome.Protected);
        deleteRuns.Should().Be(0);

        // On unprotected pair a2 -> b2, verify StatementLogCapture records the ordered TPT ancestor
        // lock query on hd_cyc_tpt_b_base.
        var statements = await RunWithStatementCaptureAsync<CyclicTptCascadeDbContext>(
            scenario.Database.MigratorConnectionString,
            provider,
            o => o.SingleTenant(),
            (sp, dbContext) =>
                AssertExecutedDeleteAsync(
                    sp.GetRequiredService<IHostDeleteGuard>(),
                    dbContext,
                    RetainedRow.ForKey(_cycTptAEntityId, null, 2),
                    """DELETE FROM public.hd_cyc_tpt_a WHERE "Id" = 2;"""
                )
        );
        statements
            .Should()
            .Contain(s =>
                s.Contains("hd_cyc_tpt_b_leaf", StringComparison.Ordinal)
                && s.Contains("hd_cyc_tpt_b_base", StringComparison.Ordinal)
                && s.Contains(
                    "ORDER BY lock_t.tableoid, lock_t.ctid FOR UPDATE OF da0",
                    StringComparison.Ordinal
                )
            );
    }

    [Fact]
    public async Task Dual_marked_TPH_and_TPT_base_keys_enforce_derived_subtype_LegalMin_including_tenantless_base_to_tenanted_subtype()
    {
        var tenantA = Guid.Parse("77000000-0000-0000-0000-000000000201");
        var tenantB = Guid.Parse("77000000-0000-0000-0000-000000000202");

        var singleTenantProvider = new StaticRuleProvider(
            ("hd-dual-tph-base", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-dual-tph-derived",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            ("hd-dual-tpt-base", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-dual-tpt-derived",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario = await CreateFixedClockScenarioAsync<DualMarkedDbContext>(
            singleTenantProvider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<DualTphDerived>()
                    .AddRange([
                        new DualTphDerived { Id = 1, Anchor = recentAnchor },
                        new DualTphDerived { Id = 2, Anchor = oldAnchor },
                    ]);
                ctx.Set<DualTptDerived>()
                    .AddRange([
                        new DualTptDerived
                        {
                            Id = 1,
                            Anchor = recentAnchor,
                            DerivedNote = "recent",
                        },
                        new DualTptDerived
                        {
                            Id = 2,
                            Anchor = oldAnchor,
                            DerivedNote = "old",
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        // Dual-marked TPH: caller targets Base.EntityId, row is Derived
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_dualTphBaseEntityId, null, 1)
        );
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_dualTphBaseEntityId, null, 2),
            """DELETE FROM public.hd_dual_tph WHERE "Id" = 2;"""
        );

        // Dual-marked TPT: caller targets Base.EntityId, row is Derived
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_dualTptBaseEntityId, null, 1)
        );
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_dualTptBaseEntityId, null, 2),
            """DELETE FROM public.hd_dual_tpt_base WHERE "Id" = 2;"""
        );

        // MultiTenant tenantless dual-marked TPT base resolving to tenanted derived subtype
        var mtProvider = new DelegateRuleProvider(ctx =>
        {
            if (
                ctx.Category == "hd-dual-tpt-mt-derived"
                && (ctx.Tenant?.Id == tenantA || ctx.Tenant is null)
            )
            {
                return new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                );
            }

            if (ctx.Category == "hd-dual-tpt-mt-derived" && ctx.Tenant?.Id == tenantB)
            {
                return new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.Zero
                );
            }

            return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge);
        });

        await using var mtScenario = await CreateFixedClockScenarioAsync<DualMarkedMtTptDbContext>(
            mtProvider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                ctx.Set<DualTptMtDerived>()
                    .AddRange([
                        new DualTptMtDerived
                        {
                            Id = 1,
                            TenantId = tenantA,
                            Anchor = recentAnchor,
                        },
                        new DualTptMtDerived
                        {
                            Id = 2,
                            TenantId = tenantB,
                            Anchor = recentAnchor,
                        },
                        new DualTptMtDerived
                        {
                            Id = 3,
                            TenantId = null,
                            Anchor = recentAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        await AssertProtectedAsync(
            mtScenario.Guard,
            RetainedRow.ForKey(_dualTptMtBaseEntityId, null, 1)
        );
        await AssertExecutedDeleteAsync(
            mtScenario.Guard,
            mtScenario.Context,
            RetainedRow.ForKey(_dualTptMtBaseEntityId, null, 2),
            """DELETE FROM public.hd_dual_tpt_mt_base WHERE "Id" = 2;"""
        );

        // Dual-marked tenantless TPT base falling back to a tenanted subtype row with NULL TenantId
        // must still invoke ResolveTenantLegalMinCutoff(null) and enforce the null-tenant LegalMin.
        await AssertProtectedAsync(
            mtScenario.Guard,
            RetainedRow.ForKey(_dualTptMtBaseEntityId, null, 3)
        );

        await mtScenario.Context.Database.ExecuteSqlRawAsync(
            """UPDATE public.hd_dual_tpt_mt_base SET "Anchor" = @old WHERE "Id" = 3;""",
            new NpgsqlParameter("old", oldAnchor)
        );
        await AssertExecutedDeleteAsync(
            mtScenario.Guard,
            mtScenario.Context,
            RetainedRow.ForKey(_dualTptMtBaseEntityId, null, 3),
            """DELETE FROM public.hd_dual_tpt_mt_base WHERE "Id" = 3;"""
        );
    }

    [Fact]
    public async Task Flat_and_recursive_TPT_cascade_locks_emit_deterministic_ORDER_BY_before_FOR_UPDATE()
    {
        var provider = new StaticRuleProvider(
            ("hd-order-parent", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-order-flat-child",
                new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
            ),
            ("hd-order-tpt-leaf", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );

        var oldAnchor = _fixedNow.AddDays(-60);

        await using var scenario = await CreateFixedClockScenarioAsync<CascadeOrderLockDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<OrderLockParent>()
                    .AddRange([
                        new OrderLockParent
                        {
                            Id = 1,
                            ParentId = null,
                            Anchor = oldAnchor,
                        },
                        new OrderLockParent
                        {
                            Id = 2,
                            ParentId = 1,
                            Anchor = oldAnchor,
                        },
                    ]);
                ctx.Set<OrderLockFlatChild>()
                    .Add(
                        new OrderLockFlatChild
                        {
                            Id = 1,
                            ParentId = 1,
                            Anchor = oldAnchor,
                        }
                    );
                ctx.Set<OrderLockTptLeaf>()
                    .Add(
                        new OrderLockTptLeaf
                        {
                            Id = 1,
                            ParentId = 2,
                            Anchor = oldAnchor,
                            LeafNote = "leaf",
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        var statements = await RunWithStatementCaptureAsync<CascadeOrderLockDbContext>(
            scenario.Database.MigratorConnectionString,
            provider,
            o => o.SingleTenant(),
            (sp, dbContext) =>
                AssertExecutedDeleteAsync(
                    sp.GetRequiredService<IHostDeleteGuard>(),
                    dbContext,
                    RetainedRow.ForKey(_orderParentEntityId, null, 1),
                    """DELETE FROM public.hd_order_parents WHERE "Id" = 1;"""
                )
        );

        // Unified cascade walker on hd_order_flat_children must emit ORDER BY lock_t.tableoid,
        // lock_t.ctid before FOR UPDATE OF lock_t.
        statements
            .Should()
            .Contain(s =>
                s.Contains("hd_order_flat_children", StringComparison.Ordinal)
                && s.Contains("ORDER BY lock_t.tableoid, lock_t.ctid", StringComparison.Ordinal)
                && s.Contains("FOR UPDATE OF lock_t", StringComparison.Ordinal)
            );

        // Unified cascade walker TPT ancestor lock on hd_order_tpt_leaf ->
        // hd_order_tpt_base must emit ORDER BY lock_t.tableoid, lock_t.ctid FOR UPDATE OF da0.
        statements
            .Should()
            .Contain(s =>
                s.Contains("hd_order_tpt_leaf", StringComparison.Ordinal)
                && s.Contains("hd_order_tpt_base", StringComparison.Ordinal)
                && s.Contains(
                    "ORDER BY lock_t.tableoid, lock_t.ctid FOR UPDATE OF da0",
                    StringComparison.Ordinal
                )
            );
    }

    [Fact]
    public void ResolveOwningPhysicalTable_and_ResolvePhysicalTable_throw_when_table_is_unmapped()
    {
        var pkCol = new ColumnMetadata("Id", typeof(int), "integer", null);
        var anchorCol = new ColumnMetadata("Anchor", typeof(DateTimeOffset), "timestamptz", null);
        var mappedTable = new PhysicalTableTarget(
            "public",
            "existing_table",
            [pkCol],
            anchorCol,
            null
        );

        var entity = new RetainedEntityMetadata(
            EntityType: typeof(SimpleRow),
            EntityId: _simpleRowEntityId,
            Category: "hd-simple",
            TableName: "missing_owning_table",
            Schema: "public",
            PrimaryKeyColumns: [pkCol],
            AnchorColumn: anchorCol,
            TenantColumn: null,
            IsTenantless: true,
            MappingKind: EntityMappingKind.Plain,
            PhysicalTables: [mappedTable],
            TphFilter: null,
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        Action resolveOwning = () =>
            PostgresHostDeleteGuardStore.ResolveOwningPhysicalTable(entity);
        resolveOwning
            .Should()
            .Throw<InvalidOperationException>()
            .WithMessage("*missing_owning_table*");

        Action resolvePhysical = () =>
            PostgresHostDeleteGuardStore.ResolvePhysicalTable(entity, "public", "unmapped_table");
        resolvePhysical.Should().Throw<InvalidOperationException>().WithMessage("*unmapped_table*");
    }

    [Fact]
    public async Task MultiTenant_explicit_tenant_mixed_batch_and_tenantless_intermediate_enforce_per_tenant_LegalMin()
    {
        var ukTenantId = Guid.Parse("77000000-0000-0000-0000-000000000201");
        var usTenantId = Guid.Parse("77000000-0000-0000-0000-000000000202");
        var ukTenant = new TenantContext(
            ukTenantId,
            "UK",
            new Dictionary<string, string> { ["tier"] = "regulated" }
        );

        var provider = new DelegateRuleProvider(ctx =>
        {
            if (ctx.Category == "hd-f1-child")
            {
                var legalMin =
                    ctx.Tenant?.Id == usTenantId
                        ? RetentionPeriod.FromDays(60)
                        : RetentionPeriod.FromDays(5);
                return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge, legalMin);
            }

            return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge);
        });

        var oldAnchor = _fixedNow.AddDays(-90);
        var midAnchor = _fixedNow.AddDays(-20);

        await using var scenario =
            await CreateFixedClockScenarioAsync<MultiTenantIntermediateDbContext>(
                provider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async ctx =>
                {
                    ctx.Set<F1TenantlessParent>()
                        .Add(new F1TenantlessParent { Id = 1, Anchor = oldAnchor });
                    ctx.Set<F1TenantedParent>()
                        .Add(
                            new F1TenantedParent
                            {
                                Id = 1,
                                TenantId = ukTenantId,
                                Anchor = oldAnchor,
                            }
                        );
                    ctx.Set<F1TenantlessMid>()
                        .Add(
                            new F1TenantlessMid
                            {
                                Id = 1,
                                TenantedParentId = 1,
                                Anchor = oldAnchor,
                            }
                        );
                    ctx.Set<F1TenantedChild>()
                        .AddRange([
                            new F1TenantedChild
                            {
                                Id = 1,
                                TenantId = usTenantId,
                                TenantlessParentId = 1,
                                Anchor = midAnchor,
                            },
                            new F1TenantedChild
                            {
                                Id = 2,
                                TenantId = usTenantId,
                                TenantlessMidId = 1,
                                Anchor = midAnchor,
                            },
                        ]);
                    await ctx.SaveChangesAsync();
                }
            );

        // 1) Explicit ukTenant passed alongside tenantless parent: US child (20 days old < 60d US
        // LegalMin) must protect the delete even though UK LegalMin is only 5 days.
        var explicitOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_f1TlParentEntityId, null, 1)],
            _ => throw new InvalidOperationException("must not run"),
            ukTenant
        );
        explicitOutcome.Should().Be(HostDeleteOutcome.Protected);

        // 2) Tenanted UK parent cascading through tenantless intermediate to US grandchild:
        // US grandchild (20 days old < 60d US LegalMin) must protect the delete.
        var midOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_f1MtParentEntityId, ukTenantId, 1)],
            _ => throw new InvalidOperationException("must not run"),
            ukTenant
        );
        midOutcome.Should().Be(HostDeleteOutcome.Protected);

        // Move both US children past 60d LegalMin -> both deletes now execute.
        await scenario.Context.Database.ExecuteSqlRawAsync(
            """UPDATE public.hd_f1_children SET "Anchor" = @anchor;""",
            new NpgsqlParameter("anchor", oldAnchor)
        );

        var executedOutcome = await scenario.Guard.ExecuteAsync(
            [
                RetainedRow.ForKey(_f1TlParentEntityId, null, 1),
                RetainedRow.ForKey(_f1MtParentEntityId, ukTenantId, 1),
            ],
            async ct =>
            {
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_f1_tl_parents WHERE "Id" = 1;""",
                    ct
                );
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_f1_mt_parents WHERE "Id" = 1;""",
                    ct
                );
            },
            ukTenant
        );
        executedOutcome.Should().Be(HostDeleteOutcome.Executed);

        // 3) Dual-marked tenantless TPT base with explicit ukTenant targeting a US derived row:
        // must lock without filtering by ukTenantId and protect under US LegalMin.
        var tptProvider = new DelegateRuleProvider(ctx =>
        {
            if (ctx.Category == "hd-dual-tpt-mt-derived")
            {
                var legalMin =
                    ctx.Tenant?.Id == usTenantId
                        ? RetentionPeriod.FromDays(60)
                        : RetentionPeriod.FromDays(5);
                return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge, legalMin);
            }

            return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge);
        });

        await using var tptScenario = await CreateFixedClockScenarioAsync<DualMarkedMtTptDbContext>(
            tptProvider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                ctx.Set<DualTptMtDerived>()
                    .Add(
                        new DualTptMtDerived
                        {
                            Id = 1,
                            TenantId = usTenantId,
                            Anchor = midAnchor,
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        var tptProtected = await tptScenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_dualTptMtBaseEntityId, null, 1)],
            _ => throw new InvalidOperationException("must not run"),
            ukTenant
        );
        tptProtected.Should().Be(HostDeleteOutcome.Protected);
    }

    [Fact]
    public async Task Leaf_partition_attached_ON_DELETE_CASCADE_and_multi_table_cycle_enforce_LegalMin_without_throwing()
    {
        var provider = new StaticRuleProvider(
            ("hd-part-a", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-part-b",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario =
            await CreateFixedClockScenarioAsync<LeafPartitionCascadeDbContext>(provider, o =>
                o.SingleTenant()
            );

        // Replace EF-created plain tables with a partitioned hd_part_b (leaf hd_part_b_p1) and
        // leaf-partition-attached ON DELETE CASCADE cycle: hd_part_b_p1 <-> hd_part_a.
        await ExecuteSqlAsync(
            scenario.Context,
            """
            DROP TABLE IF EXISTS public.hd_part_b CASCADE;
            DROP TABLE IF EXISTS public.hd_part_a CASCADE;

            CREATE TABLE public.hd_part_a (
                "Id" integer NOT NULL PRIMARY KEY,
                "BId" integer NULL,
                "Anchor" timestamptz NOT NULL
            );

            CREATE TABLE public.hd_part_b (
                "Id" integer NOT NULL,
                "AId" integer NULL,
                "Anchor" timestamptz NOT NULL,
                PRIMARY KEY ("Id")
            ) PARTITION BY RANGE ("Id");

            CREATE TABLE public.hd_part_b_p1 PARTITION OF public.hd_part_b
                FOR VALUES FROM (1) TO (1000);

            ALTER TABLE public.hd_part_b_p1
                ADD CONSTRAINT fk_part_b_p1_a
                FOREIGN KEY ("AId") REFERENCES public.hd_part_a ("Id") ON DELETE CASCADE;

            ALTER TABLE public.hd_part_a
                ADD CONSTRAINT fk_part_a_b_p1
                FOREIGN KEY ("BId") REFERENCES public.hd_part_b_p1 ("Id") ON DELETE CASCADE;
            """,
            CancellationToken.None
        );

        // Seed depth-3 cycle across the leaf partition: a1 -> b1 -> a2 -> b2 (inside LegalMin).
        await scenario.Context.Database.ExecuteSqlRawAsync(
            """
            INSERT INTO public.hd_part_a ("Id", "BId", "Anchor") VALUES (1, NULL, @old);
            INSERT INTO public.hd_part_b ("Id", "AId", "Anchor") VALUES (1, 1, @old);
            INSERT INTO public.hd_part_a ("Id", "BId", "Anchor") VALUES (2, 1, @old);
            INSERT INTO public.hd_part_b ("Id", "AId", "Anchor") VALUES (2, 2, @recent);
            """,
            new NpgsqlParameter("old", oldAnchor),
            new NpgsqlParameter("recent", recentAnchor)
        );

        await AssertProtectedAsync(scenario.Guard, RetainedRow.ForKey(_partAEntityId, null, 1));

        // Move b2 past LegalMin -> delete now executes cleanly across the cycle.
        await scenario.Context.Database.ExecuteSqlRawAsync(
            """UPDATE public.hd_part_b SET "Anchor" = @old WHERE "Id" = 2;""",
            new NpgsqlParameter("old", oldAnchor)
        );

        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_partAEntityId, null, 1),
            """DELETE FROM public.hd_part_a WHERE "Id" = 1;"""
        );
    }

    [Fact]
    public async Task Stacked_diamond_cascade_protects_leaf_without_exponential_query_explosion()
    {
        var provider = new StaticRuleProvider(
            ("hd-diam-root", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-diam-leaf",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario = await CreateFixedClockScenarioAsync<StackedDiamondDbContext>(
            provider,
            o => o.SingleTenant()
        );

        // Build k = 4 stacked diamonds (2^4 = 16 distinct paths) between hd_diam_stage_0 and
        // hd_diam_stage_4 through unmarked intermediate tables.
        await ExecuteSqlAsync(
            scenario.Context,
            """
            CREATE TABLE public.hd_diam_0_l (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_0("Id") ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_0_r (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_0("Id") ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_stage_1 (id int PRIMARY KEY, l_id int NULL REFERENCES public.hd_diam_0_l(id) ON DELETE CASCADE, r_id int NULL REFERENCES public.hd_diam_0_r(id) ON DELETE CASCADE);

            CREATE TABLE public.hd_diam_1_l (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_1(id) ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_1_r (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_1(id) ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_stage_2 (id int PRIMARY KEY, l_id int NULL REFERENCES public.hd_diam_1_l(id) ON DELETE CASCADE, r_id int NULL REFERENCES public.hd_diam_1_r(id) ON DELETE CASCADE);

            CREATE TABLE public.hd_diam_2_l (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_2(id) ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_2_r (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_2(id) ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_stage_3 (id int PRIMARY KEY, l_id int NULL REFERENCES public.hd_diam_2_l(id) ON DELETE CASCADE, r_id int NULL REFERENCES public.hd_diam_2_r(id) ON DELETE CASCADE);

            CREATE TABLE public.hd_diam_3_l (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_3(id) ON DELETE CASCADE);
            CREATE TABLE public.hd_diam_3_r (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES public.hd_diam_stage_3(id) ON DELETE CASCADE);

            ALTER TABLE public.hd_diam_stage_4
                ADD CONSTRAINT fk_diam_4_l FOREIGN KEY ("LeftId") REFERENCES public.hd_diam_3_l(id) ON DELETE CASCADE,
                ADD CONSTRAINT fk_diam_4_r FOREIGN KEY ("RightId") REFERENCES public.hd_diam_3_r(id) ON DELETE CASCADE;
            """,
            CancellationToken.None
        );

        await scenario.Context.Database.ExecuteSqlRawAsync(
            """
            INSERT INTO public.hd_diam_stage_0 ("Id", "Anchor") VALUES (1, @old);
            INSERT INTO public.hd_diam_0_l (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_0_r (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_stage_1 (id, l_id, r_id) VALUES (1, 1, 1);
            INSERT INTO public.hd_diam_1_l (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_1_r (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_stage_2 (id, l_id, r_id) VALUES (1, 1, 1);
            INSERT INTO public.hd_diam_2_l (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_2_r (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_stage_3 (id, l_id, r_id) VALUES (1, 1, 1);
            INSERT INTO public.hd_diam_3_l (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_3_r (id, parent_id) VALUES (1, 1);
            INSERT INTO public.hd_diam_stage_4 ("Id", "LeftId", "RightId", "Anchor") VALUES (1, 1, 1, @recent);
            """,
            new NpgsqlParameter("old", oldAnchor),
            new NpgsqlParameter("recent", recentAnchor)
        );

        var capture = new StatementLogCapture(fixture);
        var capturedConnString = capture.BuildCapturedConnectionString(
            scenario.Database.MigratorConnectionString
        );

        await using var sp = BuildServiceProvider<StackedDiamondDbContext>(
            capturedConnString,
            provider,
            o => o.SingleTenant()
        );
        await using var scope = sp.CreateAsyncScope();
        var guard = scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>();
        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        var dbContext = scope.ServiceProvider.GetRequiredService<StackedDiamondDbContext>();

        // LegalMin protects the leaf via one unified cascade_walk graph (not 2^4 path queries).
        var protectedByLegalMin = await guard.ExecuteAsync(
            [RetainedRow.ForKey(_diamRootEntityId, null, 1)],
            _ => throw new InvalidOperationException("must not run")
        );
        protectedByLegalMin.Should().Be(HostDeleteOutcome.Protected);

        var statements = await capture.ReadStatementsAsync();
        var cascadeWalkCount = statements.Count(s =>
            s.Contains("WITH RECURSIVE cascade_walk", StringComparison.Ordinal)
        );
        cascadeWalkCount.Should().BeLessThanOrEqualTo(4);

        // Move leaf past LegalMin, then place a hold on the leaf -> still protected.
        await dbContext.Database.ExecuteSqlRawAsync(
            """UPDATE public.hd_diam_stage_4 SET "Anchor" = @old WHERE "Id" = 1;""",
            new NpgsqlParameter("old", oldAnchor)
        );
        var holdId = Guid.NewGuid();
        var placed = await holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_diamLeafEntityId, null, 1),
                "diamond-leaf-hold"
            )
        );
        placed.Should().Be(PlaceHoldOutcome.Placed);

        var protectedByHold = await guard.ExecuteAsync(
            [RetainedRow.ForKey(_diamRootEntityId, null, 1)],
            _ => throw new InvalidOperationException("must not run")
        );
        protectedByHold.Should().Be(HostDeleteOutcome.Protected);

        // Remove hold -> delete executes cleanly across the stacked diamond.
        await holds.RemoveAsync(holdId);
        var executed = await guard.ExecuteAsync(
            [RetainedRow.ForKey(_diamRootEntityId, null, 1)],
            ct =>
                ExecuteSqlAsync(
                    dbContext,
                    """DELETE FROM public.hd_diam_stage_0 WHERE "Id" = 1;""",
                    ct
                )
        );
        executed.Should().Be(HostDeleteOutcome.Executed);
        (await dbContext.Set<DiamondStage0>().CountAsync()).Should().Be(0);
        (await dbContext.Set<DiamondStage4>().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task Zero_row_execute_runs_deleteAction_inside_execution_scope_and_cohort_transaction_catching_CH001()
    {
        var provider = new StaticRuleProvider(
            ("hd-simple", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );
        var oldAnchor = _fixedNow.AddDays(-60);
        var executionScope = new RecordingExecutionScope();

        await using var scenario = await OracleScenario.CreateAsync<SimpleRowDbContext>(
            fixture,
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>()
                    .AddRange([
                        new SimpleRow { Id = 1, Anchor = oldAnchor },
                        new SimpleRow { Id = 2, Anchor = oldAnchor },
                    ]);
                await ctx.SaveChangesAsync();
            },
            extraRegistrations: services =>
            {
                services.Replace(
                    ServiceDescriptor.Singleton<TimeProvider>(new FakeTimeProvider(_fixedNow))
                );
                services.Replace(
                    ServiceDescriptor.Singleton<IRetentionExecutionScope>(executionScope)
                );
            }
        );

        var holdId = Guid.NewGuid();
        var placed = await scenario.Holds.PlaceAsync(
            new PlaceHoldRequest(
                holdId,
                RetainedRow.ForKey(_simpleRowEntityId, null, 2),
                "zero-row-ch001"
            )
        );
        placed.Should().Be(PlaceHoldOutcome.Placed);

        var scopesBefore = executionScope.Contexts.Count;

        // deleteAction deletes unheld row 1, then attempts to delete held row 2 which raises
        // CH001; Cohort's transaction rolls back row 1's delete and returns Protected.
        var protectedOutcome = await scenario.Guard.ExecuteAsync([], async ct =>
        {
            await ExecuteSqlAsync(
                scenario.Context,
                """DELETE FROM public.hd_simple WHERE "Id" = 1;""",
                ct
            );
            await ExecuteSqlAsync(
                scenario.Context,
                """DELETE FROM public.hd_simple WHERE "Id" = 2;""",
                ct
            );
        });

        protectedOutcome.Should().Be(HostDeleteOutcome.Protected);
        executionScope
            .Contexts.Skip(scopesBefore)
            .Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));
        (await scenario.Context.Set<SimpleRow>().AsNoTracking().CountAsync()).Should().Be(2);

        await scenario.Holds.RemoveAsync(holdId);
        var executedOutcome = await scenario.Guard.ExecuteAsync([], ct =>
            ExecuteSqlAsync(
                scenario.Context,
                """DELETE FROM public.hd_simple WHERE "Id" IN (1, 2);""",
                ct
            )
        );
        executedOutcome.Should().Be(HostDeleteOutcome.Executed);
        (await scenario.Context.Set<SimpleRow>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task Null_tenant_cascade_descendant_and_same_tenant_context_jurisdiction_are_enforced_by_LegalMin()
    {
        var tenant1 = Guid.Parse("77000000-0000-0000-0000-000000000301");
        var ukTenant = new TenantContext(
            tenant1,
            "UK",
            new Dictionary<string, string> { ["tier"] = "regulated" }
        );
        var plainTenant = new TenantContext(tenant1);

        var provider = new DelegateRuleProvider(ctx =>
            ctx.Category switch
            {
                "hd-nt-parent" => new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
                // NULL-tenant descendant rows resolve with Tenant == null -> 30-day LegalMin.
                "hd-nt-child" when ctx.Tenant is null => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                ),
                // Same-tenant UK descendant rows preserve Jurisdiction/Tags -> 30-day LegalMin.
                "hd-nt-child"
                    when ctx.Tenant?.Jurisdiction == "UK"
                        && ctx.Tenant.Tags is { } tags
                        && tags.TryGetValue("tier", out var tier)
                        && tier == "regulated" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                ),
                // Without UK jurisdiction/tags, child LegalMin is Zero.
                "hd-nt-child" => new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
                _ => null,
            }
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario =
            await CreateFixedClockScenarioAsync<NullableTenantCascadeDbContext>(
                provider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async ctx =>
                {
                    ctx.Set<NullTenantParent>()
                        .AddRange([
                            new NullTenantParent
                            {
                                Id = 1,
                                TenantId = tenant1,
                                Anchor = oldAnchor,
                            },
                            new NullTenantParent
                            {
                                Id = 2,
                                TenantId = tenant1,
                                Anchor = oldAnchor,
                            },
                        ]);
                    ctx.Set<NullTenantChild>()
                        .AddRange([
                            new NullTenantChild
                            {
                                Id = 10,
                                ParentId = 1,
                                TenantId = null,
                                Anchor = recentAnchor,
                            },
                            new NullTenantChild
                            {
                                Id = 20,
                                ParentId = 2,
                                TenantId = tenant1,
                                Anchor = recentAnchor,
                            },
                        ]);
                    await ctx.SaveChangesAsync();
                }
            );

        // 1) NULL-tenant cascade descendant is protected by the null-TenantContext LegalMin rule.
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_nullTenantParentId, tenant1, 1),
            plainTenant
        );

        // Once the NULL-tenant child ages past LegalMin, delete executes cleanly.
        await scenario.Context.Database.ExecuteSqlRawAsync(
            """UPDATE public.hd_nt_children SET "Anchor" = @old WHERE "Id" = 10;""",
            new NpgsqlParameter("old", oldAnchor)
        );
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_nullTenantParentId, tenant1, 1),
            """DELETE FROM public.hd_nt_parents WHERE "Id" = 1;""",
            plainTenant
        );

        // 2) Same-tenant cascade descendant preserves ukTenant (Jurisdiction + Tags) verbatim.
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_nullTenantParentId, tenant1, 2),
            ukTenant
        );

        // Without UK jurisdiction, the same row has LegalMin = Zero and executes.
        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_nullTenantParentId, tenant1, 2),
            """DELETE FROM public.hd_nt_parents WHERE "Id" = 2;""",
            plainTenant
        );
    }

    [Fact]
    public async Task Wrong_tenant_target_row_in_MultiTenant_mode_returns_Protected_and_suppresses_PK_only_delete_while_absent_row_executes()
    {
        var tenant1 = Guid.Parse("77000000-0000-0000-0000-000000000401");
        var tenant2 = Guid.Parse("77000000-0000-0000-0000-000000000402");
        var recentAnchor = _fixedNow.AddDays(-5);

        var provider = new StaticRuleProvider(
            (
                "hd-wt-plain",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-wt-tpt-leaf",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        await using var scenario = await CreateFixedClockScenarioAsync<WrongTenantDbContext>(
            provider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                ctx.Set<WrongTenantPlainRow>()
                    .AddRange([
                        new WrongTenantPlainRow
                        {
                            Id = 1,
                            TenantId = tenant2,
                            Anchor = recentAnchor,
                        },
                        new WrongTenantPlainRow
                        {
                            Id = 2,
                            TenantId = null,
                            Anchor = recentAnchor,
                        },
                    ]);
                ctx.Set<WrongTenantTptLeaf>()
                    .Add(
                        new WrongTenantTptLeaf
                        {
                            Id = 10,
                            TenantId = tenant2,
                            Anchor = recentAnchor,
                            Detail = "secret",
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        // 1) Plain table: row 1 belongs to tenant2, caller passes tenant1 -> Protected, PK-only
        // deleteAction never runs, row 1 remains intact.
        var plainDeleteRuns = 0;
        var plainWrongTenant = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_wrongTenantPlainId, tenant1, 1)],
            ct =>
            {
                plainDeleteRuns++;
                return ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_wt_plain WHERE "Id" = 1;""",
                    ct
                );
            },
            new TenantContext(tenant1)
        );
        plainWrongTenant.Should().Be(HostDeleteOutcome.Protected);
        plainDeleteRuns.Should().Be(0);
        (
            await scenario
                .Context.Set<WrongTenantPlainRow>()
                .AsNoTracking()
                .CountAsync(r => r.Id == 1)
        )
            .Should()
            .Be(1);

        // 2) Plain table: row 2 has NULL tenant_id, caller passes tenant1 -> Protected.
        var plainNullTenant = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_wrongTenantPlainId, tenant1, 2)],
            _ => throw new InvalidOperationException("must not run"),
            new TenantContext(tenant1)
        );
        plainNullTenant.Should().Be(HostDeleteOutcome.Protected);
        (
            await scenario
                .Context.Set<WrongTenantPlainRow>()
                .AsNoTracking()
                .CountAsync(r => r.Id == 2)
        )
            .Should()
            .Be(1);

        // 3) TPT table: row 10 belongs to tenant2, caller passes tenant1 -> Protected.
        var tptDeleteRuns = 0;
        var tptWrongTenant = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_wrongTenantTptLeafId, tenant1, 10)],
            ct =>
            {
                tptDeleteRuns++;
                return ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_wt_tpt_base WHERE "Id" = 10;""",
                    ct
                );
            },
            new TenantContext(tenant1)
        );
        tptWrongTenant.Should().Be(HostDeleteOutcome.Protected);
        tptDeleteRuns.Should().Be(0);
        (
            await scenario
                .Context.Set<WrongTenantTptLeaf>()
                .AsNoTracking()
                .CountAsync(r => r.Id == 10)
        )
            .Should()
            .Be(1);

        // 4) Absent row (999) still executes deleteAction and returns Executed.
        var absentRuns = 0;
        var absentOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_wrongTenantPlainId, tenant1, 999)],
            _ =>
            {
                absentRuns++;
                return Task.CompletedTask;
            },
            new TenantContext(tenant1)
        );
        absentOutcome.Should().Be(HostDeleteOutcome.Executed);
        absentRuns.Should().Be(1);
    }

    [Fact]
    public async Task Empty_TPH_cascade_descendant_skips_invalid_IN_clause_and_all_empty_graph_skips_cascade_locks_and_walk()
    {
        var provider = new StaticRuleProvider(
            ("hd-etph-tpt-base", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-etph-abstract-base",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            (
                "hd-etph-concrete-child",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            )
        );

        var oldAnchor = _fixedNow.AddDays(-60);
        var recentAnchor = _fixedNow.AddDays(-5);

        await using var scenario = await CreateFixedClockScenarioAsync<EmptyTphCascadeDbContext>(
            provider,
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<EmptyTphTptParentSub>()
                    .AddRange([
                        new EmptyTphTptParentSub
                        {
                            Id = 1,
                            Anchor = oldAnchor,
                            SubNote = "protected-child",
                        },
                        new EmptyTphTptParentSub
                        {
                            Id = 2,
                            Anchor = oldAnchor,
                            SubNote = "old-child",
                        },
                        new EmptyTphTptParentSub
                        {
                            Id = 3,
                            Anchor = oldAnchor,
                            SubNote = "all-empty-graph",
                        },
                    ]);
                ctx.Set<EmptyTphConcreteChild>()
                    .AddRange([
                        new EmptyTphConcreteChild
                        {
                            Id = 10,
                            ParentId = 1,
                            Anchor = recentAnchor,
                        },
                        new EmptyTphConcreteChild
                        {
                            Id = 20,
                            ParentId = 2,
                            Anchor = oldAnchor,
                        },
                        new EmptyTphConcreteChild
                        {
                            Id = 30,
                            ParentId = 3,
                            Anchor = recentAnchor,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        var readiness = scenario.Scope.ServiceProvider.GetRequiredService<ICohortReadiness>();
        var registry = await readiness.EnsureReadyAsync();
        var parentMeta = registry.Entities.Single(e => e.EntityId == _emptyTphParentEntityId);
        var abstractChildMeta = registry.Entities.Single(e =>
            e.EntityId == _emptyTphAbstractBaseEntityId
        );
        abstractChildMeta.TphFilter.Should().NotBeNull();
        abstractChildMeta.TphFilter!.MatchesAllRows.Should().BeFalse();
        abstractChildMeta.TphFilter.IncludedDiscriminatorValues.Should().BeEmpty();

        // 1) End-to-end: graph contains both the empty abstract TPH base and the concrete child.
        // Skipping IsEmptyTphEntity avoids emitting invalid `IN ()` SQL while still enforcing
        // LegalMin on the concrete child.
        await AssertProtectedAsync(
            scenario.Guard,
            RetainedRow.ForKey(_emptyTphParentEntityId, null, 1)
        );

        await AssertExecutedDeleteAsync(
            scenario.Guard,
            scenario.Context,
            RetainedRow.ForKey(_emptyTphParentEntityId, null, 2),
            """DELETE FROM public.hd_etph_tpt_base WHERE "Id" = 2;"""
        );

        // 2) All-empty-TPH cascade graph on a TPT owned descendant table: HasActiveDescendant must
        // skip LockTptOwnedDescendantsAsync (`FOR UPDATE OF d`), LockCascadeReachableRowsAsync,
        // and IsAnyCascadeDescendantProtectedAsync (`cascade_walk`).
        var allEmptyGraph = new HostDeleteCascadeGraphTarget(
            TargetSchema: "public",
            TargetTable: "hd_etph_tpt_sub",
            Nodes: [("public", "hd_etph_tpt_sub"), ("public", "hd_etph_children")],
            TargetNodeId: 0,
            Edges:
            [
                new CascadeGraphEdge(
                    FromNodeId: 0,
                    ToNodeId: 1,
                    Hop: new CascadePathHop(
                        ChildSchema: "public",
                        ChildTable: "hd_etph_children",
                        ChildColumns: ["ParentId"],
                        ParentSchema: "public",
                        ParentTable: "hd_etph_tpt_sub",
                        ParentColumns: ["Id"],
                        IsSelfReference: false
                    )
                ),
            ],
            Descendants:
            [
                new HostDeleteCascadeDescendant(
                    NodeId: 1,
                    DescendantEntity: abstractChildMeta,
                    LegalMinCutoff: new HostDeleteLegalMinCutoff(
                        _fixedNow.AddDays(-30),
                        DateOnly.FromDateTime(_fixedNow.AddDays(-30).UtcDateTime)
                    ),
                    ResolveTenantLegalMinCutoff: null
                ),
            ]
        );

        var target = new HostDeleteTargetRow(
            Entity: parentMeta,
            Row: RetainedRow.ForKey(_emptyTphParentEntityId, null, 3),
            LegalMinCutoff: null,
            CascadeGraphs: [allEmptyGraph],
            FallbackSubtypeTargets: null,
            ResolveTenantLegalMinCutoff: null
        );

        var statements = await RunWithStatementCaptureAsync<EmptyTphCascadeDbContext>(
            scenario.Database.MigratorConnectionString,
            provider,
            o => o.SingleTenant(),
            async (sp, dbContext) =>
            {
                var store = sp.GetRequiredService<IHostDeleteGuardStore>();
                var allEmptyOutcome = await store.ExecuteAsync(
                    registry.CohortSchema,
                    _fixedNow,
                    [target],
                    ct =>
                        ExecuteSqlAsync(
                            dbContext,
                            """DELETE FROM public.hd_etph_tpt_base WHERE "Id" = 3;""",
                            ct
                        )
                );
                allEmptyOutcome.Should().Be(HostDeleteOutcome.Executed);
            }
        );
        statements
            .Should()
            .NotContain(s => s.Contains("FOR UPDATE OF d", StringComparison.Ordinal));
        statements.Should().NotContain(s => s.Contains("cascade_walk", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Missing_rule_throws_InvalidOperationException_without_executing_deleteAction_for_target_descendants_and_fallback_subtypes()
    {
        // 1. Direct target with missing rule fails closed and never invokes deleteAction.
        await using var simpleScenario = await CreateFixedClockScenarioAsync<SimpleRowDbContext>(
            new StaticRuleProvider(),
            o => o.SingleTenant(),
            seedAsync: async ctx =>
            {
                ctx.Set<SimpleRow>().Add(new SimpleRow { Id = 1, Anchor = _fixedNow.AddYears(-1) });
                await ctx.SaveChangesAsync();
            }
        );

        var simpleRuns = 0;
        var simpleAct = () =>
            simpleScenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_simpleRowEntityId, null, 1)],
                _ =>
                {
                    simpleRuns++;
                    return Task.CompletedTask;
                }
            );
        await simpleAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*No retention rule resolved*hd-simple*SimpleRow*");
        simpleRuns.Should().Be(0);
        (await simpleScenario.Context.Set<SimpleRow>().CountAsync()).Should().Be(1);

        // 2. Single-tenant eager cascade descendant with missing rule throws before deleteAction.
        var eagerDescendantMissingProvider = new StaticRuleProvider(
            ("hd-trans-parent", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("hd-trans-ret-mid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("hd-trans-ret-leaf", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );
        await using var transScenario =
            await CreateFixedClockScenarioAsync<TransitiveCascadeDbContext>(
                eagerDescendantMissingProvider,
                o => o.SingleTenant(),
                seedAsync: async ctx =>
                {
                    var oldAnchor = _fixedNow.AddYears(-1);
                    ctx.Set<TransParent>().Add(new TransParent { Id = 1, Anchor = oldAnchor });
                    ctx.Set<TransUnmarkedMid>().Add(new TransUnmarkedMid { Id = 1, ParentId = 1 });
                    ctx.Set<TransLeaf>()
                        .Add(
                            new TransLeaf
                            {
                                Id = 1,
                                MidId = 1,
                                Anchor = oldAnchor,
                            }
                        );
                    await ctx.SaveChangesAsync();
                }
            );

        var transRuns = 0;
        var transAct = () =>
            transScenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_transParentEntityId, null, 1)],
                _ =>
                {
                    transRuns++;
                    return Task.CompletedTask;
                }
            );
        await transAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*No retention rule resolved*hd-trans-leaf*TransLeaf*");
        transRuns.Should().Be(0);
        (await transScenario.Context.Set<TransParent>().CountAsync()).Should().Be(1);

        // 3. Multi-tenant per-tenant cascade descendant returning null for row tenant throws.
        var tenantA = Guid.Parse("77000000-0000-0000-0000-000000000901");
        var tenantB = Guid.Parse("77000000-0000-0000-0000-000000000902");
        var perTenantMissingProvider = new DelegateRuleProvider(ctx =>
            ctx.Category switch
            {
                "hd-mt-parent" => new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
                "hd-mt-child" when ctx.Tenant?.Id == tenantA => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge
                ),
                _ => null,
            }
        );

        await using var mtScenario = await CreateFixedClockScenarioAsync<MtCascadeDbContext>(
            perTenantMissingProvider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                var oldAnchor = _fixedNow.AddYears(-1);
                ctx.Set<MtTenantlessParent>()
                    .Add(new MtTenantlessParent { Id = 1, Anchor = oldAnchor });
                ctx.Set<MtTenantedChild>()
                    .Add(
                        new MtTenantedChild
                        {
                            Id = 1,
                            ParentId = 1,
                            TenantId = tenantB,
                            Anchor = oldAnchor,
                        }
                    );
                await ctx.SaveChangesAsync();
            }
        );

        var mtRuns = 0;
        var mtAct = () =>
            mtScenario.Guard.ExecuteAsync([RetainedRow.ForKey(_mtParentEntityId, null, 1)], _ =>
            {
                mtRuns++;
                return Task.CompletedTask;
            });
        await mtAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*No retention rule resolved*hd-mt-child*MtTenantedChild*");
        mtRuns.Should().Be(0);
        (await mtScenario.Context.Set<MtTenantlessParent>().CountAsync()).Should().Be(1);

        // 4. Multi-tenant per-tenant cascade descendant with NULL TenantId returning null throws.
        var nullTenantChildMissingProvider = new DelegateRuleProvider(ctx =>
            ctx.Category == "hd-nt-parent"
                ? new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                : null
        );
        await using var ntScenario =
            await CreateFixedClockScenarioAsync<NullableTenantCascadeDbContext>(
                nullTenantChildMissingProvider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async ctx =>
                {
                    var oldAnchor = _fixedNow.AddYears(-1);
                    ctx.Set<NullTenantParent>()
                        .Add(
                            new NullTenantParent
                            {
                                Id = 1,
                                TenantId = tenantA,
                                Anchor = oldAnchor,
                            }
                        );
                    ctx.Set<NullTenantChild>()
                        .Add(
                            new NullTenantChild
                            {
                                Id = 1,
                                ParentId = 1,
                                TenantId = null,
                                Anchor = oldAnchor,
                            }
                        );
                    await ctx.SaveChangesAsync();
                }
            );

        var ntRuns = 0;
        var ntAct = () =>
            ntScenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_nullTenantParentId, tenantA, 1)],
                _ =>
                {
                    ntRuns++;
                    return Task.CompletedTask;
                },
                new TenantContext(tenantA)
            );
        await ntAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*No retention rule resolved*hd-nt-child*NullTenantChild*");
        ntRuns.Should().Be(0);
        (await ntScenario.Context.Set<NullTenantParent>().CountAsync()).Should().Be(1);

        // 5. Multi-tenant per-tenant fallback subtype returning null throws before deleteAction.
        var fallbackMissingProvider = new StaticRuleProvider(
            (
                "hd-dual-tpt-mt-base",
                new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
            )
        );
        await using var dualMtScenario =
            await CreateFixedClockScenarioAsync<DualMarkedMtTptDbContext>(
                fallbackMissingProvider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async ctx =>
                {
                    ctx.Set<DualTptMtDerived>()
                        .Add(
                            new DualTptMtDerived
                            {
                                Id = 1,
                                TenantId = tenantA,
                                Anchor = _fixedNow.AddYears(-1),
                            }
                        );
                    await ctx.SaveChangesAsync();
                }
            );

        var dualRuns = 0;
        var dualAct = () =>
            dualMtScenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_dualTptMtBaseEntityId, null, 1)],
                _ =>
                {
                    dualRuns++;
                    return Task.CompletedTask;
                }
            );
        await dualAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*No retention rule resolved*hd-dual-tpt-mt-derived*DualTptMtDerived*");
        dualRuns.Should().Be(0);
        (await dualMtScenario.Context.Set<DualTptMtDerived>().CountAsync()).Should().Be(1);
    }

    [Fact]
    public async Task Null_anchor_cascade_descendant_is_protected_under_positive_LegalMin_across_single_and_multi_tenant_paths()
    {
        var oldAnchor = _fixedNow.AddDays(-100);

        // 1. Single-tenant eager LegalMin descendant with NULL anchor -> Protected.
        var singleProvider = new StaticRuleProvider(
            ("hd-trans-parent", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "hd-trans-leaf",
                new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
            ),
            ("hd-trans-ret-mid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            ("hd-trans-ret-leaf", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
        );
        await using var singleScenario =
            await CreateFixedClockScenarioAsync<TransitiveCascadeDbContext>(
                singleProvider,
                o => o.SingleTenant(),
                seedAsync: async ctx =>
                {
                    ctx.Set<TransParent>().Add(new TransParent { Id = 1, Anchor = oldAnchor });
                    ctx.Set<TransUnmarkedMid>().Add(new TransUnmarkedMid { Id = 1, ParentId = 1 });
                    ctx.Set<TransLeaf>()
                        .Add(
                            new TransLeaf
                            {
                                Id = 1,
                                MidId = 1,
                                Anchor = null,
                            }
                        );
                    await ctx.SaveChangesAsync();
                }
            );

        await AssertProtectedAsync(
            singleScenario.Guard,
            RetainedRow.ForKey(_transParentEntityId, null, 1)
        );

        // 2. Multi-tenant per-tenant descendant: tenantA (30d LegalMin) protects NULL anchor,
        // while tenantB (Zero LegalMin) allows deleting NULL anchor without cross-tenant leak.
        var tenantA = Guid.Parse("77000000-0000-0000-0000-000000000911");
        var tenantB = Guid.Parse("77000000-0000-0000-0000-000000000912");
        var mtProvider = new DelegateRuleProvider(ctx =>
            ctx.Category switch
            {
                "hd-mt-parent" => new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
                "hd-mt-child" when ctx.Tenant?.Id == tenantA => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                ),
                "hd-mt-child" when ctx.Tenant?.Id == tenantB => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.Zero
                ),
                _ => throw new InvalidOperationException($"Unexpected category {ctx.Category}"),
            }
        );

        await using var mtScenario = await CreateFixedClockScenarioAsync<MtCascadeDbContext>(
            mtProvider,
            o => o.MultiTenant("TenantId"),
            seedAsync: async ctx =>
            {
                ctx.Set<MtTenantlessParent>()
                    .AddRange([
                        new MtTenantlessParent { Id = 1, Anchor = oldAnchor },
                        new MtTenantlessParent { Id = 2, Anchor = oldAnchor },
                        new MtTenantlessParent { Id = 3, Anchor = oldAnchor },
                    ]);
                ctx.Set<MtTenantedChild>()
                    .AddRange([
                        new MtTenantedChild
                        {
                            Id = 1,
                            ParentId = 1,
                            TenantId = tenantA,
                            Anchor = null,
                        },
                        new MtTenantedChild
                        {
                            Id = 2,
                            ParentId = 2,
                            TenantId = tenantB,
                            Anchor = null,
                        },
                        // Parent 3 has tenantA past LegalMin and tenantB (Zero LegalMin) with
                        // NULL anchor, verifying tenantA's check stays scoped to tenantA.
                        new MtTenantedChild
                        {
                            Id = 3,
                            ParentId = 3,
                            TenantId = tenantA,
                            Anchor = oldAnchor,
                        },
                        new MtTenantedChild
                        {
                            Id = 4,
                            ParentId = 3,
                            TenantId = tenantB,
                            Anchor = null,
                        },
                    ]);
                await ctx.SaveChangesAsync();
            }
        );

        await AssertProtectedAsync(
            mtScenario.Guard,
            RetainedRow.ForKey(_mtParentEntityId, null, 1)
        );
        await AssertExecutedDeleteAsync(
            mtScenario.Guard,
            mtScenario.Context,
            RetainedRow.ForKey(_mtParentEntityId, null, 2),
            """DELETE FROM public.hd_mt_parents WHERE "Id" = 2;"""
        );
        await AssertExecutedDeleteAsync(
            mtScenario.Guard,
            mtScenario.Context,
            RetainedRow.ForKey(_mtParentEntityId, null, 3),
            """DELETE FROM public.hd_mt_parents WHERE "Id" = 3;"""
        );

        // 3. Multi-tenant per-tenant descendant with NULL TenantId and NULL anchor -> Protected.
        var ntProvider = new DelegateRuleProvider(ctx =>
            ctx.Category switch
            {
                "hd-nt-parent" => new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
                "hd-nt-child" when ctx.Tenant is null => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                ),
                _ => new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge),
            }
        );
        await using var ntScenario =
            await CreateFixedClockScenarioAsync<NullableTenantCascadeDbContext>(
                ntProvider,
                o => o.MultiTenant("TenantId"),
                seedAsync: async ctx =>
                {
                    ctx.Set<NullTenantParent>()
                        .Add(
                            new NullTenantParent
                            {
                                Id = 1,
                                TenantId = tenantA,
                                Anchor = oldAnchor,
                            }
                        );
                    ctx.Set<NullTenantChild>()
                        .Add(
                            new NullTenantChild
                            {
                                Id = 1,
                                ParentId = 1,
                                TenantId = null,
                                Anchor = null,
                            }
                        );
                    await ctx.SaveChangesAsync();
                }
            );

        await AssertProtectedAsync(
            ntScenario.Guard,
            RetainedRow.ForKey(_nullTenantParentId, tenantA, 1),
            new TenantContext(tenantA)
        );
    }

    // --- Shared helpers ---

    private static async Task AssertProtectedAsync(
        IHostDeleteGuard guard,
        RetainedRow row,
        TenantContext? tenant = null,
        string? because = null
    )
    {
        var runs = 0;
        var outcome = await guard.ExecuteAsync(
            [row],
            _ =>
            {
                runs++;
                return Task.CompletedTask;
            },
            tenant
        );
        outcome.Should().Be(HostDeleteOutcome.Protected, because ?? string.Empty);
        runs.Should().Be(0);
    }

    private static async Task AssertExecutedDeleteAsync(
        IHostDeleteGuard guard,
        DbContext context,
        RetainedRow row,
        string deleteSql,
        TenantContext? tenant = null
    )
    {
        var runs = 0;
        var outcome = await guard.ExecuteAsync(
            [row],
            async ct =>
            {
                runs++;
                await ExecuteSqlAsync(context, deleteSql, ct);
            },
            tenant
        );
        outcome.Should().Be(HostDeleteOutcome.Executed);
        runs.Should().Be(1);
    }

    private static DelegateRuleProvider CreatePerTenantCascadeRuleProvider(
        string childCategory,
        Guid tenantA,
        Guid tenantB,
        ConcurrentQueue<RetentionResolutionContext>? received = null
    ) =>
        new(ctx =>
        {
            received?.Enqueue(ctx);
            if (ctx.Category == childCategory)
            {
                if (ctx.Tenant?.Id == tenantA)
                {
                    return new RetentionRule(
                        RetentionPeriod.Zero,
                        RetentionStrategy.Purge,
                        RetentionPeriod.FromDays(30)
                    );
                }

                if (ctx.Tenant?.Id == tenantB)
                {
                    return new RetentionRule(
                        RetentionPeriod.Zero,
                        RetentionStrategy.Purge,
                        RetentionPeriod.FromDays(90)
                    );
                }
            }

            return new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge);
        });

    private async Task<IReadOnlyList<string>> RunWithStatementCaptureAsync<TContext>(
        string connectionString,
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Func<IServiceProvider, TContext, Task> action
    )
        where TContext : DbContext
    {
        var capture = new StatementLogCapture(fixture);
        var capturedConnString = capture.BuildCapturedConnectionString(connectionString);

        await using var sp = BuildServiceProvider<TContext>(
            capturedConnString,
            ruleProvider,
            configureOptions
        );
        await using var scope = sp.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TContext>();
        await action(scope.ServiceProvider, dbContext);
        return await capture.ReadStatementsAsync();
    }

    private Task<OracleScenario<TContext>> CreateFixedClockScenarioAsync<TContext>(
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Func<TContext, Task>? seedAsync = null
    )
        where TContext : DbContext =>
        OracleScenario.CreateAsync(
            fixture,
            ruleProvider,
            configureOptions,
            seedAsync: seedAsync,
            extraRegistrations: services =>
            {
                services.Replace(
                    ServiceDescriptor.Singleton<TimeProvider>(new FakeTimeProvider(_fixedNow))
                );
            }
        );

    private static ServiceProvider BuildServiceProvider<TContext>(
        string connectionString,
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions
    )
        where TContext : DbContext
    {
        var services = new ServiceCollection();
        services.AddDbContext<TContext>(options => options.UseNpgsql(connectionString));
        services.AddCohort<TContext>(configureOptions);
        services.AddSingleton(ruleProvider);
        services.Replace(
            ServiceDescriptor.Singleton<TimeProvider>(new FakeTimeProvider(_fixedNow))
        );
        return services.BuildServiceProvider();
    }

    private static async Task ApplyHoldGuardTriggerAsync(
        TestPostgresDatabase database,
        params (string Table, Guid EntityId)[] guardedTables
    )
    {
        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        foreach (var (table, entityId) in guardedTables)
        {
            migrationBuilder.GuardHeldRows(table, entityId);
        }

        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );
    }

    private static async Task<string> ReadScalarStringAsync(DbContext context, string sql)
    {
        var connection = (NpgsqlConnection)context.Database.GetDbConnection();
        var tx = context.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;
        await using var cmd = new NpgsqlCommand(sql, connection, tx);
        var result = await cmd.ExecuteScalarAsync();
        return Convert.ToString(result, CultureInfo.InvariantCulture) ?? string.Empty;
    }

    private static async Task<int> ExecuteUpdateAsync(
        string connectionString,
        string sql,
        DateTimeOffset? anchor = null
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        if (anchor.HasValue)
        {
            cmd.Parameters.AddWithValue("anchor", anchor.Value);
        }

        return await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<string?> ExecuteInsertExpectingSqlStateAsync(
        string connectionString,
        string sql,
        DateTimeOffset anchor
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("anchor", anchor);
        try
        {
            await cmd.ExecuteNonQueryAsync();
            return null;
        }
        catch (PostgresException ex)
        {
            return ex.SqlState;
        }
    }

    // --- Test entities and DbContexts ---

    [RetentionEntityId("6a000000-0000-0000-0000-000000000001")]
    [Retain("hd-jurisdiction", "Anchor")]
    private sealed class JurisdictionRecord
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class JurisdictionDbContext(DbContextOptions<JurisdictionDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<JurisdictionRecord>(e =>
            {
                e.ToTable("hd_jurisdiction");
                e.HasKey(r => r.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000002")]
    [Retain("hd-trans-parent", "Anchor")]
    private sealed class TransParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [ExemptFromRetention("unmarked cascade middle")]
    private sealed class TransUnmarkedMid
    {
        public int Id { get; set; }

        public int ParentId { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000003")]
    [Retain("hd-trans-leaf", "Anchor")]
    private sealed class TransLeaf
    {
        public int Id { get; set; }

        public int MidId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000004")]
    [Retain("hd-trans-ret-mid", "Anchor")]
    private sealed class TransRetainedMid
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000005")]
    [Retain("hd-trans-ret-leaf", "Anchor")]
    private sealed class TransRetainedLeaf
    {
        public int Id { get; set; }

        public int MidId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TransitiveCascadeDbContext(
        DbContextOptions<TransitiveCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TransParent>(e =>
            {
                e.ToTable("hd_trans_parents");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<TransUnmarkedMid>(e =>
            {
                e.ToTable("hd_trans_unmarked_mid");
                e.HasKey(r => r.Id);
                e.HasOne<TransParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<TransLeaf>(e =>
            {
                e.ToTable("hd_trans_leaf");
                e.HasKey(r => r.Id);
                e.HasOne<TransUnmarkedMid>()
                    .WithMany()
                    .HasForeignKey(r => r.MidId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<TransRetainedMid>(e =>
            {
                e.ToTable("hd_trans_ret_mid");
                e.HasKey(r => r.Id);
                e.HasOne<TransParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<TransRetainedLeaf>(e =>
            {
                e.ToTable("hd_trans_ret_leaf");
                e.HasKey(r => r.Id);
                e.HasOne<TransRetainedMid>()
                    .WithMany()
                    .HasForeignKey(r => r.MidId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000006")]
    [Retain("hd-ms-parent", "Anchor")]
    private sealed class MatchSimpleParent
    {
        public int KeyA { get; set; }

        public int KeyB { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000007")]
    [Retain("hd-ms-child", "Anchor")]
    private sealed class MatchSimpleChild
    {
        public int Id { get; set; }

        public int? ParentKeyA { get; set; }

        public int? ParentKeyB { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MatchSimpleDbContext(DbContextOptions<MatchSimpleDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<MatchSimpleParent>(e =>
            {
                e.ToTable("hd_ms_parents");
                e.HasKey(r => new { r.KeyA, r.KeyB });
            });
            modelBuilder.Entity<MatchSimpleChild>(e =>
            {
                e.ToTable("hd_ms_children");
                e.HasKey(r => r.Id);
                e.HasOne<MatchSimpleParent>()
                    .WithMany()
                    .HasForeignKey(r => new { r.ParentKeyA, r.ParentKeyB })
                    .HasPrincipalKey(p => new { p.KeyA, p.KeyB })
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000008")]
    [Retain("hd-self-node", "Anchor")]
    private sealed class SelfRefNode
    {
        public int Id { get; set; }

        public int? ParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class SelfRefDbContext(DbContextOptions<SelfRefDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SelfRefNode>(e =>
            {
                e.ToTable("hd_self_nodes");
                e.HasKey(r => r.Id);
                e.HasOne<SelfRefNode>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000009")]
    [Retain("hd-boundary-dto", "Anchor")]
    private sealed class BoundaryDtoRow
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000000a")]
    [Retain("hd-boundary-date", "Anchor")]
    private sealed class BoundaryDateRow
    {
        public int Id { get; set; }

        public DateOnly? Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000000b")]
    [Retain("hd-boundary-zero", "Anchor")]
    private sealed class BoundaryZeroRow
    {
        public int Id { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class LegalMinBoundaryDbContext(
        DbContextOptions<LegalMinBoundaryDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<BoundaryDtoRow>(e =>
            {
                e.ToTable("hd_boundary_dto");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<BoundaryDateRow>(e =>
            {
                e.ToTable("hd_boundary_date");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<BoundaryZeroRow>(e =>
            {
                e.ToTable("hd_boundary_zero");
                e.HasKey(r => r.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000000c")]
    [Retain("hd-simple", "Anchor")]
    private sealed class SimpleRow
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class SimpleRowDbContext(DbContextOptions<SimpleRowDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SimpleRow>(e =>
            {
                e.ToTable("hd_simple");
                e.HasKey(r => r.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [ExemptFromRetention("base TPH type")]
    private abstract class TphBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000000d")]
    [Retain("hd-tph-retained", "Anchor")]
    private sealed class TphRetainedSub : TphBase;

    [ExemptFromRetention("unretained TPH sibling")]
    private sealed class TphUnretainedSub : TphBase;

    [ExemptFromRetention("base TPT type")]
    private abstract class TptBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000000e")]
    [Retain("hd-tpt-sub", "Anchor")]
    private sealed class TptSub : TptBase
    {
        public string? Note { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000000f")]
    [Retain("hd-tpc-base", "Anchor")]
    private abstract class TpcBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TpcSubA : TpcBase;

    private sealed class TpcSubB : TpcBase;

    private sealed class MappingShapesDbContext(DbContextOptions<MappingShapesDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TphBase>(e =>
            {
                e.ToTable("hd_tph");
                e.HasKey(r => r.Id);
                e.HasDiscriminator<string>("Kind")
                    .HasValue<TphRetainedSub>("retained")
                    .HasValue<TphUnretainedSub>("unretained");
            });

            modelBuilder.Entity<TptBase>(e =>
            {
                e.ToTable("hd_tpt_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<TptSub>(e =>
            {
                e.ToTable("hd_tpt_sub");
            });

            modelBuilder.Entity<TpcBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<TpcSubA>(e => e.ToTable("hd_tpc_a"));
            modelBuilder.Entity<TpcSubB>(e => e.ToTable("hd_tpc_b"));

            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000010")]
    [Retain("hd-tpt-owned-base", "Anchor")]
    private abstract class TptOwnedBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private class TptOwnedMid : TptOwnedBase
    {
        public string? MidNote { get; set; }
    }

    private sealed class TptOwnedLeaf : TptOwnedMid
    {
        public string? LeafNote { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000011")]
    [Retain("hd-tpt-owned-child", "Anchor")]
    private sealed class TptOwnedChild
    {
        public int Id { get; set; }

        public int LeafId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TptOwnedCascadeDbContext(
        DbContextOptions<TptOwnedCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptOwnedBase>(e =>
            {
                e.ToTable("hd_tpt_owned_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<TptOwnedMid>(e => e.ToTable("hd_tpt_owned_mid"));
            modelBuilder.Entity<TptOwnedLeaf>(e => e.ToTable("hd_tpt_owned_leaf"));
            modelBuilder.Entity<TptOwnedChild>(e =>
            {
                e.ToTable("hd_tpt_owned_children");
                e.HasKey(r => r.Id);
                e.HasOne<TptOwnedLeaf>()
                    .WithMany()
                    .HasForeignKey(r => r.LeafId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000012")]
    [Retain("hd-mt-parent", "Anchor")]
    [RetentionTenantless]
    private sealed class MtTenantlessParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000013")]
    [Retain("hd-mt-child", "Anchor")]
    private sealed class MtTenantedChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class MtCascadeDbContext(DbContextOptions<MtCascadeDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<MtTenantlessParent>(e =>
            {
                e.ToTable("hd_mt_parents");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<MtTenantedChild>(e =>
            {
                e.ToTable("hd_mt_children");
                e.HasKey(r => r.Id);
                e.Property(r => r.TenantId)
                    .HasConversion(g => g.ToString("D"), s => Guid.Parse(s))
                    .HasColumnType("text");
                e.HasOne<MtTenantlessParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private readonly record struct StrongTenantId(Guid Value);

    [RetentionEntityId("6a000000-0000-0000-0000-000000000022")]
    [Retain("hd-mt-strong-parent", "Anchor")]
    [RetentionTenantless]
    private sealed class MtStrongTenantParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000023")]
    [Retain("hd-mt-strong-child", "Anchor")]
    private sealed class MtStrongTenantChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public StrongTenantId TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MtStrongTenantCascadeDbContext(
        DbContextOptions<MtStrongTenantCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<MtStrongTenantParent>(e =>
            {
                e.ToTable("hd_mt_strong_parents");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<MtStrongTenantChild>(e =>
            {
                e.ToTable("hd_mt_strong_children");
                e.HasKey(r => r.Id);
                e.Property(r => r.TenantId).HasConversion(t => t.Value, g => new StrongTenantId(g));
                e.HasOne<MtStrongTenantParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000014")]
    [Retain("hd-cyc-a", "Anchor")]
    private sealed class CycNodeA
    {
        public int Id { get; set; }

        public int? BId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000015")]
    [Retain("hd-cyc-b", "Anchor")]
    private sealed class CycNodeB
    {
        public int Id { get; set; }

        public int? AId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class CyclicCascadeDbContext(DbContextOptions<CyclicCascadeDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<CycNodeA>(e =>
            {
                e.ToTable("hd_cyc_a");
                e.HasKey(r => r.Id);
                e.HasOne<CycNodeB>()
                    .WithMany()
                    .HasForeignKey(r => r.BId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<CycNodeB>(e =>
            {
                e.ToTable("hd_cyc_b");
                e.HasKey(r => r.Id);
                e.HasOne<CycNodeA>()
                    .WithMany()
                    .HasForeignKey(r => r.AId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000016")]
    [Retain("hd-dual-tph-base", "Anchor")]
    private class DualTphBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000017")]
    [Retain("hd-dual-tph-derived", "Anchor")]
    private sealed class DualTphDerived : DualTphBase;

    [RetentionEntityId("6a000000-0000-0000-0000-000000000018")]
    [Retain("hd-dual-tpt-base", "Anchor")]
    private class DualTptBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000019")]
    [Retain("hd-dual-tpt-derived", "Anchor")]
    private sealed class DualTptDerived : DualTptBase
    {
        public string? DerivedNote { get; set; }
    }

    private sealed class DualMarkedDbContext(DbContextOptions<DualMarkedDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<DualTphBase>(e =>
            {
                e.ToTable("hd_dual_tph");
                e.HasKey(r => r.Id);
                e.HasDiscriminator<string>("Kind")
                    .HasValue<DualTphBase>("base")
                    .HasValue<DualTphDerived>("derived");
            });

            modelBuilder.Entity<DualTptBase>(e =>
            {
                e.ToTable("hd_dual_tpt_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<DualTptDerived>(e => e.ToTable("hd_dual_tpt_derived"));

            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000001a")]
    [Retain("hd-dual-tpt-mt-base", "Anchor")]
    [RetentionTenantless]
    private class DualTptMtBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000001b")]
    [Retain("hd-dual-tpt-mt-derived", "Anchor")]
    private sealed class DualTptMtDerived : DualTptMtBase
    {
        public Guid? TenantId { get; set; }
    }

    private sealed class DualMarkedMtTptDbContext(
        DbContextOptions<DualMarkedMtTptDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<DualTptMtBase>(e =>
            {
                e.ToTable("hd_dual_tpt_mt_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<DualTptMtDerived>(e => e.ToTable("hd_dual_tpt_mt_derived"));
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000001c")]
    [Retain("hd-order-parent", "Anchor")]
    private sealed class OrderLockParent
    {
        public int Id { get; set; }

        public int? ParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000001d")]
    [Retain("hd-order-flat-child", "Anchor")]
    private sealed class OrderLockFlatChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [ExemptFromRetention("base TPT for recursive lock ordering test")]
    private abstract class OrderLockTptBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000001e")]
    [Retain("hd-order-tpt-leaf", "Anchor")]
    private sealed class OrderLockTptLeaf : OrderLockTptBase
    {
        public int ParentId { get; set; }

        public string? LeafNote { get; set; }
    }

    private sealed class CascadeOrderLockDbContext(
        DbContextOptions<CascadeOrderLockDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<OrderLockParent>(e =>
            {
                e.ToTable("hd_order_parents");
                e.HasKey(r => r.Id);
                e.HasOne<OrderLockParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<OrderLockFlatChild>(e =>
            {
                e.ToTable("hd_order_flat_children");
                e.HasKey(r => r.Id);
                e.HasOne<OrderLockParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<OrderLockTptBase>(e =>
            {
                e.ToTable("hd_order_tpt_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<OrderLockTptLeaf>(e =>
            {
                e.ToTable("hd_order_tpt_leaf");
                e.HasOne<OrderLockParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000001f")]
    [Retain("hd-cyc-tpt-a", "Anchor")]
    private sealed class CycTptNodeA
    {
        public int Id { get; set; }

        public int? BId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [ExemptFromRetention("base TPT for cyclic cascade TPT ancestor lock test")]
    private abstract class CycTptNodeBBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000020")]
    [Retain("hd-cyc-tpt-b-leaf", "Anchor")]
    private sealed class CycTptNodeBLeaf : CycTptNodeBBase
    {
        public int? AId { get; set; }

        public string? LeafNote { get; set; }
    }

    private sealed class CyclicTptCascadeDbContext(
        DbContextOptions<CyclicTptCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<CycTptNodeA>(e =>
            {
                e.ToTable("hd_cyc_tpt_a");
                e.HasKey(r => r.Id);
                e.HasOne<CycTptNodeBLeaf>()
                    .WithMany()
                    .HasForeignKey(r => r.BId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<CycTptNodeBBase>(e =>
            {
                e.ToTable("hd_cyc_tpt_b_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<CycTptNodeBLeaf>(e =>
            {
                e.ToTable("hd_cyc_tpt_b_leaf");
                e.HasOne<CycTptNodeA>()
                    .WithMany()
                    .HasForeignKey(r => r.AId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private static readonly Guid _f1TlParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000021"
    );
    private static readonly Guid _f1MtParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000022"
    );
    private static readonly Guid _partAEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000025"
    );

    [RetentionEntityId("6a000000-0000-0000-0000-000000000021")]
    [Retain("hd-f1-tl-parent", "Anchor")]
    [RetentionTenantless]
    private sealed class F1TenantlessParent
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000022")]
    [Retain("hd-f1-mt-parent", "Anchor")]
    private sealed class F1TenantedParent
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000023")]
    [Retain("hd-f1-tl-mid", "Anchor")]
    [RetentionTenantless]
    private sealed class F1TenantlessMid
    {
        public int Id { get; set; }

        public int TenantedParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000024")]
    [Retain("hd-f1-child", "Anchor")]
    private sealed class F1TenantedChild
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public int? TenantlessParentId { get; set; }

        public int? TenantlessMidId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MultiTenantIntermediateDbContext(
        DbContextOptions<MultiTenantIntermediateDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<F1TenantlessParent>(e =>
            {
                e.ToTable("hd_f1_tl_parents");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<F1TenantedParent>(e =>
            {
                e.ToTable("hd_f1_mt_parents");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<F1TenantlessMid>(e =>
            {
                e.ToTable("hd_f1_tl_mid");
                e.HasKey(r => r.Id);
                e.HasOne<F1TenantedParent>()
                    .WithMany()
                    .HasForeignKey(r => r.TenantedParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<F1TenantedChild>(e =>
            {
                e.ToTable("hd_f1_children");
                e.HasKey(r => r.Id);
                e.HasOne<F1TenantlessParent>()
                    .WithMany()
                    .HasForeignKey(r => r.TenantlessParentId)
                    .OnDelete(DeleteBehavior.Cascade);
                e.HasOne<F1TenantlessMid>()
                    .WithMany()
                    .HasForeignKey(r => r.TenantlessMidId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000025")]
    [Retain("hd-part-a", "Anchor")]
    private sealed class PartNodeA
    {
        public int Id { get; set; }

        public int? BId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000026")]
    [Retain("hd-part-b", "Anchor")]
    private sealed class PartNodeB
    {
        public int Id { get; set; }

        public int? AId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class LeafPartitionCascadeDbContext(
        DbContextOptions<LeafPartitionCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PartNodeA>(e =>
            {
                e.ToTable("hd_part_a");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<PartNodeB>(e =>
            {
                e.ToTable("hd_part_b");
                e.HasKey(r => r.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private static readonly Guid _diamRootEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000027"
    );
    private static readonly Guid _diamLeafEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000028"
    );
    private static readonly Guid _nullTenantParentId = Guid.Parse(
        "6a000000-0000-0000-0000-000000000029"
    );
    private static readonly Guid _wrongTenantPlainId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000002b"
    );
    private static readonly Guid _wrongTenantTptLeafId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000002c"
    );
    private static readonly Guid _emptyTphParentEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000002d"
    );
    private static readonly Guid _emptyTphAbstractBaseEntityId = Guid.Parse(
        "6a000000-0000-0000-0000-00000000002e"
    );

    [RetentionEntityId("6a000000-0000-0000-0000-000000000027")]
    [Retain("hd-diam-root", "Anchor")]
    private sealed class DiamondStage0
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000028")]
    [Retain("hd-diam-leaf", "Anchor")]
    private sealed class DiamondStage4
    {
        public int Id { get; set; }

        public int? LeftId { get; set; }

        public int? RightId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class StackedDiamondDbContext(DbContextOptions<StackedDiamondDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<DiamondStage0>(e =>
            {
                e.ToTable("hd_diam_stage_0");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<DiamondStage4>(e =>
            {
                e.ToTable("hd_diam_stage_4");
                e.HasKey(r => r.Id);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-000000000029")]
    [Retain("hd-nt-parent", "Anchor")]
    private sealed class NullTenantParent
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000002a")]
    [Retain("hd-nt-child", "Anchor")]
    private sealed class NullTenantChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public Guid? TenantId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    private sealed class NullableTenantCascadeDbContext(
        DbContextOptions<NullableTenantCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<NullTenantParent>(e =>
            {
                e.ToTable("hd_nt_parents");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<NullTenantChild>(e =>
            {
                e.ToTable("hd_nt_children");
                e.HasKey(r => r.Id);
                e.HasOne<NullTenantParent>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000002b")]
    [Retain("hd-wt-plain", "Anchor")]
    private sealed class WrongTenantPlainRow
    {
        public int Id { get; set; }

        public Guid? TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [ExemptFromRetention("base TPT for wrong-tenant host delete test")]
    private abstract class WrongTenantTptBase
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000002c")]
    [Retain("hd-wt-tpt-leaf", "Anchor")]
    private sealed class WrongTenantTptLeaf : WrongTenantTptBase
    {
        public string? Detail { get; set; }
    }

    private sealed class WrongTenantDbContext(DbContextOptions<WrongTenantDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<WrongTenantPlainRow>(e =>
            {
                e.ToTable("hd_wt_plain");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<WrongTenantTptBase>(e =>
            {
                e.ToTable("hd_wt_tpt_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<WrongTenantTptLeaf>(e =>
            {
                e.ToTable("hd_wt_tpt_leaf");
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000002d")]
    [Retain("hd-etph-tpt-base", "Anchor")]
    private class EmptyTphTptParentBase
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class EmptyTphTptParentSub : EmptyTphTptParentBase
    {
        public string? SubNote { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000002e")]
    [Retain("hd-etph-abstract-base", "Anchor")]
    private abstract class EmptyTphAbstractChildBase
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [RetentionEntityId("6a000000-0000-0000-0000-00000000002f")]
    [Retain("hd-etph-concrete-child", "Anchor")]
    private sealed class EmptyTphConcreteChild : EmptyTphAbstractChildBase;

    private sealed class EmptyTphCascadeDbContext(
        DbContextOptions<EmptyTphCascadeDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<EmptyTphTptParentBase>(e =>
            {
                e.ToTable("hd_etph_tpt_base");
                e.HasKey(r => r.Id);
            });
            modelBuilder.Entity<EmptyTphTptParentSub>(e =>
            {
                e.ToTable("hd_etph_tpt_sub");
            });
            modelBuilder.Entity<EmptyTphAbstractChildBase>(e =>
            {
                e.ToTable("hd_etph_children");
                e.HasKey(r => r.Id);
                e.HasDiscriminator<string>("Kind").HasValue<EmptyTphConcreteChild>("concrete");
                e.HasOne<EmptyTphTptParentSub>()
                    .WithMany()
                    .HasForeignKey(r => r.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.ConfigureCohortTables();
        }
    }
}
