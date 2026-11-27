using System.Collections.Concurrent;
using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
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

        var ukRuns = 0;
        var ukOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_jurisdictionEntityId, ukTenantId, 1)],
            async ct =>
            {
                ukRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_jurisdiction WHERE "Id" = 1;""",
                    ct
                );
            },
            ukTenant
        );

        ukOutcome.Should().Be(HostDeleteOutcome.Protected);
        ukRuns.Should().Be(0);

        var usRuns = 0;
        var usOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_jurisdictionEntityId, usTenantId, 2)],
            async ct =>
            {
                usRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_jurisdiction WHERE "Id" = 2;""",
                    ct
                );
            },
            usTenant
        );

        usOutcome.Should().Be(HostDeleteOutcome.Executed);
        usRuns.Should().Be(1);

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
            var runs = 0;
            var outcome = await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_transParentEntityId, null, protectedId)],
                async _ => runs++
            );
            outcome
                .Should()
                .Be(
                    HostDeleteOutcome.Protected,
                    $"parent {protectedId} has a protected transitive cascade descendant"
                );
            runs.Should().Be(0);
        }

        var executedRuns = 0;
        var executedOutcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_transParentEntityId, null, 5)],
            async ct =>
            {
                executedRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_trans_parents WHERE "Id" = 5;""",
                    ct
                );
            }
        );

        executedOutcome.Should().Be(HostDeleteOutcome.Executed);
        executedRuns.Should().Be(1);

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

        var runs = 0;
        var outcome = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_matchSimpleParentId, null, 10, 20)],
            async ct =>
            {
                runs++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_ms_parents WHERE "KeyA" = 10 AND "KeyB" = 20;""",
                    ct
                );
            }
        );

        outcome.Should().Be(HostDeleteOutcome.Executed);
        runs.Should().Be(1);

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

        var blockedRuns = 0;
        var blocked = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_selfRefNodeEntityId, null, 1)],
            async _ => blockedRuns++
        );
        blocked.Should().Be(HostDeleteOutcome.Protected);
        blockedRuns.Should().Be(0);

        var allowedRuns = 0;
        var allowed = await scenario.Guard.ExecuteAsync(
            [RetainedRow.ForKey(_selfRefNodeEntityId, null, 10)],
            async ct =>
            {
                allowedRuns++;
                await ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_self_nodes WHERE "Id" = 10;""",
                    ct
                );
            }
        );
        allowed.Should().Be(HostDeleteOutcome.Executed);
        allowedRuns.Should().Be(1);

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
    public async Task LegalMin_boundary_instant_executes_at_exact_cutoff_and_protects_strictly_after_for_DateTimeOffset_and_DateOnly_and_allows_zero_and_null_anchor()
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
                ctx.Set<BoundaryZeroRow>().Add(new BoundaryZeroRow { Id = 1, Anchor = _fixedNow });
                await ctx.SaveChangesAsync();
            }
        );

        // DateTimeOffset: anchor == cutoff -> Executed; anchor > cutoff -> Protected;
        // NULL anchor -> Executed.
        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryDtoEntityId, null, 1)],
                ct =>
                    ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_boundary_dto WHERE "Id" = 1;""",
                        ct
                    )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryDtoEntityId, null, 2)],
                _ => throw new InvalidOperationException("must not run")
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Protected);

        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryDtoEntityId, null, 3)],
                ct =>
                    ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_boundary_dto WHERE "Id" = 3;""",
                        ct
                    )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        // DateOnly: anchor == cutoffDate -> Executed; anchor > cutoffDate -> Protected;
        // NULL anchor -> Executed.
        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryDateEntityId, null, 1)],
                ct =>
                    ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_boundary_date WHERE "Id" = 1;""",
                        ct
                    )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryDateEntityId, null, 2)],
                _ => throw new InvalidOperationException("must not run")
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Protected);

        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryDateEntityId, null, 3)],
                ct =>
                    ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_boundary_date WHERE "Id" = 3;""",
                        ct
                    )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        // LegalMin == RetentionPeriod.Zero -> Executed even with anchor == asOf.
        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_boundaryZeroEntityId, null, 1)],
                ct =>
                    ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_boundary_zero WHERE "Id" = 1;""",
                        ct
                    )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        (await scenario.Context.Set<BoundaryDtoRow>().Select(r => r.Id).ToListAsync())
            .Should()
            .Equal([2]);
        (await scenario.Context.Set<BoundaryDateRow>().Select(r => r.Id).ToListAsync())
            .Should()
            .Equal([2]);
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

        await WaitForUnGrantedLockAsync(scenario.Database.AdminConnectionString);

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

        await WaitForUnGrantedLockAsync(scenario.Database.AdminConnectionString);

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
        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_tphRetainedEntityId, null, 1)],
                _ => throw new InvalidOperationException("must not run")
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Protected);
        (
            await scenario.Guard.ExecuteAsync(
                [RetainedRow.ForKey(_tphRetainedEntityId, null, 2)],
                ct =>
                    ExecuteSqlAsync(
                        scenario.Context,
                        """DELETE FROM public.hd_tph WHERE "Id" = 2;""",
                        ct
                    )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        // TPT: anchor lives on base table; row 1 inside LegalMin -> Protected; row 2 -> Executed.
        (
            await scenario.Guard.ExecuteAsync([RetainedRow.ForKey(_tptSubEntityId, null, 1)], _ =>
                throw new InvalidOperationException("must not run")
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Protected);
        (
            await scenario.Guard.ExecuteAsync([RetainedRow.ForKey(_tptSubEntityId, null, 2)], ct =>
                ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_tpt_base WHERE "Id" = 2;""",
                    ct
                )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);

        // TPC: row 1 in concrete table A inside LegalMin -> Protected;
        // row 2 in concrete table B -> Executed.
        (
            await scenario.Guard.ExecuteAsync([RetainedRow.ForKey(_tpcBaseEntityId, null, 1)], _ =>
                throw new InvalidOperationException("must not run")
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Protected);
        (
            await scenario.Guard.ExecuteAsync([RetainedRow.ForKey(_tpcBaseEntityId, null, 2)], ct =>
                ExecuteSqlAsync(
                    scenario.Context,
                    """DELETE FROM public.hd_tpc_b WHERE "Id" = 2;""",
                    ct
                )
            )
        )
            .Should()
            .Be(HostDeleteOutcome.Executed);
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

        await WaitForUnGrantedLockCountAsync(scenario.Database.AdminConnectionString, 1);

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

        await WaitForUnGrantedLockCountAsync(scenario.Database.AdminConnectionString, 2);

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
            """UPDATE public.hd_tpt_owned_mid SET "MidNote" = 'concurrent' WHERE "Id" = 1;""",
            recentAnchor
        );

        await WaitForUnGrantedLockCountAsync(scenario.Database.AdminConnectionString, 2);

        releaseDeleteAction.SetResult();

        var guardOutcome = await guardTask;
        var insertSqlState = await insertChildTask;
        var updatedMidRows = await updateMidTask;

        guardOutcome.Should().Be(HostDeleteOutcome.Executed);
        insertSqlState.Should().Be(PostgresErrorCodes.ForeignKeyViolation);
        updatedMidRows.Should().Be(0);
        (await scenario.Context.Set<TptOwnedChild>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    // --- Shared helpers ---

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
                    ServiceDescriptor.Singleton<TimeProvider>(new FixedClock(_fixedNow))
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
        services.Replace(ServiceDescriptor.Singleton<TimeProvider>(new FixedClock(_fixedNow)));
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

    private static Task WaitForUnGrantedLockAsync(string connectionString) =>
        WaitForUnGrantedLockCountAsync(connectionString, 1);

    private static async Task WaitForUnGrantedLockCountAsync(
        string connectionString,
        int expectedCount
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        var deadline = DateTime.UtcNow.AddSeconds(5);

        while (DateTime.UtcNow < deadline)
        {
            await using var cmd = new NpgsqlCommand(
                """
                SELECT count(*)
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE a.datname = current_database()
                  AND NOT l.granted;
                """,
                conn
            );
            var count = Convert.ToInt64(
                await cmd.ExecuteScalarAsync(),
                CultureInfo.InvariantCulture
            );
            if (count >= expectedCount)
            {
                return;
            }

            await Task.Yield();
        }

        throw new TimeoutException(
            $"Timed out waiting for {expectedCount} concurrent actor(s) to block on row lock."
        );
    }

    private static async Task<int> ExecuteUpdateAsync(
        string connectionString,
        string sql,
        DateTimeOffset anchor
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("anchor", anchor);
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

    private sealed class FixedClock(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class DelegateRuleProvider(
        Func<RetentionResolutionContext, RetentionRule?> resolve
    ) : IRetentionRuleProvider
    {
        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        ) => Task.FromResult(resolve(context));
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

        public DateTimeOffset Anchor { get; set; }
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

        public DateTimeOffset Anchor { get; set; }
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
}
