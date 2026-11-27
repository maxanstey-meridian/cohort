using System.Diagnostics.CodeAnalysis;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Domain;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

public sealed class HostDeleteCascadePlannerTests
{
    private static readonly Guid _idA = Guid.Parse("51000000-0000-0000-0000-000000000001");
    private static readonly Guid _idB = Guid.Parse("51000000-0000-0000-0000-000000000002");
    private static readonly Guid _idC = Guid.Parse("51000000-0000-0000-0000-000000000003");
    private static readonly Guid _idD = Guid.Parse("51000000-0000-0000-0000-000000000004");

    private static readonly Guid _tenant1 = Guid.Parse("61000000-0000-0000-0000-000000000001");
    private static readonly Guid _tenant2 = Guid.Parse("61000000-0000-0000-0000-000000000002");

    private static readonly DateTimeOffset _fixedNow = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    // --- HostDeleteCascadePlanner tests ---

    [Fact]
    public void Planner_discovers_direct_cascade_retained_child()
    {
        var parent = PlainEntity(_idA, "parent", "public", "parents");
        var child = PlainEntity(_idB, "child", "public", "children");
        var registry = new FakeRetentionRegistry(parent, child);
        var edges = new[]
        {
            Edge(
                1,
                "fk_child_parent",
                "public",
                "children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent], registry, edges);

        var path = plans[_idA].Should().ContainSingle().Subject;
        path.TargetSchema.Should().Be("public");
        path.TargetTable.Should().Be("parents");
        path.DescendantEntity.EntityId.Should().Be(_idB);
        path.Hops.Should().ContainSingle();
        path.Hops[0].ChildTable.Should().Be("children");
        path.Hops[0].ParentTable.Should().Be("parents");
        path.Hops[0].IsSelfReference.Should().BeFalse();
    }

    [Fact]
    public void Planner_discovers_transitive_cascade_through_unmarked_middle()
    {
        var parent = PlainEntity(_idA, "parent", "public", "parents");
        var leaf = PlainEntity(_idB, "leaf", "public", "retained_leaves");
        var registry = new FakeRetentionRegistry(parent, leaf);
        var edges = new[]
        {
            Edge(
                1,
                "fk_mid_parent",
                "public",
                "unmarked_mid",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_leaf_mid",
                "public",
                "retained_leaves",
                ["mid_id"],
                "public",
                "unmarked_mid",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent], registry, edges);

        var path = plans[_idA].Should().ContainSingle().Subject;
        path.DescendantEntity.EntityId.Should().Be(_idB);
        path.Hops.Select(h => h.ChildTable).Should().Equal("unmarked_mid", "retained_leaves");
    }

    [Fact]
    public void Planner_continues_past_retained_middle_to_discover_retained_grandchild()
    {
        var parent = PlainEntity(_idA, "parent", "public", "parents");
        var middle = PlainEntity(_idB, "middle", "public", "retained_middle");
        var grandchild = PlainEntity(_idC, "grandchild", "public", "retained_grandchildren");
        var registry = new FakeRetentionRegistry(parent, middle, grandchild);
        var edges = new[]
        {
            Edge(
                1,
                "fk_mid_parent",
                "public",
                "retained_middle",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_gc_mid",
                "public",
                "retained_grandchildren",
                ["mid_id"],
                "public",
                "retained_middle",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent], registry, edges);

        plans[_idA].Should().HaveCount(2);
        plans[_idA][0].DescendantEntity.EntityId.Should().Be(_idB);
        plans[_idA][0].Hops.Select(h => h.ChildTable).Should().Equal("retained_middle");
        plans[_idA][1].DescendantEntity.EntityId.Should().Be(_idC);
        plans[_idA]
            [1]
            .Hops.Select(h => h.ChildTable)
            .Should()
            .Equal("retained_middle", "retained_grandchildren");
    }

    [Fact]
    public void Planner_ignores_non_cascade_delete_actions()
    {
        var parent = PlainEntity(_idA, "parent", "public", "parents");
        var restrictChild = PlainEntity(_idB, "restrict", "public", "restrict_children");
        var noActionChild = PlainEntity(_idC, "noaction", "public", "noaction_children");
        var setNullChild = PlainEntity(_idD, "setnull", "public", "setnull_children");
        var registry = new FakeRetentionRegistry(
            parent,
            restrictChild,
            noActionChild,
            setNullChild
        );
        var edges = new[]
        {
            Edge(
                1,
                "fk_restrict",
                "public",
                "restrict_children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                2,
                "fk_noaction",
                "public",
                "noaction_children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.NoAction
            ),
            Edge(
                3,
                "fk_setnull",
                "public",
                "setnull_children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.SetNull
            ),
            Edge(
                4,
                "fk_setdefault",
                "public",
                "setnull_children",
                ["other_parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.SetDefault
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent], registry, edges);

        plans[_idA].Should().BeEmpty();
    }

    [Fact]
    public void Planner_emits_all_retained_tph_owners_and_continues_to_descendants()
    {
        var parent = PlainEntity(_idA, "parent", "public", "parents");
        var tphSub1 = TphEntity(_idB, "tph1", "public", "tph_items", "Sub1");
        var tphSub2 = TphEntity(_idC, "tph2", "public", "tph_items", "Sub2");
        var grandchild = PlainEntity(_idD, "gc", "public", "retained_gc");
        var registry = new FakeRetentionRegistry(parent, tphSub1, tphSub2, grandchild);
        var edges = new[]
        {
            Edge(
                1,
                "fk_tph_parent",
                "public",
                "tph_items",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_gc_tph",
                "public",
                "retained_gc",
                ["tph_id"],
                "public",
                "tph_items",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent], registry, edges);

        plans[_idA].Should().HaveCount(3);
        plans[_idA][0].DescendantEntity.EntityId.Should().Be(_idB);
        plans[_idA][0].Hops.Select(h => h.ChildTable).Should().Equal("tph_items");
        plans[_idA][1].DescendantEntity.EntityId.Should().Be(_idC);
        plans[_idA][1].Hops.Select(h => h.ChildTable).Should().Equal("tph_items");
        plans[_idA][2].DescendantEntity.EntityId.Should().Be(_idD);
        plans[_idA][2].Hops.Select(h => h.ChildTable).Should().Equal("tph_items", "retained_gc");
    }

    [Fact]
    public void Planner_excludes_self_owned_tpt_link_but_follows_separately_retained_tpt_subtype()
    {
        var baseTarget = Table("public", "tpt_base");
        var ownedDerivedTarget = Table("public", "tpt_owned_derived");
        var separateSubTarget = Table("public", "tpt_separate_sub");

        var ownedLink = new TptInheritanceLink(
            "public",
            "tpt_owned_derived",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );
        var separateLink = new TptInheritanceLink(
            "public",
            "tpt_separate_sub",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );

        var tptBase = new RetainedEntityMetadata(
            typeof(EntityA),
            _idA,
            "tpt-base",
            "tpt_base",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Tpt,
            PhysicalTables: [baseTarget, ownedDerivedTarget],
            TphFilter: null,
            TptHierarchy: new TptHierarchyMetadata(
                AncestorTables: [],
                OwnedDescendantTables: [ownedDerivedTarget],
                ExcludedSubtypeTables: [separateSubTarget],
                InheritanceLinks: [ownedLink, separateLink],
                AnchorTableIndex: -1,
                TenantTableIndex: null
            ),
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var tptSeparateSub = new RetainedEntityMetadata(
            typeof(EntityB),
            _idB,
            "tpt-separate-sub",
            "tpt_separate_sub",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Tpt,
            PhysicalTables: [separateSubTarget, baseTarget],
            TphFilter: null,
            TptHierarchy: new TptHierarchyMetadata(
                AncestorTables: [baseTarget],
                OwnedDescendantTables: [],
                ExcludedSubtypeTables: [],
                InheritanceLinks: [ownedLink, separateLink],
                AnchorTableIndex: 0,
                TenantTableIndex: null
            ),
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var derivedChild = PlainEntity(_idC, "derived-child", "public", "owned_derived_children");
        var registry = new FakeRetentionRegistry(tptBase, tptSeparateSub, derivedChild);

        var edges = new[]
        {
            Edge(
                1,
                "fk_tpt_owned",
                "public",
                "tpt_owned_derived",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_tpt_separate",
                "public",
                "tpt_separate_sub",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_child_owned_derived",
                "public",
                "owned_derived_children",
                ["derived_id"],
                "public",
                "tpt_owned_derived",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([tptBase, tptSeparateSub], registry, edges);

        // Base target excludes self-owned tpt_owned_derived -> tpt_base, discovers tpt_separate_sub
        // via tpt_base, and discovers owned_derived_children directly from tpt_owned_derived.
        plans[_idA].Should().HaveCount(2);
        plans[_idA]
            .Should()
            .ContainSingle(p =>
                p.TargetTable == "tpt_base"
                && p.DescendantEntity.EntityId == _idB
                && p.Hops.Count == 1
                && p.Hops[0].ChildTable == "tpt_separate_sub"
            );
        plans[_idA]
            .Should()
            .ContainSingle(p =>
                p.TargetTable == "tpt_owned_derived"
                && p.DescendantEntity.EntityId == _idC
                && p.Hops.Count == 1
                && p.Hops[0].ChildTable == "owned_derived_children"
            );
        plans[_idA].Should().NotContain(p => p.DescendantEntity.EntityId == _idA);

        // Separately retained subtype excludes its own tpt_separate_sub -> tpt_base link so it does
        // not emit itself as a cascade descendant.
        plans[_idB].Should().NotContain(p => p.DescendantEntity.EntityId == _idB);
    }

    [Fact]
    public void Planner_terminates_on_cyclic_cascades_and_discovers_both_diamond_paths()
    {
        var entityA = PlainEntity(_idA, "a", "public", "table_a");
        var entityB = PlainEntity(_idB, "b", "public", "table_b");
        var entityC = PlainEntity(_idC, "c", "public", "table_c");
        var entityD = PlainEntity(_idD, "d", "public", "table_d");
        var registry = new FakeRetentionRegistry(entityA, entityB, entityC, entityD);

        var edges = new[]
        {
            // Cycle A <-> B
            Edge(
                1,
                "fk_b_a",
                "public",
                "table_b",
                ["a_id"],
                "public",
                "table_a",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_a_b",
                "public",
                "table_a",
                ["b_id"],
                "public",
                "table_b",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            // Diamond A -> B -> D and A -> C -> D
            Edge(
                3,
                "fk_c_a",
                "public",
                "table_c",
                ["a_id"],
                "public",
                "table_a",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                4,
                "fk_d_b",
                "public",
                "table_d",
                ["b_id"],
                "public",
                "table_b",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                5,
                "fk_d_c",
                "public",
                "table_d",
                ["c_id"],
                "public",
                "table_c",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([entityA, entityC], registry, edges);

        // Discovers B (1 hop), C (1 hop), A via B (2 hops), D via B (2 hops), D via C (2 hops),
        // and C via B -> A (3 hops), D via B -> A -> C (4 hops) — all finite with no infinite loop.
        plans[_idA]
            .Should()
            .Contain(p => p.DescendantEntity.EntityId == _idB && p.Hops.Count == 1);
        plans[_idA]
            .Should()
            .Contain(p =>
                p.DescendantEntity.EntityId == _idA
                && p.Hops.Count == 2
                && p.Hops[0].ChildTable == "table_b"
                && p.Hops[1].ChildTable == "table_a"
            );
        plans[_idA]
            .Should()
            .Contain(p =>
                p.DescendantEntity.EntityId == _idD
                && p.Hops.Count == 2
                && p.Hops[0].ChildTable == "table_b"
                && p.Hops[1].ChildTable == "table_d"
            );
        plans[_idA]
            .Should()
            .Contain(p =>
                p.DescendantEntity.EntityId == _idD
                && p.Hops.Count == 2
                && p.Hops[0].ChildTable == "table_c"
                && p.Hops[1].ChildTable == "table_d"
            );

        // Every path from entityA starts inside the {table_a, table_b} multi-table SCC and carries
        // its sorted CycleEdges: (table_a -> table_b), then (table_b -> table_a).
        foreach (var path in plans[_idA])
        {
            path.CycleEdges.Should().HaveCount(2);
            path.CycleEdges[0].ParentSchema.Should().Be("public");
            path.CycleEdges[0].ParentTable.Should().Be("table_a");
            path.CycleEdges[0].ChildSchema.Should().Be("public");
            path.CycleEdges[0].ChildTable.Should().Be("table_b");
            path.CycleEdges[0].ChildColumns.Should().Equal("a_id");
            path.CycleEdges[0].ParentColumns.Should().Equal("id");
            path.CycleEdges[0].IsSelfReference.Should().BeFalse();

            path.CycleEdges[1].ParentSchema.Should().Be("public");
            path.CycleEdges[1].ParentTable.Should().Be("table_b");
            path.CycleEdges[1].ChildSchema.Should().Be("public");
            path.CycleEdges[1].ChildTable.Should().Be("table_a");
            path.CycleEdges[1].ChildColumns.Should().Equal("b_id");
            path.CycleEdges[1].ParentColumns.Should().Equal("id");
            path.CycleEdges[1].IsSelfReference.Should().BeFalse();
        }

        // Acyclic planning from entityC produces entityC -> entityD with empty CycleEdges.
        var acyclicPath = plans[_idC].Should().ContainSingle().Subject;
        acyclicPath.DescendantEntity.EntityId.Should().Be(_idD);
        acyclicPath.Hops.Select(h => h.ChildTable).Should().Equal("table_d");
        acyclicPath.CycleEdges.Should().BeEmpty();
    }

    [Fact]
    public void Planner_collects_deduplicated_sorted_cycle_edges_across_prefix_self_ref_and_multiple_sccs()
    {
        var root = PlainEntity(_idA, "root", "public", "root_table");
        var leaf = PlainEntity(_idB, "leaf", "public", "scc2_y");
        var registry = new FakeRetentionRegistry(root, leaf);

        var edges = new[]
        {
            // Prefix into SCC1 {scc1_a, scc1_b}
            Edge(
                1,
                "fk_scc1a_root",
                "public",
                "scc1_a",
                ["root_id"],
                "public",
                "root_table",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            // SCC1 edges (including a duplicate constraint with same columns and a self-ref)
            Edge(
                2,
                "fk_scc1b_scc1a_1",
                "public",
                "scc1_b",
                ["a_id"],
                "public",
                "scc1_a",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_scc1b_scc1a_dup",
                "public",
                "scc1_b",
                ["a_id"],
                "public",
                "scc1_a",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                4,
                "fk_scc1a_scc1b",
                "public",
                "scc1_a",
                ["b_id"],
                "public",
                "scc1_b",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                5,
                "fk_scc1a_self",
                "public",
                "scc1_a",
                ["parent_id"],
                "public",
                "scc1_a",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            // Bridge from SCC1 to SCC2 {scc2_x, scc2_y}
            Edge(
                6,
                "fk_scc2x_scc1b",
                "public",
                "scc2_x",
                ["b_id"],
                "public",
                "scc1_b",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            // SCC2 edges
            Edge(
                7,
                "fk_scc2y_scc2x",
                "public",
                "scc2_y",
                ["x_id"],
                "public",
                "scc2_x",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                8,
                "fk_scc2x_scc2y",
                "public",
                "scc2_x",
                ["y_id"],
                "public",
                "scc2_y",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([root], registry, edges);

        plans[_idA].Should().NotBeEmpty();
        foreach (var path in plans[_idA])
        {
            // Merged, deduplicated, and sorted by (ParentSchema, ParentTable, ChildSchema, ...)
            path.CycleEdges.Select(e => (e.ParentTable, e.ChildTable, e.IsSelfReference))
                .Should()
                .Equal(
                    ("scc1_a", "scc1_a", true),
                    ("scc1_a", "scc1_b", false),
                    ("scc1_b", "scc1_a", false),
                    ("scc2_x", "scc2_y", false),
                    ("scc2_y", "scc2_x", false)
                );
        }
    }

    [Fact]
    public void Planner_supports_direct_and_intermediate_self_referencing_cascades_without_infinite_recursion()
    {
        var parent = PlainEntity(_idA, "parent", "public", "parents");
        var node = PlainEntity(_idB, "node", "public", "nodes");
        var registry = new FakeRetentionRegistry(parent, node);
        var edges = new[]
        {
            Edge(
                1,
                "fk_node_parent",
                "public",
                "nodes",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_node_self",
                "public",
                "nodes",
                ["parent_node_id"],
                "public",
                "nodes",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent, node], registry, edges);

        var directSelf = plans[_idB].Should().ContainSingle().Subject;
        directSelf.DescendantEntity.EntityId.Should().Be(_idB);
        directSelf.Hops.Should().ContainSingle();
        directSelf.Hops[0].ChildTable.Should().Be("nodes");
        directSelf.Hops[0].ParentTable.Should().Be("nodes");
        directSelf.Hops[0].IsSelfReference.Should().BeTrue();
        directSelf.CycleEdges.Should().BeEmpty();

        plans[_idA].Should().HaveCount(2);
        plans[_idA][0].DescendantEntity.EntityId.Should().Be(_idB);
        plans[_idA][0].Hops.Should().ContainSingle();
        plans[_idA][0].Hops[0].IsSelfReference.Should().BeFalse();
        plans[_idA][0].CycleEdges.Should().BeEmpty();

        plans[_idA][1].DescendantEntity.EntityId.Should().Be(_idB);
        plans[_idA][1].Hops.Should().HaveCount(2);
        plans[_idA][1].Hops[0].IsSelfReference.Should().BeFalse();
        plans[_idA][1].Hops[1].IsSelfReference.Should().BeTrue();
        plans[_idA][1].CycleEdges.Should().BeEmpty();
    }

    // --- HostDeleteGuardService unit tests ---

    [Fact]
    public async Task Service_rejects_null_rows_or_null_delete_action()
    {
        var entity = PlainEntity(_idA, "cat-a", "public", "items");
        var harness = CreateService(SingleTenantOptions(), [entity]);

        var actNullRows = () => harness.Service.ExecuteAsync(null!, _ => Task.CompletedTask);
        await actNullRows.Should().ThrowAsync<ArgumentNullException>();

        var actNullAction = () => harness.Service.ExecuteAsync([], null!);
        await actNullAction.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task Service_empty_rows_validates_tenancy_invokes_delete_once_and_skips_store_and_rules()
    {
        var entity = PlainEntity(_idA, "cat-a", "public", "items");
        var singleRuleProvider = new FakeRetentionRuleProvider(_ => new RetentionRule(
            RetentionPeriod.Zero,
            RetentionStrategy.Purge
        ));
        var singleHarness = CreateService(
            SingleTenantOptions(),
            [entity],
            ruleProvider: singleRuleProvider
        );

        var deleteRuns = 0;
        var outcome = await singleHarness.Service.ExecuteAsync([], _ =>
        {
            deleteRuns++;
            return Task.CompletedTask;
        });

        outcome.Should().Be(HostDeleteOutcome.Executed);
        deleteRuns.Should().Be(1);
        singleHarness.Readiness.Calls.Should().Be(1);
        singleHarness.Store.Calls.Should().BeEmpty();
        singleRuleProvider.ReceivedContexts.Should().BeEmpty();

        var invalidSingle = () =>
            singleHarness.Service.ExecuteAsync(
                [],
                _ => Task.CompletedTask,
                new TenantContext(_tenant1)
            );
        await invalidSingle.Should().ThrowAsync<ArgumentException>();

        var multiRuleProvider = new FakeRetentionRuleProvider(_ => new RetentionRule(
            RetentionPeriod.Zero,
            RetentionStrategy.Purge
        ));
        var multiHarness = CreateService(
            MultiTenantOptions(),
            [entity],
            ruleProvider: multiRuleProvider
        );
        var invalidMulti = () =>
            multiHarness.Service.ExecuteAsync(
                [],
                _ => Task.CompletedTask,
                new TenantContext(Guid.Empty)
            );
        await invalidMulti.Should().ThrowAsync<ArgumentException>();

        var multiRuns = 0;
        var multiOutcome = await multiHarness.Service.ExecuteAsync(
            [],
            _ =>
            {
                multiRuns++;
                return Task.CompletedTask;
            },
            new TenantContext(_tenant1)
        );
        multiOutcome.Should().Be(HostDeleteOutcome.Executed);
        multiRuns.Should().Be(1);
        multiRuleProvider.ReceivedContexts.Should().BeEmpty();
    }

    [Fact]
    public async Task Service_throws_when_rule_provider_is_missing_for_non_empty_rows()
    {
        var entity = PlainEntity(_idA, "cat-a", "public", "items");
        var harness = CreateServiceWithoutRuleProvider(SingleTenantOptions(), [entity]);

        var actEmpty = () => harness.Service.ExecuteAsync([], _ => Task.CompletedTask);

        await actEmpty
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*IRetentionRuleProvider*");

        var actNonEmpty = () =>
            harness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, null, 1)], _ =>
                Task.CompletedTask
            );

        await actNonEmpty
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*IRetentionRuleProvider*");
    }

    [Fact]
    public async Task Service_validates_row_null_unknown_entity_and_key_count()
    {
        var entity = PlainEntity(_idA, "cat-a", "public", "items");
        var harness = CreateService(SingleTenantOptions(), [entity]);

        var actNullRow = () => harness.Service.ExecuteAsync([null!], _ => Task.CompletedTask);
        await actNullRow.Should().ThrowAsync<ArgumentException>();

        var actUnknown = () =>
            harness.Service.ExecuteAsync([RetainedRow.ForKey(_idB, null, 1)], _ =>
                Task.CompletedTask
            );
        await actUnknown.Should().ThrowAsync<ArgumentException>();

        var actWrongKeyCount = () =>
            harness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, null, 1, 2)], _ =>
                Task.CompletedTask
            );
        await actWrongKeyCount.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Service_validates_single_tenant_and_multi_tenant_compatibility()
    {
        var singleEntity = PlainEntity(_idA, "cat-a", "public", "items");
        var singleHarness = CreateService(SingleTenantOptions(), [singleEntity]);

        var actSingleWithTenantArg = () =>
            singleHarness.Service.ExecuteAsync(
                [RetainedRow.ForKey(_idA, null, 1)],
                _ => Task.CompletedTask,
                new TenantContext(_tenant1)
            );
        await actSingleWithTenantArg.Should().ThrowAsync<ArgumentException>();

        var actSingleWithRowTenant = () =>
            singleHarness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, _tenant1, 1)], _ =>
                Task.CompletedTask
            );
        await actSingleWithRowTenant.Should().ThrowAsync<ArgumentException>();

        var tenanted = MultiTenantEntity(_idA, "cat-tenanted", "public", "tenanted_items");
        var tenantless = PlainEntity(_idB, "cat-tenantless", "public", "tenantless_items");
        var multiHarness = CreateService(MultiTenantOptions(), [tenanted, tenantless]);

        var actEmptyTenantArg = () =>
            multiHarness.Service.ExecuteAsync(
                [RetainedRow.ForKey(_idA, _tenant1, 1)],
                _ => Task.CompletedTask,
                new TenantContext(Guid.Empty)
            );
        await actEmptyTenantArg.Should().ThrowAsync<ArgumentException>();

        var actTenantlessWithTenantId = () =>
            multiHarness.Service.ExecuteAsync([RetainedRow.ForKey(_idB, _tenant1, 1)], _ =>
                Task.CompletedTask
            );
        await actTenantlessWithTenantId.Should().ThrowAsync<ArgumentException>();

        var actTenantedWithNullTenantId = () =>
            multiHarness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, null, 1)], _ =>
                Task.CompletedTask
            );
        await actTenantedWithNullTenantId.Should().ThrowAsync<ArgumentException>();

        var actTenantedWithEmptyTenantId = () =>
            multiHarness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, Guid.Empty, 1)], _ =>
                Task.CompletedTask
            );
        await actTenantedWithEmptyTenantId.Should().ThrowAsync<ArgumentException>();

        var actMismatchedTenantArg = () =>
            multiHarness.Service.ExecuteAsync(
                [RetainedRow.ForKey(_idA, _tenant1, 1)],
                _ => Task.CompletedTask,
                new TenantContext(_tenant2)
            );
        await actMismatchedTenantArg.Should().ThrowAsync<ArgumentException>();

        var actMixedRowTenants = () =>
            multiHarness.Service.ExecuteAsync(
                [RetainedRow.ForKey(_idA, _tenant1, 1), RetainedRow.ForKey(_idA, _tenant2, 2)],
                _ => Task.CompletedTask
            );
        await actMixedRowTenants.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Service_forwards_tenant_context_verbatim_and_passes_null_for_tenantless_descendant()
    {
        var parent = MultiTenantEntity(_idA, "parent-cat", "public", "parents");
        var tenantlessChild = PlainEntity(_idB, "tenantless-child-cat", "public", "children");
        var edges = new[]
        {
            Edge(
                1,
                "fk_child_parent",
                "public",
                "children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var ruleProvider = new FakeRetentionRuleProvider(ctx =>
            ctx.Category == "parent-cat"
                ? new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
                : new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(7)
                )
        );

        var harness = CreateService(
            MultiTenantOptions(timeZone: "Europe/London"),
            [parent, tenantlessChild],
            edges: edges,
            ruleProvider: ruleProvider,
            storeOutcome: HostDeleteOutcome.Protected
        );

        var suppliedTenant = new TenantContext(
            _tenant1,
            "UK",
            new Dictionary<string, string> { ["tier"] = "regulated" }
        );

        var outcome = await harness.Service.ExecuteAsync(
            [RetainedRow.ForKey(_idA, _tenant1, 42)],
            _ => Task.CompletedTask,
            suppliedTenant
        );

        outcome.Should().Be(HostDeleteOutcome.Protected);
        harness
            .Scope.Contexts.Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.Tenant(_tenant1));

        ruleProvider
            .ReceivedContexts.Should()
            .ContainSingle(c =>
                c.Category == "parent-cat"
                && ReferenceEquals(c.Tenant, suppliedTenant)
                && c.Now == _fixedNow
            );
        ruleProvider
            .ReceivedContexts.Should()
            .ContainSingle(c =>
                c.Category == "tenantless-child-cat" && c.Tenant == null && c.Now == _fixedNow
            );

        var londonTz = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        var call = harness.Store.Calls.Should().ContainSingle().Subject;
        call.AsOfUtc.Should().Be(_fixedNow.ToUniversalTime());

        var target = call.Targets.Should().ContainSingle().Subject;
        target
            .LegalMinCutoff.Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(_fixedNow, RetentionPeriod.FromDays(30), londonTz),
                    CalendarCutoff.ComputeDate(_fixedNow, RetentionPeriod.FromDays(30), londonTz)
                )
            );
        var cascadeTarget = target.CascadeTargets.Should().ContainSingle().Subject;
        cascadeTarget.DescendantEntity.EntityId.Should().Be(_idB);
        cascadeTarget
            .LegalMinCutoff.Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(_fixedNow, RetentionPeriod.FromDays(7), londonTz),
                    CalendarCutoff.ComputeDate(_fixedNow, RetentionPeriod.FromDays(7), londonTz)
                )
            );
    }

    [Fact]
    public async Task Service_treats_zero_or_null_legal_min_and_missing_rule_as_no_cutoff_and_deduplicates_resolution()
    {
        var entityZero = PlainEntity(_idA, "cat-zero", "public", "items_zero");
        var entityNullMin = PlainEntity(_idB, "cat-null-min", "public", "items_null_min");
        var entityNoRule = PlainEntity(_idC, "cat-no-rule", "public", "items_no_rule");

        var ruleProvider = new FakeRetentionRuleProvider(ctx =>
            ctx.Category switch
            {
                "cat-zero" => new RetentionRule(
                    RetentionPeriod.FromDays(10),
                    RetentionStrategy.Purge,
                    RetentionPeriod.Zero
                ),
                "cat-null-min" => new RetentionRule(
                    RetentionPeriod.FromDays(10),
                    RetentionStrategy.Purge,
                    LegalMin: null
                ),
                _ => null,
            }
        );

        var harness = CreateService(
            SingleTenantOptions(),
            [entityZero, entityNullMin, entityNoRule],
            ruleProvider: ruleProvider
        );

        var outcome = await harness.Service.ExecuteAsync(
            [
                RetainedRow.ForKey(_idA, null, 1),
                RetainedRow.ForKey(_idA, null, 2),
                RetainedRow.ForKey(_idB, null, 1),
                RetainedRow.ForKey(_idC, null, 1),
            ],
            _ => Task.CompletedTask
        );

        outcome.Should().Be(HostDeleteOutcome.Executed);
        harness
            .Scope.Contexts.Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));

        // Each distinct entity is resolved exactly once even though _idA has 2 rows.
        ruleProvider.ReceivedContexts.Should().HaveCount(3);

        var call = harness.Store.Calls.Should().ContainSingle().Subject;
        call.Targets.Should().HaveCount(4);
        call.Targets.Should().OnlyContain(t => t.LegalMinCutoff == null);
    }

    [Fact]
    public async Task Service_infers_tenant_context_from_row_when_tenant_arg_is_null_and_uses_system_scope_for_tenantless_only()
    {
        var tenanted = MultiTenantEntity(_idA, "cat-tenanted", "public", "tenanted_items");
        var tenantless = PlainEntity(_idB, "cat-tenantless", "public", "tenantless_items");

        var ruleProvider = new FakeRetentionRuleProvider(_ => new RetentionRule(
            RetentionPeriod.Zero,
            RetentionStrategy.Purge
        ));
        var harness = CreateService(
            MultiTenantOptions(),
            [tenanted, tenantless],
            ruleProvider: ruleProvider
        );

        await harness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, _tenant1, 1)], _ =>
            Task.CompletedTask
        );

        harness.Scope.Contexts.Last().Should().Be(new RetentionExecutionContext.Tenant(_tenant1));
        ruleProvider.ReceivedContexts.Last().Tenant.Should().Be(new TenantContext(_tenant1));

        await harness.Service.ExecuteAsync([RetainedRow.ForKey(_idB, null, 1)], _ =>
            Task.CompletedTask
        );

        harness
            .Scope.Contexts.Last()
            .Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));
        ruleProvider.ReceivedContexts.Last().Tenant.Should().BeNull();
    }

    [Fact]
    public async Task Service_multi_tenant_tenantless_parent_cascading_to_tenanted_child_uses_cached_per_tenant_legal_min_callback()
    {
        var tenantlessParent = PlainEntity(_idA, "parent-cat", "public", "parents");
        var tenantedChild = MultiTenantEntity(_idB, "child-cat", "public", "children");
        var edges = new[]
        {
            Edge(
                1,
                "fk_child_parent",
                "public",
                "children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var ruleProvider = new FakeRetentionRuleProvider(ctx =>
            ctx.Category switch
            {
                "parent-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(5)
                ),
                "child-cat" when ctx.Tenant?.Id == _tenant1 => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                ),
                "child-cat" when ctx.Tenant?.Id == _tenant2 => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.Zero
                ),
                _ => throw new InvalidOperationException(
                    $"Unexpected rule resolution: category={ctx.Category}, tenant={ctx.Tenant?.Id}"
                ),
            }
        );

        var harness = CreateService(
            MultiTenantOptions(timeZone: "Europe/London"),
            [tenantlessParent, tenantedChild],
            edges: edges,
            ruleProvider: ruleProvider
        );

        await harness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, null, 1)], _ =>
            Task.CompletedTask
        );

        // Tenanted descendant was NOT eagerly resolved with Tenant == null.
        ruleProvider
            .ReceivedContexts.Should()
            .ContainSingle(c => c.Category == "parent-cat" && c.Tenant == null);
        ruleProvider.ReceivedContexts.Should().NotContain(c => c.Category == "child-cat");

        var call = harness.Store.Calls.Should().ContainSingle().Subject;
        var target = call.Targets.Should().ContainSingle().Subject;
        target.ResolveTenantLegalMinCutoff.Should().BeNull();

        var cascadeTarget = target.CascadeTargets.Should().ContainSingle().Subject;
        cascadeTarget.DescendantEntity.EntityId.Should().Be(_idB);
        cascadeTarget.LegalMinCutoff.Should().BeNull();
        cascadeTarget.ResolveTenantLegalMinCutoff.Should().NotBeNull();

        var londonTz = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        var expectedTenant1Cutoff = new HostDeleteLegalMinCutoff(
            CalendarCutoff.Compute(_fixedNow, RetentionPeriod.FromDays(30), londonTz),
            CalendarCutoff.ComputeDate(_fixedNow, RetentionPeriod.FromDays(30), londonTz)
        );

        var cutoff1First = await cascadeTarget.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        var cutoff1Second = await cascadeTarget.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        var cutoff2First = await cascadeTarget.ResolveTenantLegalMinCutoff!(
            _tenant2,
            CancellationToken.None
        );
        var cutoff2Second = await cascadeTarget.ResolveTenantLegalMinCutoff!(
            _tenant2,
            CancellationToken.None
        );

        cutoff1First.Should().Be(expectedTenant1Cutoff);
        cutoff1Second.Should().Be(expectedTenant1Cutoff);
        cutoff2First.Should().BeNull();
        cutoff2Second.Should().BeNull();

        // Memoised per (EntityId, TenantId): each tenant was resolved exactly once.
        ruleProvider
            .ReceivedContexts.Where(c => c.Category == "child-cat")
            .Select(c => c.Tenant!.Id)
            .Should()
            .Equal(_tenant1, _tenant2);
    }

    [Fact]
    public async Task Service_populates_fallback_subtype_targets_for_dual_marked_tph_base_with_per_tenant_and_eager_cutoffs()
    {
        var tphBase = new RetainedEntityMetadata(
            typeof(HierarchyBase),
            _idA,
            "tph-base-cat",
            "tph_items",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Tph,
            PhysicalTables: [Table("public", "tph_items")],
            TphFilter: new TphFilterMetadata(
                new ColumnMetadata("discriminator", typeof(string), "text", ValueConverter: null),
                MatchesAllRows: false,
                IncludedDiscriminatorValues: ["Base"]
            ),
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        // Register derived subtypes in reverse EntityId order to verify deterministic sorting.
        var tphDerivedTenanted = new RetainedEntityMetadata(
            typeof(HierarchyDerivedTwo),
            _idC,
            "tph-derived-tenanted-cat",
            "tph_items",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: TenantColumn(),
            IsTenantNullable: false,
            IsTenantless: false,
            EntityMappingKind.Tph,
            PhysicalTables: [Table("public", "tph_items", TenantColumn())],
            TphFilter: new TphFilterMetadata(
                new ColumnMetadata("discriminator", typeof(string), "text", ValueConverter: null),
                MatchesAllRows: false,
                IncludedDiscriminatorValues: ["DerivedTwo"]
            ),
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var tphDerivedTenantless = new RetainedEntityMetadata(
            typeof(HierarchyDerivedOne),
            _idB,
            "tph-derived-tenantless-cat",
            "tph_items",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Tph,
            PhysicalTables: [Table("public", "tph_items")],
            TphFilter: new TphFilterMetadata(
                new ColumnMetadata("discriminator", typeof(string), "text", ValueConverter: null),
                MatchesAllRows: false,
                IncludedDiscriminatorValues: ["DerivedOne"]
            ),
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var derivedChild = PlainEntity(_idD, "derived-child-cat", "public", "derived_children");

        var edges = new[]
        {
            Edge(
                1,
                "fk_child_tph",
                "public",
                "derived_children",
                ["tph_id"],
                "public",
                "tph_items",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var ruleProvider = new FakeRetentionRuleProvider(ctx =>
            ctx.Category switch
            {
                "tph-base-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(5)
                ),
                "tph-derived-tenantless-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(14)
                ),
                "tph-derived-tenanted-cat" when ctx.Tenant?.Id == _tenant1 => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(60)
                ),
                "derived-child-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(3)
                ),
                _ => throw new InvalidOperationException(
                    $"Unexpected rule resolution: category={ctx.Category}, tenant={ctx.Tenant?.Id}"
                ),
            }
        );

        var harness = CreateService(
            MultiTenantOptions(),
            [tphBase, tphDerivedTenanted, tphDerivedTenantless, derivedChild],
            edges: edges,
            ruleProvider: ruleProvider
        );

        await harness.Service.ExecuteAsync([RetainedRow.ForKey(_idA, null, 77)], _ =>
            Task.CompletedTask
        );

        // Tenanted derived subtype was not eagerly resolved with Tenant == null.
        ruleProvider
            .ReceivedContexts.Should()
            .NotContain(c => c.Category == "tph-derived-tenanted-cat");

        var target = harness
            .Store.Calls.Should()
            .ContainSingle()
            .Subject.Targets.Should()
            .ContainSingle()
            .Subject;
        target.FallbackSubtypeTargets.Should().NotBeNull();
        target.FallbackSubtypeTargets!.Select(f => f.Entity.EntityId).Should().Equal(_idB, _idC);

        // Tenantless derived subtype (_idB): eager cutoff, null TenantId, cascade targets planned.
        var subTenantless = target.FallbackSubtypeTargets[0];
        subTenantless.Row.EntityId.Should().Be(_idB);
        subTenantless.Row.TenantId.Should().BeNull();
        subTenantless.Row.KeyValues.Should().Equal(77);
        subTenantless
            .LegalMinCutoff.Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(
                        _fixedNow,
                        RetentionPeriod.FromDays(14),
                        TimeZoneInfo.Utc
                    ),
                    CalendarCutoff.ComputeDate(
                        _fixedNow,
                        RetentionPeriod.FromDays(14),
                        TimeZoneInfo.Utc
                    )
                )
            );
        subTenantless.ResolveTenantLegalMinCutoff.Should().BeNull();
        subTenantless
            .CascadeTargets.Should()
            .ContainSingle(c => c.DescendantEntity.EntityId == _idD);

        // Tenanted derived subtype (_idC): deferred per-tenant callback, null cutoff and TenantId.
        var subTenanted = target.FallbackSubtypeTargets[1];
        subTenanted.Row.EntityId.Should().Be(_idC);
        subTenanted.Row.TenantId.Should().BeNull();
        subTenanted.Row.KeyValues.Should().Equal(77);
        subTenanted.LegalMinCutoff.Should().BeNull();
        subTenanted.ResolveTenantLegalMinCutoff.Should().NotBeNull();
        subTenanted.CascadeTargets.Should().ContainSingle(c => c.DescendantEntity.EntityId == _idD);

        var resolvedSubCutoff = await subTenanted.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        var resolvedSubCutoffAgain = await subTenanted.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        resolvedSubCutoff
            .Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(
                        _fixedNow,
                        RetentionPeriod.FromDays(60),
                        TimeZoneInfo.Utc
                    ),
                    CalendarCutoff.ComputeDate(
                        _fixedNow,
                        RetentionPeriod.FromDays(60),
                        TimeZoneInfo.Utc
                    )
                )
            );
        resolvedSubCutoffAgain.Should().Be(resolvedSubCutoff);
        ruleProvider
            .ReceivedContexts.Count(c => c.Category == "tph-derived-tenanted-cat")
            .Should()
            .Be(1);
    }

    [Fact]
    public async Task Service_populates_fallback_subtype_targets_for_dual_marked_tpt_base_with_effective_tenant_and_skips_non_dual_marked()
    {
        var baseTarget = Table("public", "tpt_base", TenantColumn());
        var derivedTarget = Table("public", "tpt_derived", TenantColumn());
        var derivedLink = new TptInheritanceLink(
            "public",
            "tpt_derived",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );

        var tptBase = new RetainedEntityMetadata(
            typeof(HierarchyBase),
            _idA,
            "tpt-base-cat",
            "tpt_base",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: TenantColumn(),
            IsTenantNullable: false,
            IsTenantless: false,
            EntityMappingKind.Tpt,
            PhysicalTables: [baseTarget],
            TphFilter: null,
            TptHierarchy: new TptHierarchyMetadata(
                AncestorTables: [],
                OwnedDescendantTables: [],
                ExcludedSubtypeTables: [derivedTarget],
                InheritanceLinks: [derivedLink],
                AnchorTableIndex: -1,
                TenantTableIndex: -1
            ),
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var tptDerived = new RetainedEntityMetadata(
            typeof(HierarchyDerivedOne),
            _idB,
            "tpt-derived-cat",
            "tpt_derived",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: TenantColumn(),
            IsTenantNullable: false,
            IsTenantless: false,
            EntityMappingKind.Tpt,
            PhysicalTables: [derivedTarget, baseTarget],
            TphFilter: null,
            TptHierarchy: new TptHierarchyMetadata(
                AncestorTables: [baseTarget],
                OwnedDescendantTables: [],
                ExcludedSubtypeTables: [],
                InheritanceLinks: [derivedLink],
                AnchorTableIndex: 0,
                TenantTableIndex: 0
            ),
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var unrelatedTpt = new RetainedEntityMetadata(
            typeof(EntityB),
            _idC,
            "unrelated-tpt-cat",
            "tpt_unrelated",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: TenantColumn(),
            IsTenantNullable: false,
            IsTenantless: false,
            EntityMappingKind.Tpt,
            PhysicalTables: [Table("public", "tpt_unrelated", TenantColumn())],
            TphFilter: null,
            TptHierarchy: new TptHierarchyMetadata(
                AncestorTables: [],
                OwnedDescendantTables: [],
                ExcludedSubtypeTables: [],
                InheritanceLinks: [],
                AnchorTableIndex: -1,
                TenantTableIndex: -1
            ),
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var derivedChild = MultiTenantEntity(
            _idD,
            "tpt-derived-child-cat",
            "public",
            "derived_children"
        );
        var edges = new[]
        {
            Edge(
                1,
                "fk_child_tpt_derived",
                "public",
                "derived_children",
                ["derived_id"],
                "public",
                "tpt_derived",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var ruleProvider = new FakeRetentionRuleProvider(ctx =>
            ctx.Category switch
            {
                "tpt-base-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(10)
                ),
                "tpt-derived-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(45)
                ),
                "tpt-derived-child-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(20)
                ),
                "unrelated-tpt-cat" => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.Zero
                ),
                _ => null,
            }
        );

        var harness = CreateService(
            MultiTenantOptions(),
            [tptBase, tptDerived, unrelatedTpt, derivedChild],
            edges: edges,
            ruleProvider: ruleProvider
        );

        await harness.Service.ExecuteAsync(
            [RetainedRow.ForKey(_idA, _tenant1, 99), RetainedRow.ForKey(_idC, _tenant1, 100)],
            _ => Task.CompletedTask
        );

        var targets = harness.Store.Calls.Should().ContainSingle().Subject.Targets;
        targets.Should().HaveCount(2);

        // Dual-marked TPT base gets its derived subtype fallback with eager cutoff and cascades.
        var baseTargetRow = targets[0];
        var fallback = baseTargetRow.FallbackSubtypeTargets.Should().ContainSingle().Subject;
        fallback.Entity.EntityId.Should().Be(_idB);
        fallback.Row.EntityId.Should().Be(_idB);
        fallback.Row.TenantId.Should().Be(_tenant1);
        fallback.Row.KeyValues.Should().Equal(99);
        fallback
            .LegalMinCutoff.Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(
                        _fixedNow,
                        RetentionPeriod.FromDays(45),
                        TimeZoneInfo.Utc
                    ),
                    CalendarCutoff.ComputeDate(
                        _fixedNow,
                        RetentionPeriod.FromDays(45),
                        TimeZoneInfo.Utc
                    )
                )
            );
        fallback.ResolveTenantLegalMinCutoff.Should().BeNull();
        fallback.CascadeTargets.Should().ContainSingle(c => c.DescendantEntity.EntityId == _idD);

        // Non-dual-marked TPT entity has no FallbackSubtypeTargets.
        targets[1].FallbackSubtypeTargets.Should().BeNull();
    }

    [Fact]
    public async Task Service_uses_per_tenant_LegalMin_for_explicit_tenant_mixed_batch_and_tenantless_intermediate_and_preserves_caller_TenantContext_verbatim()
    {
        var tenantlessParent = PlainEntity(_idA, "tenantless-parent-cat", "public", "tl_parents");
        var tenantedParent = MultiTenantEntity(_idB, "tenanted-parent-cat", "public", "mt_parents");
        var tenantedChild = MultiTenantEntity(_idC, "tenanted-child-cat", "public", "mt_children");
        var tenantlessMid = PlainEntity(_idD, "tenantless-mid-cat", "public", "tl_mid");

        var tphIdBase = Guid.Parse("51000000-0000-0000-0000-000000000005");
        var tphIdDerived = Guid.Parse("51000000-0000-0000-0000-000000000006");
        var tphBase = new RetainedEntityMetadata(
            typeof(HierarchyBase),
            tphIdBase,
            "tph-tl-base-cat",
            "tph_tl_items",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Tph,
            PhysicalTables: [Table("public", "tph_tl_items")],
            TphFilter: new TphFilterMetadata(
                new ColumnMetadata("discriminator", typeof(string), "text", ValueConverter: null),
                MatchesAllRows: false,
                IncludedDiscriminatorValues: ["Base"]
            ),
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );
        var tphDerived = new RetainedEntityMetadata(
            typeof(HierarchyDerivedOne),
            tphIdDerived,
            "tph-mt-derived-cat",
            "tph_tl_items",
            "public",
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: TenantColumn(),
            IsTenantNullable: false,
            IsTenantless: false,
            EntityMappingKind.Tph,
            PhysicalTables: [Table("public", "tph_tl_items", TenantColumn())],
            TphFilter: new TphFilterMetadata(
                new ColumnMetadata("discriminator", typeof(string), "text", ValueConverter: null),
                MatchesAllRows: false,
                IncludedDiscriminatorValues: ["DerivedOne"]
            ),
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var edges = new[]
        {
            Edge(
                1,
                "fk_child_tl_parent",
                "public",
                "mt_children",
                ["tl_parent_id"],
                "public",
                "tl_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_child_mt_parent",
                "public",
                "mt_children",
                ["mt_parent_id"],
                "public",
                "mt_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_mid_mt_parent",
                "public",
                "tl_mid",
                ["mt_parent_id"],
                "public",
                "mt_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                4,
                "fk_child_tl_mid",
                "public",
                "mt_children",
                ["tl_mid_id"],
                "public",
                "tl_mid",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var ukTenant = new TenantContext(
            _tenant1,
            "UK",
            new Dictionary<string, string> { ["tier"] = "regulated" }
        );

        var ruleProvider = new FakeRetentionRuleProvider(ctx =>
            ctx.Tenant?.Jurisdiction == "UK"
                ? new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(90)
                )
                : new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(30)
                )
        );

        var harness = CreateService(
            MultiTenantOptions(),
            [tenantlessParent, tenantedParent, tenantedChild, tenantlessMid, tphBase, tphDerived],
            edges: edges,
            ruleProvider: ruleProvider
        );

        // Mixed batch with explicit TenantContext: tenantless parent + tenanted parent +
        // dual-marked tenantless TPH base.
        await harness.Service.ExecuteAsync(
            [
                RetainedRow.ForKey(_idA, null, 1),
                RetainedRow.ForKey(_idB, _tenant1, 2),
                RetainedRow.ForKey(tphIdBase, null, 3),
            ],
            _ => Task.CompletedTask,
            ukTenant
        );

        var targets = harness.Store.Calls.Should().ContainSingle().Subject.Targets;
        targets.Should().HaveCount(3);

        // 1) Tenantless parent cascading to tenanted child uses per-tenant resolver even with
        // explicit ukTenant, and preserves ukTenant verbatim when called for _tenant1.
        var tlCascade = targets[0]
            .CascadeTargets.Should()
            .ContainSingle(c => c.DescendantEntity.EntityId == _idC)
            .Subject;
        tlCascade.LegalMinCutoff.Should().BeNull();
        tlCascade.ResolveTenantLegalMinCutoff.Should().NotBeNull();

        var ukCutoff = await tlCascade.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        ukCutoff
            .Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(
                        _fixedNow,
                        RetentionPeriod.FromDays(90),
                        TimeZoneInfo.Utc
                    ),
                    CalendarCutoff.ComputeDate(
                        _fixedNow,
                        RetentionPeriod.FromDays(90),
                        TimeZoneInfo.Utc
                    )
                )
            );
        ruleProvider
            .ReceivedContexts.Should()
            .Contain(c =>
                c.Category == "tenanted-child-cat" && ReferenceEquals(c.Tenant, ukTenant)
            );

        var t2Cutoff = await tlCascade.ResolveTenantLegalMinCutoff!(
            _tenant2,
            CancellationToken.None
        );
        t2Cutoff
            .Should()
            .Be(
                new HostDeleteLegalMinCutoff(
                    CalendarCutoff.Compute(
                        _fixedNow,
                        RetentionPeriod.FromDays(30),
                        TimeZoneInfo.Utc
                    ),
                    CalendarCutoff.ComputeDate(
                        _fixedNow,
                        RetentionPeriod.FromDays(30),
                        TimeZoneInfo.Utc
                    )
                )
            );

        // 2) Tenanted parent: direct cascade to tenanted child uses fast-path eager cutoff,
        // while transitive cascade through tenantless intermediate uses per-tenant resolver.
        var directMtCascade = targets[1]
            .CascadeTargets.Should()
            .ContainSingle(c => c.DescendantEntity.EntityId == _idC && c.Hops.Count == 1)
            .Subject;
        directMtCascade.LegalMinCutoff.Should().NotBeNull();
        directMtCascade.ResolveTenantLegalMinCutoff.Should().BeNull();

        var viaMidCascade = targets[1]
            .CascadeTargets.Should()
            .ContainSingle(c => c.DescendantEntity.EntityId == _idC && c.Hops.Count == 2)
            .Subject;
        viaMidCascade.LegalMinCutoff.Should().BeNull();
        viaMidCascade.ResolveTenantLegalMinCutoff.Should().NotBeNull();

        // 3) Tenantless dual-marked TPH base with explicit ukTenant: tenanted derived subtype
        // must leave subRow.TenantId null and attach per-tenant LegalMin resolver.
        var fallback = targets[2].FallbackSubtypeTargets.Should().ContainSingle().Subject;
        fallback.Entity.EntityId.Should().Be(tphIdDerived);
        fallback.Row.TenantId.Should().BeNull();
        fallback.LegalMinCutoff.Should().BeNull();
        fallback.ResolveTenantLegalMinCutoff.Should().NotBeNull();
    }

    [Fact]
    public void Planner_records_partition_root_endpoints_on_hop_roots_and_cycle_edge_roots_for_leaf_partition_cascades()
    {
        var entityA = PlainEntity(_idA, "a", "public", "part_a");
        var entityB = PlainEntity(_idB, "b", "public", "part_b");
        var registry = new FakeRetentionRegistry(entityA, entityB);

        var edges = new[]
        {
            new ForeignKeyEdge(
                1,
                "fk_b_leaf_a",
                ChildSchema: "public",
                ChildTable: "part_b_2025",
                ChildRootSchema: "public",
                ChildRootTable: "part_b",
                ChildColumns: ["a_id"],
                ParentSchema: "public",
                ParentTable: "part_a",
                ParentRootSchema: "public",
                ParentRootTable: "part_a",
                ParentColumns: ["id"],
                ForeignKeyDeleteAction.Cascade,
                IsDeferrable: false,
                InitiallyDeferred: false,
                SetNullColumns: null
            ),
            new ForeignKeyEdge(
                2,
                "fk_a_b_leaf",
                ChildSchema: "public",
                ChildTable: "part_a",
                ChildRootSchema: "public",
                ChildRootTable: "part_a",
                ChildColumns: ["b_id"],
                ParentSchema: "public",
                ParentTable: "part_b_2025",
                ParentRootSchema: "public",
                ParentRootTable: "part_b",
                ParentColumns: ["id"],
                ForeignKeyDeleteAction.Cascade,
                IsDeferrable: false,
                InitiallyDeferred: false,
                SetNullColumns: null
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([entityA], registry, edges);

        var pathToB = plans[_idA]
            .Should()
            .ContainSingle(p => p.DescendantEntity.EntityId == _idB)
            .Subject;
        pathToB.Hops.Should().ContainSingle().Which.ChildTable.Should().Be("part_b_2025");
        pathToB
            .HopRoots.Should()
            .ContainSingle()
            .Which.Should()
            .Be(new CascadeEdgeRoots("public", "part_a", "public", "part_b"));
        pathToB.CycleEdges.Should().HaveCount(2);
        pathToB.CycleEdgeRoots.Should().HaveCount(2);
        pathToB
            .CycleEdgeRoots.Should()
            .Contain(new CascadeEdgeRoots("public", "part_a", "public", "part_b"));
        pathToB
            .CycleEdgeRoots.Should()
            .Contain(new CascadeEdgeRoots("public", "part_b", "public", "part_a"));
    }

    // --- Helpers & hand-written fakes ---

    private sealed record ServiceHarness(
        HostDeleteGuardService Service,
        FakeCohortReadiness Readiness,
        FakeExecutionScope Scope,
        FakeHostDeleteGuardStore Store
    );

    private static ServiceHarness CreateService(
        CohortOptions options,
        IReadOnlyList<RetainedEntityMetadata> entities,
        IReadOnlyList<ForeignKeyEdge>? edges = null,
        IRetentionRuleProvider? ruleProvider = null,
        HostDeleteOutcome storeOutcome = HostDeleteOutcome.Executed
    ) =>
        CreateServiceCore(
            options,
            entities,
            edges,
            ruleProvider
                ?? new FakeRetentionRuleProvider(_ => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge
                )),
            storeOutcome
        );

    private static ServiceHarness CreateServiceWithoutRuleProvider(
        CohortOptions options,
        IReadOnlyList<RetainedEntityMetadata> entities
    ) =>
        CreateServiceCore(
            options,
            entities,
            edges: null,
            ruleProvider: null,
            HostDeleteOutcome.Executed
        );

    private static ServiceHarness CreateServiceCore(
        CohortOptions options,
        IReadOnlyList<RetainedEntityMetadata> entities,
        IReadOnlyList<ForeignKeyEdge>? edges,
        IRetentionRuleProvider? ruleProvider,
        HostDeleteOutcome storeOutcome
    )
    {
        var registry = new FakeRetentionRegistry(entities);
        var readiness = new FakeCohortReadiness(registry);
        var fkReader = new FakeForeignKeyGraphReader(edges ?? []);
        var store = new FakeHostDeleteGuardStore(storeOutcome);
        var scope = new FakeExecutionScope();
        var clock = new FakeTimeProvider(_fixedNow);

        var service = new HostDeleteGuardService(
            readiness,
            fkReader,
            store,
            scope,
            options,
            clock,
            ruleProvider
        );

        return new ServiceHarness(service, readiness, scope, store);
    }

    private static CohortOptions SingleTenantOptions(string timeZone = "UTC") =>
        new(
            TenancyMode.SingleTenant,
            tenantPropertyName: null,
            softDeleteWriter: null,
            anonymisedAtPropertyName: null,
            anonymiseUpdateHook: null,
            batchSize: 100,
            lockTimeout: TimeSpan.FromSeconds(5),
            schedule: null,
            timeZone: timeZone
        );

    private static CohortOptions MultiTenantOptions(string timeZone = "UTC") =>
        new(
            TenancyMode.MultiTenant,
            tenantPropertyName: "TenantId",
            softDeleteWriter: null,
            anonymisedAtPropertyName: null,
            anonymiseUpdateHook: null,
            batchSize: 100,
            lockTimeout: TimeSpan.FromSeconds(5),
            schedule: null,
            timeZone: timeZone
        );

    private static ColumnMetadata IntColumn(string name) =>
        new(name, typeof(int), "integer", ValueConverter: null);

    private static ColumnMetadata AnchorColumn() =>
        new("anchor", typeof(DateTimeOffset), "timestamp with time zone", ValueConverter: null);

    private static ColumnMetadata TenantColumn() =>
        new("tenant_id", typeof(Guid), "uuid", ValueConverter: null);

    private static PhysicalTableTarget Table(
        string schema,
        string tableName,
        ColumnMetadata? tenantColumn = null
    ) => new(schema, tableName, [IntColumn("id")], AnchorColumn(), tenantColumn);

    private static RetainedEntityMetadata PlainEntity(
        Guid entityId,
        string category,
        string schema,
        string tableName
    ) =>
        new(
            typeof(EntityA),
            entityId,
            category,
            tableName,
            schema,
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Plain,
            PhysicalTables: [Table(schema, tableName)],
            TphFilter: null,
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

    private static RetainedEntityMetadata MultiTenantEntity(
        Guid entityId,
        string category,
        string schema,
        string tableName
    ) =>
        new(
            typeof(EntityA),
            entityId,
            category,
            tableName,
            schema,
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: TenantColumn(),
            IsTenantNullable: false,
            IsTenantless: false,
            EntityMappingKind.Plain,
            PhysicalTables: [Table(schema, tableName, TenantColumn())],
            TphFilter: null,
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

    private static RetainedEntityMetadata TphEntity(
        Guid entityId,
        string category,
        string schema,
        string tableName,
        string discriminatorValue
    ) =>
        new(
            typeof(EntityB),
            entityId,
            category,
            tableName,
            schema,
            [IntColumn("id")],
            AnchorColumn(),
            IsAnchorNullable: false,
            TenantColumn: null,
            IsTenantNullable: false,
            IsTenantless: true,
            EntityMappingKind.Tph,
            PhysicalTables: [Table(schema, tableName)],
            TphFilter: new TphFilterMetadata(
                new ColumnMetadata("discriminator", typeof(string), "text", ValueConverter: null),
                MatchesAllRows: false,
                IncludedDiscriminatorValues: [discriminatorValue]
            ),
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

    private static ForeignKeyEdge Edge(
        uint oid,
        string name,
        string childSchema,
        string childTable,
        IReadOnlyList<string> childCols,
        string parentSchema,
        string parentTable,
        IReadOnlyList<string> parentCols,
        ForeignKeyDeleteAction action
    ) =>
        new(
            oid,
            name,
            childSchema,
            childTable,
            childSchema,
            childTable,
            childCols,
            parentSchema,
            parentTable,
            parentSchema,
            parentTable,
            parentCols,
            action,
            IsDeferrable: false,
            InitiallyDeferred: false,
            SetNullColumns: null
        );

    private sealed class EntityA;

    private sealed class EntityB;

    private class HierarchyBase;

    private sealed class HierarchyDerivedOne : HierarchyBase;

    private sealed class HierarchyDerivedTwo : HierarchyBase;

    private sealed class FakeRetentionRegistry(IReadOnlyList<RetainedEntityMetadata> entities)
        : IRetentionRegistry
    {
        private readonly Dictionary<Guid, RetainedEntityMetadata> _byId = entities.ToDictionary(e =>
            e.EntityId
        );

        public FakeRetentionRegistry(params RetainedEntityMetadata[] entities)
            : this((IReadOnlyList<RetainedEntityMetadata>)entities) { }

        public string CohortSchema => "public";

        public IReadOnlyList<RetainedEntityMetadata> Entities => entities;

        public bool TryGetByEntityId(
            Guid entityId,
            [NotNullWhen(true)] out RetainedEntityMetadata? metadata
        ) => _byId.TryGetValue(entityId, out metadata);
    }

    private sealed class FakeCohortReadiness(IRetentionRegistry registry) : ICohortReadiness
    {
        public int Calls { get; private set; }

        public Task<IRetentionRegistry> EnsureReadyAsync(
            CancellationToken cancellationToken = default
        )
        {
            Calls++;
            return Task.FromResult(registry);
        }
    }

    private sealed class FakeForeignKeyGraphReader(IReadOnlyList<ForeignKeyEdge> edges)
        : IForeignKeyGraphReader
    {
        public Task<ForeignKeyGraph> ReadAsync(
            IRetentionRegistry registry,
            CancellationToken cancellationToken = default
        ) =>
            Task.FromResult(
                new ForeignKeyGraph(edges, [], new Dictionary<Guid, EntityForeignKeyPlan>())
            );
    }

    private sealed class FakeExecutionScope : IRetentionExecutionScope
    {
        public List<RetentionExecutionContext> Contexts { get; } = [];

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            Contexts.Add(context);
            await work().ConfigureAwait(false);
        }
    }

    private sealed class FakeRetentionRuleProvider(
        Func<RetentionResolutionContext, RetentionRule?> resolver
    ) : IRetentionRuleProvider
    {
        public List<RetentionResolutionContext> ReceivedContexts { get; } = [];

        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        )
        {
            ReceivedContexts.Add(context);
            return Task.FromResult(resolver(context));
        }
    }

    private sealed record StoreCall(
        string CohortSchema,
        DateTimeOffset AsOfUtc,
        IReadOnlyList<HostDeleteTargetRow> Targets
    );

    private sealed class FakeHostDeleteGuardStore(HostDeleteOutcome outcome) : IHostDeleteGuardStore
    {
        public List<StoreCall> Calls { get; } = [];

        public Task<HostDeleteOutcome> ExecuteAsync(
            string cohortSchema,
            DateTimeOffset asOfUtc,
            IReadOnlyList<HostDeleteTargetRow> targets,
            Func<CancellationToken, Task> deleteAction,
            CancellationToken cancellationToken = default
        )
        {
            Calls.Add(new StoreCall(cohortSchema, asOfUtc, targets));
            return Task.FromResult(outcome);
        }
    }

    private sealed class FakeTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }
}
