using Cohort.Modules.Registry.Application;
using Cohort.Modules.Registry.Contracts;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests.Modules.Registry;

public sealed class ForeignKeyGraphPlannerTests
{
    private static readonly Guid _idA = Guid.Parse("10000000-0000-0000-0000-000000000001");
    private static readonly Guid _idB = Guid.Parse("10000000-0000-0000-0000-000000000002");
    private static readonly Guid _idC = Guid.Parse("10000000-0000-0000-0000-000000000003");
    private static readonly Guid _idD = Guid.Parse("10000000-0000-0000-0000-000000000004");

    [Fact]
    public void Empty_inputs_produce_empty_order_and_plans()
    {
        var graph = ForeignKeyGraphPlanner.Build([], []);

        graph.Edges.Should().BeEmpty();
        graph.ChildFirstEntityOrder.Should().BeEmpty();
        graph.EntityPlans.Should().BeEmpty();
    }

    [Fact]
    public void Linear_chain_orders_grandchild_then_child_then_parent()
    {
        var parent = Entity(_idA, "public", "parents");
        var child = Entity(_idB, "public", "children");
        var grandChild = Entity(_idC, "public", "grandchildren");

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
            Edge(
                2,
                "fk_grandchild_child",
                "public",
                "grandchildren",
                ["child_id"],
                "public",
                "children",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, child, grandChild], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idC, _idB, _idA);

        graph
            .EntityPlans[_idA]
            .BlockingPaths.Should()
            .ContainSingle(p =>
                p.TargetSchema == "public"
                && p.TargetTable == "parents"
                && p.TriggeringAction == ForeignKeyDeleteAction.Cascade
                && p.Hops.Count == 1
                && p.Hops[0].ChildTable == "children"
                && p.LeafMatchesAllRows
            );
        graph
            .EntityPlans[_idB]
            .BlockingPaths.Should()
            .ContainSingle(p =>
                p.TargetTable == "children"
                && p.TriggeringAction == ForeignKeyDeleteAction.Cascade
                && p.Hops.Count == 1
                && p.Hops[0].ChildTable == "grandchildren"
            );
        graph.EntityPlans[_idC].BlockingPaths.Should().BeEmpty();
    }

    [Fact]
    public void Diamond_graph_uses_deterministic_tie_breaker_regardless_of_input_order()
    {
        var root = Entity(_idA, "public", "roots");
        var left = Entity(_idB, "public", "alpha_mid");
        var right = Entity(_idC, "public", "zeta_mid");
        var bottom = Entity(_idD, "public", "leaves");

        var edges = new[]
        {
            Edge(
                1,
                "fk_left_root",
                "public",
                "alpha_mid",
                ["root_id"],
                "public",
                "roots",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                2,
                "fk_right_root",
                "public",
                "zeta_mid",
                ["root_id"],
                "public",
                "roots",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                3,
                "fk_bottom_left",
                "public",
                "leaves",
                ["left_id"],
                "public",
                "alpha_mid",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                4,
                "fk_bottom_right",
                "public",
                "leaves",
                ["right_id"],
                "public",
                "zeta_mid",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
        };

        var graph1 = ForeignKeyGraphPlanner.Build([root, right, left, bottom], edges);
        var graph2 = ForeignKeyGraphPlanner.Build([bottom, left, right, root], edges);

        graph1.ChildFirstEntityOrder.Should().Equal(_idD, _idB, _idC, _idA);
        graph2.ChildFirstEntityOrder.Should().Equal(_idD, _idB, _idC, _idA);
    }

    [Fact]
    public void Transitive_unmarked_intermediate_orders_leaf_before_parent_and_emits_two_hop_cascade_path()
    {
        var parent = Entity(_idA, "public", "parents");
        var leaf = Entity(_idB, "public", "retained_leaves");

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

        var graph = ForeignKeyGraphPlanner.Build([parent, leaf], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idB, _idA);

        var path = graph.EntityPlans[_idA].BlockingPaths.Should().ContainSingle().Subject;
        path.TargetSchema.Should().Be("public");
        path.TargetTable.Should().Be("parents");
        path.TriggeringAction.Should().Be(ForeignKeyDeleteAction.Cascade);
        path.LeafMatchesAllRows.Should().BeTrue();
        path.LeafRetainedTphFilters.Should().BeEmpty();
        path.Hops.Should().HaveCount(2);
        path.Hops[0].ChildTable.Should().Be("unmarked_mid");
        path.Hops[0].ParentTable.Should().Be("parents");
        path.Hops[1].ChildTable.Should().Be("retained_leaves");
        path.Hops[1].ParentTable.Should().Be("unmarked_mid");
    }

    [Fact]
    public void Unmarked_cascade_child_without_retained_descendant_or_restrict_does_not_block()
    {
        var parent = Entity(_idA, "public", "parents");
        var edges = new[]
        {
            Edge(
                1,
                "fk_unmarked_parent",
                "public",
                "unmarked_child",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent], edges);

        graph.EntityPlans[_idA].BlockingPaths.Should().BeEmpty();
    }

    [Fact]
    public void Transitive_cascade_to_restrict_and_no_action_emit_terminal_blocking_paths()
    {
        var parent = Entity(_idA, "public", "parents");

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
                "fk_r_mid",
                "public",
                "restrict_child",
                ["mid_id"],
                "public",
                "unmarked_mid",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                3,
                "fk_na_mid",
                "public",
                "no_action_child",
                ["mid_id"],
                "public",
                "unmarked_mid",
                ["id"],
                ForeignKeyDeleteAction.NoAction
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent], edges);

        graph.EntityPlans[_idA].BlockingPaths.Should().HaveCount(2);

        var noActionPath = graph.EntityPlans[_idA].BlockingPaths[0];
        noActionPath.TriggeringAction.Should().Be(ForeignKeyDeleteAction.NoAction);
        noActionPath.LeafMatchesAllRows.Should().BeTrue();
        noActionPath.Hops.Should().HaveCount(2);
        noActionPath.Hops[1].ChildTable.Should().Be("no_action_child");

        var restrictPath = graph.EntityPlans[_idA].BlockingPaths[1];
        restrictPath.TriggeringAction.Should().Be(ForeignKeyDeleteAction.Restrict);
        restrictPath.LeafMatchesAllRows.Should().BeTrue();
        restrictPath.Hops.Should().HaveCount(2);
        restrictPath.Hops[1].ChildTable.Should().Be("restrict_child");
    }

    [Fact]
    public void Partial_tph_leaf_collects_filters_and_continues_walking_for_unmarked_siblings()
    {
        var parent = Entity(_idA, "public", "parents");
        var tphSubtype = Entity(_idB, "public", "tph_items", matchesAllRows: false);
        var grandChild = Entity(_idC, "public", "retained_grandchildren");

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
                "retained_grandchildren",
                ["item_id"],
                "public",
                "tph_items",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_restrict_tph",
                "public",
                "unmarked_blocker",
                ["item_id"],
                "public",
                "tph_items",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, tphSubtype, grandChild], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idC, _idB, _idA);

        var paths = graph.EntityPlans[_idA].BlockingPaths;
        paths.Should().HaveCount(3);

        // 1-hop partial TPH blocking path
        paths[0].Hops.Should().HaveCount(1);
        paths[0].TriggeringAction.Should().Be(ForeignKeyDeleteAction.Cascade);
        paths[0].LeafMatchesAllRows.Should().BeFalse();
        paths[0]
            .LeafRetainedTphFilters.Should()
            .ContainSingle()
            .Which.Should()
            .Be(tphSubtype.TphFilter);

        // 2-hop continuation through unmarked siblings in tph_items -> retained_grandchildren
        paths[1].Hops.Should().HaveCount(2);
        paths[1].Hops[1].ChildTable.Should().Be("retained_grandchildren");
        paths[1].TriggeringAction.Should().Be(ForeignKeyDeleteAction.Cascade);
        paths[1].LeafMatchesAllRows.Should().BeTrue();

        // 2-hop continuation through unmarked siblings in tph_items -> unmarked_blocker (RESTRICT)
        paths[2].Hops.Should().HaveCount(2);
        paths[2].Hops[1].ChildTable.Should().Be("unmarked_blocker");
        paths[2].TriggeringAction.Should().Be(ForeignKeyDeleteAction.Restrict);
        paths[2].LeafMatchesAllRows.Should().BeTrue();
    }

    [Fact]
    public void Full_table_owner_alongside_partial_tph_owner_sets_LeafMatchesAllRows_and_stops_walk()
    {
        var parent = Entity(_idA, "public", "parents");
        var tphBase = Entity(_idB, "public", "tph_items", matchesAllRows: true);
        var tphSub = Entity(_idC, "public", "tph_items", matchesAllRows: false);
        var grandChild = Entity(_idD, "public", "retained_grandchildren");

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
                "retained_grandchildren",
                ["item_id"],
                "public",
                "tph_items",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, tphBase, tphSub, grandChild], edges);

        var path = graph.EntityPlans[_idA].BlockingPaths.Should().ContainSingle().Subject;
        path.Hops.Should().HaveCount(1);
        path.LeafMatchesAllRows.Should().BeTrue();
        path.LeafRetainedTphFilters.Should().BeEmpty();
    }

    [Fact]
    public void Intra_entity_tpt_inheritance_link_is_excluded_while_external_fks_and_other_entity_transitives_are_preserved()
    {
        var tptLink = new TptInheritanceLink(
            "public",
            "tpt_sub",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );

        var tptEntity = TptEntity(
            _idA,
            "public",
            "tpt_sub",
            ancestors: [("public", "tpt_base")],
            ownedDescendants: [],
            inheritanceLinks: [tptLink]
        );
        var externalParent = Entity(_idB, "public", "external_parents");

        var edges = new[]
        {
            // Intra-entity TPT inheritance link
            Edge(
                1,
                "fk_tpt_sub_base",
                "public",
                "tpt_sub",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            // External FK referencing TPT base
            Edge(
                2,
                "fk_ext_base",
                "public",
                "ext_ref_base",
                ["base_id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            // External FK referencing TPT derived
            Edge(
                3,
                "fk_ext_sub",
                "public",
                "ext_ref_sub",
                ["sub_id"],
                "public",
                "tpt_sub",
                ["id"],
                ForeignKeyDeleteAction.NoAction
            ),
            // External parent cascading into TPT base (kept for externalParent)
            Edge(
                4,
                "fk_base_extparent",
                "public",
                "tpt_base",
                ["parent_id"],
                "public",
                "external_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([tptEntity, externalParent], edges);

        // tptEntity runs before externalParent because tpt_base references external_parents
        graph.ChildFirstEntityOrder.Should().Equal(_idA, _idB);

        // tptEntity excludes fk_tpt_sub_base, keeps fk_ext_base and fk_ext_sub
        var tptPaths = graph.EntityPlans[_idA].BlockingPaths;
        tptPaths.Should().HaveCount(2);
        tptPaths[0].TargetTable.Should().Be("tpt_base");
        tptPaths[0].Hops[0].ChildTable.Should().Be("ext_ref_base");
        tptPaths[0].TriggeringAction.Should().Be(ForeignKeyDeleteAction.Restrict);
        tptPaths[1].TargetTable.Should().Be("tpt_sub");
        tptPaths[1].Hops[0].ChildTable.Should().Be("ext_ref_sub");
        tptPaths[1].TriggeringAction.Should().Be(ForeignKeyDeleteAction.NoAction);

        // externalParent is blocked by transitive cascade into retained tpt_sub via tpt_base
        var extParentPaths = graph.EntityPlans[_idB].BlockingPaths;
        extParentPaths
            .Should()
            .ContainSingle(p =>
                p.TargetTable == "external_parents"
                && p.TriggeringAction == ForeignKeyDeleteAction.Cascade
                && p.Hops.Count == 2
                && p.Hops[0].ChildTable == "tpt_base"
                && p.Hops[1].ChildTable == "tpt_sub"
            );
    }

    [Fact]
    public void Unmarked_tpt_base_preserves_transitive_cascade_to_retained_subtype()
    {
        // Premise: externalParent <-(CASCADE)- unmarked_tpt_base <-(CASCADE)- retained_tpt_sub
        // and unmarked_tpt_base <-(CASCADE)- unmarked_tpt_sibling <-(RESTRICT)- ext_blocker
        var tptLink = new TptInheritanceLink(
            "public",
            "tpt_sub",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );
        var siblingLink = new TptInheritanceLink(
            "public",
            "tpt_other_sub",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );
        var retainedSub = TptEntity(
            _idA,
            "public",
            "tpt_sub",
            ancestors: [("public", "tpt_base")],
            ownedDescendants: [],
            inheritanceLinks: [tptLink, siblingLink]
        );
        var externalParent = Entity(_idB, "public", "external_parents");

        var edges = new[]
        {
            Edge(
                1,
                "fk_base_parent",
                "public",
                "tpt_base",
                ["parent_id"],
                "public",
                "external_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_sub_base",
                "public",
                "tpt_sub",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_other_sub_base",
                "public",
                "tpt_other_sub",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                4,
                "fk_blocker_other_sub",
                "public",
                "ext_blocker",
                ["other_sub_id"],
                "public",
                "tpt_other_sub",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([retainedSub, externalParent], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idA, _idB);

        var paths = graph.EntityPlans[_idB].BlockingPaths;
        paths.Should().HaveCount(2);

        paths[0].TriggeringAction.Should().Be(ForeignKeyDeleteAction.Cascade);
        paths[0].Hops.Should().HaveCount(2);
        paths[0].Hops[0].ChildTable.Should().Be("tpt_base");
        paths[0].Hops[1].ChildTable.Should().Be("tpt_sub");

        paths[1].TriggeringAction.Should().Be(ForeignKeyDeleteAction.Restrict);
        paths[1].Hops.Should().HaveCount(3);
        paths[1].Hops[0].ChildTable.Should().Be("tpt_base");
        paths[1].Hops[1].ChildTable.Should().Be("tpt_other_sub");
        paths[1].Hops[2].ChildTable.Should().Be("ext_blocker");
    }

    [Fact]
    public void Two_retained_tpt_subtypes_under_unmarked_base_order_before_earlier_named_parent_without_cycle()
    {
        var linkA = new TptInheritanceLink(
            "public",
            "tpt_sub_a",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );
        var linkB = new TptInheritanceLink(
            "public",
            "tpt_sub_b",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );
        var allLinks = new[] { linkA, linkB };

        var parent = Entity(_idA, "public", "alpha_parents");
        var subA = TptEntity(
            _idB,
            "public",
            "tpt_sub_a",
            ancestors: [("public", "tpt_base")],
            ownedDescendants: [],
            inheritanceLinks: allLinks
        );
        var subB = TptEntity(
            _idC,
            "public",
            "tpt_sub_b",
            ancestors: [("public", "tpt_base")],
            ownedDescendants: [],
            inheritanceLinks: allLinks
        );

        var edges = new[]
        {
            Edge(
                1,
                "fk_base_parent",
                "public",
                "tpt_base",
                ["parent_id"],
                "public",
                "alpha_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_sub_a_base",
                "public",
                "tpt_sub_a",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_sub_b_base",
                "public",
                "tpt_sub_b",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, subB, subA], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idB, _idC, _idA);

        var parentPaths = graph.EntityPlans[_idA].BlockingPaths;
        parentPaths.Should().HaveCount(2);
        parentPaths[0].Hops.Select(h => h.ChildTable).Should().Equal("tpt_base", "tpt_sub_a");
        parentPaths[1].Hops.Select(h => h.ChildTable).Should().Equal("tpt_base", "tpt_sub_b");
        graph.EntityPlans[_idB].BlockingPaths.Should().BeEmpty();
        graph.EntityPlans[_idC].BlockingPaths.Should().BeEmpty();
    }

    [Fact]
    public void Dual_marked_three_level_tpt_hierarchy_orders_all_levels_before_earlier_named_parent_without_cycle()
    {
        var linkMid = new TptInheritanceLink(
            "public",
            "tpt_mid",
            ["id"],
            "public",
            "tpt_base",
            ["id"]
        );
        var linkLeaf = new TptInheritanceLink(
            "public",
            "tpt_leaf",
            ["id"],
            "public",
            "tpt_mid",
            ["id"]
        );
        var allLinks = new[] { linkMid, linkLeaf };

        var parent = Entity(_idA, "public", "alpha_parents");
        var tptBase = TptEntity(
            _idB,
            "public",
            "tpt_base",
            ancestors: [],
            ownedDescendants: [],
            inheritanceLinks: allLinks
        );
        var tptMid = TptEntity(
            _idC,
            "public",
            "tpt_mid",
            ancestors: [("public", "tpt_base")],
            ownedDescendants: [],
            inheritanceLinks: allLinks
        );
        var tptLeaf = TptEntity(
            _idD,
            "public",
            "tpt_leaf",
            ancestors: [("public", "tpt_mid"), ("public", "tpt_base")],
            ownedDescendants: [],
            inheritanceLinks: allLinks
        );

        var edges = new[]
        {
            Edge(
                1,
                "fk_base_parent",
                "public",
                "tpt_base",
                ["parent_id"],
                "public",
                "alpha_parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_mid_base",
                "public",
                "tpt_mid",
                ["id"],
                "public",
                "tpt_base",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_leaf_mid",
                "public",
                "tpt_leaf",
                ["id"],
                "public",
                "tpt_mid",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, tptLeaf, tptMid, tptBase], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idB, _idD, _idC, _idA);
    }

    [Fact]
    public void Self_reference_flags_IsSelfReference_terminates_after_one_hop_and_does_not_create_ordering_cycle()
    {
        var node = Entity(_idA, "public", "nodes");
        var root = Entity(_idB, "public", "roots");

        var edges = new[]
        {
            Edge(
                1,
                "fk_node_self_cascade",
                "public",
                "nodes",
                ["parent_node_id"],
                "public",
                "nodes",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_node_self_restrict",
                "public",
                "nodes",
                ["owner_node_id"],
                "public",
                "nodes",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                3,
                "fk_node_root",
                "public",
                "nodes",
                ["root_id"],
                "public",
                "roots",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([root, node], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idA, _idB);

        var nodePaths = graph.EntityPlans[_idA].BlockingPaths;
        nodePaths.Should().HaveCount(2);
        nodePaths.Should().OnlyContain(p => p.Hops.Count == 1 && p.Hops[0].IsSelfReference);
        nodePaths
            .Select(p => p.TriggeringAction)
            .Should()
            .Contain([ForeignKeyDeleteAction.Cascade, ForeignKeyDeleteAction.Restrict]);
    }

    [Fact]
    public void Unmarked_cascade_cycle_terminates_without_infinite_loop()
    {
        var parent = Entity(_idA, "public", "parents");
        var edges = new[]
        {
            Edge(
                1,
                "fk_u1_parent",
                "public",
                "u1",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                2,
                "fk_u2_u1",
                "public",
                "u2",
                ["u1_id"],
                "public",
                "u1",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                3,
                "fk_u1_u2",
                "public",
                "u1",
                ["u2_id"],
                "public",
                "u2",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent], edges);

        graph.EntityPlans[_idA].BlockingPaths.Should().BeEmpty();
    }

    [Fact]
    public void Multi_entity_cycle_breaks_deterministically_and_emits_every_entity_once()
    {
        var alpha = Entity(_idA, "public", "alpha");
        var beta = Entity(_idB, "public", "beta");
        var gamma = Entity(_idC, "public", "gamma");

        var edges = new[]
        {
            Edge(
                1,
                "fk_alpha_beta",
                "public",
                "alpha",
                ["beta_id"],
                "public",
                "beta",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                2,
                "fk_beta_gamma",
                "public",
                "beta",
                ["gamma_id"],
                "public",
                "gamma",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                3,
                "fk_gamma_alpha",
                "public",
                "gamma",
                ["alpha_id"],
                "public",
                "alpha",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
        };

        var graph1 = ForeignKeyGraphPlanner.Build([gamma, beta, alpha], edges);
        var graph2 = ForeignKeyGraphPlanner.Build([alpha, gamma, beta], edges);

        // Cycle breaks at smallest remaining (public, alpha), dropping beta then gamma to 0.
        graph1.ChildFirstEntityOrder.Should().Equal(_idA, _idB, _idC);
        graph2.ChildFirstEntityOrder.Should().Equal(_idA, _idB, _idC);
    }

    [Fact]
    public void Cycle_with_earlier_named_downstream_parent_breaks_cycle_before_parent()
    {
        var accounts = Entity(_idA, "public", "accounts");
        var beta = Entity(_idB, "public", "beta");
        var gamma = Entity(_idC, "public", "gamma");
        var aGrandParent = Entity(_idD, "public", "a_grandparents");

        var edges = new[]
        {
            Edge(
                1,
                "fk_beta_gamma",
                "public",
                "beta",
                ["gamma_id"],
                "public",
                "gamma",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                2,
                "fk_gamma_beta",
                "public",
                "gamma",
                ["beta_id"],
                "public",
                "beta",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                3,
                "fk_beta_accounts",
                "public",
                "beta",
                ["account_id"],
                "public",
                "accounts",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                4,
                "fk_gamma_accounts",
                "public",
                "gamma",
                ["account_id"],
                "public",
                "accounts",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                5,
                "fk_accounts_grandparent",
                "public",
                "accounts",
                ["grandparent_id"],
                "public",
                "a_grandparents",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
        };

        var graph1 = ForeignKeyGraphPlanner.Build([aGrandParent, accounts, gamma, beta], edges);
        var graph2 = ForeignKeyGraphPlanner.Build([beta, gamma, accounts, aGrandParent], edges);

        // Source SCC {beta, gamma} breaks at beta, then gamma, then accounts, then a_grandparents.
        graph1.ChildFirstEntityOrder.Should().Equal(_idB, _idC, _idA, _idD);
        graph2.ChildFirstEntityOrder.Should().Equal(_idB, _idC, _idA, _idD);
    }

    [Fact]
    public void Partitioned_child_and_parent_leaf_edges_resolve_by_root_while_preserving_concrete_hop_tables()
    {
        // Name the parent alphabetically before the child so ChildFirstEntityOrder can only
        // pass when ComputeChildFirstOrder resolves both ParentRootTable and ChildRootTable.
        var parent = Entity(_idA, "public", "alpha_part_parents");
        var child = Entity(_idB, "public", "zeta_part_children");

        var edges = new[]
        {
            new ForeignKeyEdge(
                1,
                "fk_leaf_child_to_leaf_parent",
                ChildSchema: "public",
                ChildTable: "zeta_part_children_p1",
                ChildRootSchema: "public",
                ChildRootTable: "zeta_part_children",
                ChildColumns: ["parent_id", "bucket"],
                ParentSchema: "public",
                ParentTable: "alpha_part_parents_p1",
                ParentRootSchema: "public",
                ParentRootTable: "alpha_part_parents",
                ParentColumns: ["id", "bucket"],
                DeleteAction: ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, child], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idB, _idA);

        var path = graph.EntityPlans[_idA].BlockingPaths.Should().ContainSingle().Subject;
        path.TargetSchema.Should().Be("public");
        path.TargetTable.Should().Be("alpha_part_parents");
        path.TriggeringAction.Should().Be(ForeignKeyDeleteAction.Cascade);
        path.LeafMatchesAllRows.Should().BeTrue();
        path.Hops.Should().ContainSingle();
        path.Hops[0].ChildTable.Should().Be("zeta_part_children_p1");
        path.Hops[0].ParentTable.Should().Be("alpha_part_parents_p1");
    }

    [Fact]
    public void Multiple_distinct_fks_between_same_tables_produce_distinct_ordered_blocking_paths()
    {
        var parent = Entity(_idA, "public", "users");
        var child = Entity(_idB, "public", "audit_entries");

        var edges = new[]
        {
            Edge(
                2,
                "fk_updated_by",
                "public",
                "audit_entries",
                ["updated_by_id"],
                "public",
                "users",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
            Edge(
                1,
                "fk_created_by",
                "public",
                "audit_entries",
                ["created_by_id"],
                "public",
                "users",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, child], edges);

        var paths = graph.EntityPlans[_idA].BlockingPaths;
        paths.Should().HaveCount(2);
        paths[0].Hops[0].ChildColumns.Should().Equal("created_by_id");
        paths[1].Hops[0].ChildColumns.Should().Equal("updated_by_id");
    }

    [Fact]
    public void SetNull_and_SetDefault_order_child_first_without_emitting_blocking_paths()
    {
        var parent = Entity(_idA, "public", "parents");
        var setNullChild = Entity(_idB, "public", "set_null_children");
        var setDefaultChild = Entity(_idC, "public", "set_default_children");

        var edges = new[]
        {
            Edge(
                1,
                "fk_sn",
                "public",
                "set_null_children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.SetNull
            ),
            Edge(
                2,
                "fk_sd",
                "public",
                "set_default_children",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.SetDefault
            ),
        };

        var graph = ForeignKeyGraphPlanner.Build([parent, setNullChild, setDefaultChild], edges);

        graph.ChildFirstEntityOrder.Should().Equal(_idC, _idB, _idA);
        graph.EntityPlans[_idA].BlockingPaths.Should().BeEmpty();
    }

    [Fact]
    public void Fan_in_parent_waits_for_all_children_then_preempts_later_named_independent_entity_deterministically()
    {
        // a_child and c_child both reference b_parent (inDegree[b_parent] == 2), while
        // z_independent has no FKs (inDegree == 0).
        // Expected order: a_child (0 -> decrements b_parent to 1), c_child (0 -> decrements
        // b_parent to 0), b_parent (now 0 and < z_independent), z_independent.
        var childA = Entity(_idA, "public", "a_child");
        var childC = Entity(_idB, "public", "c_child");
        var parentB = Entity(_idC, "public", "b_parent");
        var independentZ = Entity(_idD, "public", "z_independent");

        var edges = new[]
        {
            Edge(
                1,
                "fk_a_parent",
                "public",
                "a_child",
                ["parent_id"],
                "public",
                "b_parent",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
            Edge(
                2,
                "fk_c_parent",
                "public",
                "c_child",
                ["parent_id"],
                "public",
                "b_parent",
                ["id"],
                ForeignKeyDeleteAction.Restrict
            ),
        };

        var graphForward = ForeignKeyGraphPlanner.Build(
            [childA, childC, parentB, independentZ],
            edges
        );
        var graphReversed = ForeignKeyGraphPlanner.Build(
            [independentZ, parentB, childC, childA],
            edges
        );

        graphForward.ChildFirstEntityOrder.Should().Equal(_idA, _idB, _idC, _idD);
        graphReversed.ChildFirstEntityOrder.Should().Equal(_idA, _idB, _idC, _idD);
    }

    private static ColumnMetadata PkCol() => new("id", typeof(Guid), "uuid", null);

    private static ColumnMetadata AnchorCol() =>
        new("created_at", typeof(DateTimeOffset), "timestamp with time zone", null);

    private static PhysicalTableTarget PhysicalTable(string schema, string table) =>
        new(schema, table, [PkCol()], AnchorCol(), TenantColumn: null);

    private static RetainedEntityMetadata Entity(
        Guid id,
        string schema,
        string table,
        bool matchesAllRows = true
    ) =>
        new(
            typeof(object),
            id,
            table,
            table,
            schema,
            [PkCol()],
            AnchorCol(),
            TenantColumn: null,
            IsTenantless: true,
            matchesAllRows ? EntityMappingKind.Plain : EntityMappingKind.Tph,
            [PhysicalTable(schema, table)],
            matchesAllRows
                ? null
                : new TphFilterMetadata(
                    new ColumnMetadata("discriminator", typeof(string), "text", null),
                    MatchesAllRows: false,
                    IncludedDiscriminatorValues: [id.ToString("D")]
                ),
            TptHierarchy: null,
            new Dictionary<string, MappedPropertyMetadata>(),
            [],
            null,
            []
        );

    private static RetainedEntityMetadata TptEntity(
        Guid id,
        string schema,
        string table,
        IReadOnlyList<(string Schema, string Table)> ancestors,
        IReadOnlyList<(string Schema, string Table)> ownedDescendants,
        IReadOnlyList<TptInheritanceLink> inheritanceLinks
    )
    {
        var ancestorTables = ancestors.Select(a => PhysicalTable(a.Schema, a.Table)).ToList();
        var ownedDescendantTables = ownedDescendants
            .Select(d => PhysicalTable(d.Schema, d.Table))
            .ToList();
        var physicalTables = new List<PhysicalTableTarget> { PhysicalTable(schema, table) };
        physicalTables.AddRange(ancestorTables);
        physicalTables.AddRange(ownedDescendantTables);

        return new RetainedEntityMetadata(
            typeof(object),
            id,
            table,
            table,
            schema,
            [PkCol()],
            AnchorCol(),
            TenantColumn: null,
            IsTenantless: true,
            EntityMappingKind.Tpt,
            physicalTables,
            TphFilter: null,
            new TptHierarchyMetadata(
                ancestorTables,
                ownedDescendantTables,
                ExcludedSubtypeTables: [],
                inheritanceLinks,
                AnchorTableIndex: -1,
                TenantTableIndex: null
            ),
            new Dictionary<string, MappedPropertyMetadata>(),
            [],
            null,
            []
        );
    }

    private static ForeignKeyEdge Edge(
        uint oid,
        string name,
        string childSchema,
        string childTable,
        IReadOnlyList<string> childColumns,
        string parentSchema,
        string parentTable,
        IReadOnlyList<string> parentColumns,
        ForeignKeyDeleteAction action
    ) =>
        new(
            oid,
            name,
            childSchema,
            childTable,
            childSchema,
            childTable,
            childColumns,
            parentSchema,
            parentTable,
            parentSchema,
            parentTable,
            parentColumns,
            action
        );
}
