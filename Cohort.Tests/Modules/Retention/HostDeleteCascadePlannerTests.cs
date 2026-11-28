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

        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph.TargetSchema.Should().Be("public");
        graph.TargetTable.Should().Be("parents");
        graph.Nodes.Should().Equal(("public", "children"), ("public", "parents"));
        graph.TargetNodeId.Should().Be(1);
        graph.Edges.Should().ContainSingle();
        graph.Edges[0].FromNodeId.Should().Be(1);
        graph.Edges[0].ToNodeId.Should().Be(0);
        graph.Edges[0].Hop.ChildTable.Should().Be("children");
        graph.Edges[0].Hop.ParentTable.Should().Be("parents");
        graph.Edges[0].Hop.IsSelfReference.Should().BeFalse();
        var descendant = graph.Descendants.Should().ContainSingle().Subject;
        descendant.NodeId.Should().Be(0);
        descendant.DescendantEntity.EntityId.Should().Be(_idB);
    }

    [Fact]
    public void Planner_discovers_transitive_cascade_through_unmarked_middle_and_prunes_dead_end_branches()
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
            Edge(
                3,
                "fk_dead_end_parent",
                "public",
                "unmarked_dead_end",
                ["parent_id"],
                "public",
                "parents",
                ["id"],
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([parent], registry, edges);

        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph
            .Nodes.Should()
            .Equal(
                ("public", "parents"),
                ("public", "retained_leaves"),
                ("public", "unmarked_mid")
            );
        graph
            .Edges.Select(e => (e.Hop.ParentTable, e.Hop.ChildTable))
            .Should()
            .Equal(("parents", "unmarked_mid"), ("unmarked_mid", "retained_leaves"));
        var descendant = graph.Descendants.Should().ContainSingle().Subject;
        descendant.DescendantEntity.EntityId.Should().Be(_idB);
        graph.Nodes[descendant.NodeId].Table.Should().Be("retained_leaves");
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

        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph
            .Descendants.Select(d => (graph.Nodes[d.NodeId].Table, d.DescendantEntity.EntityId))
            .Should()
            .Equal(("retained_grandchildren", _idC), ("retained_middle", _idB));
        graph
            .Edges.Select(e => (e.Hop.ParentTable, e.Hop.ChildTable))
            .Should()
            .Equal(("parents", "retained_middle"), ("retained_middle", "retained_grandchildren"));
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

        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph
            .Descendants.Select(d => (graph.Nodes[d.NodeId].Table, d.DescendantEntity.EntityId))
            .Should()
            .Equal(("retained_gc", _idD), ("tph_items", _idB), ("tph_items", _idC));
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
            TenantColumn: null,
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
            TenantColumn: null,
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
        var fromBase = plans[_idA].Should().ContainSingle(g => g.TargetTable == "tpt_base").Subject;
        fromBase.Descendants.Should().ContainSingle(d => d.DescendantEntity.EntityId == _idB);
        fromBase.Edges.Should().ContainSingle(e => e.Hop.ChildTable == "tpt_separate_sub");

        var fromOwnedDerived = plans[_idA]
            .Should()
            .ContainSingle(g => g.TargetTable == "tpt_owned_derived")
            .Subject;
        fromOwnedDerived
            .Descendants.Should()
            .ContainSingle(d => d.DescendantEntity.EntityId == _idC);
        fromOwnedDerived
            .Edges.Should()
            .ContainSingle(e => e.Hop.ChildTable == "owned_derived_children");

        plans[_idA]
            .SelectMany(g => g.Descendants)
            .Should()
            .NotContain(d => d.DescendantEntity.EntityId == _idA);

        // Separately retained subtype excludes its own tpt_separate_sub -> tpt_base link so it does
        // not emit itself as a cascade descendant.
        plans[_idB]
            .SelectMany(g => g.Descendants)
            .Should()
            .NotContain(d => d.DescendantEntity.EntityId == _idB);
    }

    [Fact]
    public void Planner_terminates_on_cyclic_cascades_and_builds_one_graph_covering_cycles_and_diamonds()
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

        var graphA = plans[_idA].Should().ContainSingle().Subject;
        graphA
            .Nodes.Should()
            .Equal(
                ("public", "table_a"),
                ("public", "table_b"),
                ("public", "table_c"),
                ("public", "table_d")
            );
        graphA.TargetNodeId.Should().Be(0);
        graphA.Edges.Should().HaveCount(5);
        graphA
            .Descendants.Select(d => d.DescendantEntity.EntityId)
            .Should()
            .Equal(_idA, _idB, _idC, _idD);

        var graphC = plans[_idC].Should().ContainSingle().Subject;
        graphC.Nodes.Should().Equal(("public", "table_c"), ("public", "table_d"));
        graphC.Edges.Should().ContainSingle();
        graphC.Descendants.Select(d => d.DescendantEntity.EntityId).Should().Equal(_idD);
    }

    [Fact]
    public void Planner_deduplicates_identical_edges_across_multiple_sccs_and_self_refs()
    {
        var root = PlainEntity(_idA, "root", "public", "root_table");
        var leaf = PlainEntity(_idB, "leaf", "public", "scc2_y");
        var registry = new FakeRetentionRegistry(root, leaf);

        var edges = new[]
        {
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
            // Duplicate constraint with same columns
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

        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph.Nodes.Should().HaveCount(5);
        // 8 input edges with 1 duplicate -> 7 unique edges.
        graph.Edges.Should().HaveCount(7);
        graph
            .Edges.Should()
            .ContainSingle(e =>
                e.Hop.ParentTable == "scc1_a"
                && e.Hop.ChildTable == "scc1_a"
                && e.Hop.IsSelfReference
            );
        graph.Descendants.Should().ContainSingle(d => d.DescendantEntity.EntityId == _idB);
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
        directSelf.Nodes.Should().Equal(("public", "nodes"));
        directSelf.TargetNodeId.Should().Be(0);
        directSelf.Edges.Should().ContainSingle();
        directSelf.Edges[0].FromNodeId.Should().Be(0);
        directSelf.Edges[0].ToNodeId.Should().Be(0);
        directSelf.Edges[0].Hop.IsSelfReference.Should().BeTrue();
        directSelf
            .Descendants.Should()
            .ContainSingle(d => d.NodeId == 0 && d.DescendantEntity.EntityId == _idB);

        var fromParent = plans[_idA].Should().ContainSingle().Subject;
        fromParent.Nodes.Should().Equal(("public", "nodes"), ("public", "parents"));
        fromParent.Edges.Should().HaveCount(2);
        fromParent
            .Edges.Should()
            .ContainSingle(e =>
                e.Hop.ParentTable == "parents"
                && e.Hop.ChildTable == "nodes"
                && !e.Hop.IsSelfReference
            );
        fromParent
            .Edges.Should()
            .ContainSingle(e =>
                e.Hop.ParentTable == "nodes" && e.Hop.ChildTable == "nodes" && e.Hop.IsSelfReference
            );
        fromParent.Descendants.Should().ContainSingle(d => d.DescendantEntity.EntityId == _idB);
    }

    [Fact]
    public void Planner_builds_linear_graph_for_stacked_diamonds_instead_of_exponential_paths()
    {
        const int diamondCount = 4;
        var root = PlainEntity(_idA, "root", "public", "stage_0");
        var leaf = PlainEntity(_idB, "leaf", "public", $"stage_{diamondCount}");
        var registry = new FakeRetentionRegistry(root, leaf);

        var edges = new List<ForeignKeyEdge>();
        uint oid = 1;
        for (var i = 0; i < diamondCount; i++)
        {
            var prev = $"stage_{i}";
            var left = $"diamond_{i}_left";
            var right = $"diamond_{i}_right";
            var next = $"stage_{i + 1}";

            edges.Add(
                Edge(
                    oid++,
                    $"fk_{left}_{prev}",
                    "public",
                    left,
                    ["parent_id"],
                    "public",
                    prev,
                    ["id"],
                    ForeignKeyDeleteAction.Cascade
                )
            );
            edges.Add(
                Edge(
                    oid++,
                    $"fk_{right}_{prev}",
                    "public",
                    right,
                    ["parent_id"],
                    "public",
                    prev,
                    ["id"],
                    ForeignKeyDeleteAction.Cascade
                )
            );
            edges.Add(
                Edge(
                    oid++,
                    $"fk_{next}_{left}",
                    "public",
                    next,
                    ["left_id"],
                    "public",
                    left,
                    ["id"],
                    ForeignKeyDeleteAction.Cascade
                )
            );
            edges.Add(
                Edge(
                    oid++,
                    $"fk_{next}_{right}",
                    "public",
                    next,
                    ["right_id"],
                    "public",
                    right,
                    ["id"],
                    ForeignKeyDeleteAction.Cascade
                )
            );
        }

        var plans = HostDeleteCascadePlanner.Plan([root], registry, edges);

        // One single graph with 3*k + 1 = 13 nodes and 4*k = 16 edges (not 2^4 = 16 paths).
        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph.Nodes.Should().HaveCount(3 * diamondCount + 1);
        graph.Edges.Should().HaveCount(4 * diamondCount);
        graph
            .Descendants.Should()
            .ContainSingle(d =>
                d.DescendantEntity.EntityId == _idB
                && graph.Nodes[d.NodeId].Schema == "public"
                && graph.Nodes[d.NodeId].Table == $"stage_{diamondCount}"
            );
    }

    [Fact]
    public void Planner_keys_graph_nodes_by_partition_root_while_preserving_leaf_partition_hop_tables()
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
                ForeignKeyDeleteAction.Cascade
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
                ForeignKeyDeleteAction.Cascade
            ),
        };

        var plans = HostDeleteCascadePlanner.Plan([entityA], registry, edges);

        var graph = plans[_idA].Should().ContainSingle().Subject;
        graph.Nodes.Should().Equal(("public", "part_a"), ("public", "part_b"));
        graph.TargetNodeId.Should().Be(0);
        graph.Edges.Should().HaveCount(2);
        graph
            .Edges.Should()
            .ContainSingle(e =>
                e.FromNodeId == 0 && e.ToNodeId == 1 && e.Hop.ChildTable == "part_b_2025"
            );
        graph
            .Edges.Should()
            .ContainSingle(e =>
                e.FromNodeId == 1 && e.ToNodeId == 0 && e.Hop.ParentTable == "part_b_2025"
            );
        graph.Descendants.Select(d => d.DescendantEntity.EntityId).Should().Equal(_idA, _idB);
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
    public async Task Service_empty_rows_validates_tenancy_runs_inside_scope_and_store_and_skips_fk_reader_and_rules()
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
        singleHarness
            .Scope.Contexts.Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass));
        singleHarness.Store.Calls.Should().ContainSingle().Which.Targets.Should().BeEmpty();
        singleHarness.FkReader.ReadEdgesCalls.Should().Be(0);
        singleHarness.FkReader.ReadCalls.Should().Be(0);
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
        multiHarness
            .Scope.Contexts.Should()
            .ContainSingle()
            .Which.Should()
            .Be(new RetentionExecutionContext.Tenant(_tenant1));
        multiHarness.Store.Calls.Should().ContainSingle().Which.Targets.Should().BeEmpty();
        multiHarness.FkReader.ReadEdgesCalls.Should().Be(0);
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
        harness.FkReader.ReadEdgesCalls.Should().Be(1);
        harness.FkReader.ReadCalls.Should().Be(0);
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
        var cascadeGraph = target.CascadeGraphs.Should().ContainSingle().Subject;
        var cascadeDescendant = cascadeGraph.Descendants.Should().ContainSingle().Subject;
        cascadeDescendant.DescendantEntity.EntityId.Should().Be(_idB);
        cascadeDescendant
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
                "child-cat" when ctx.Tenant is null => new RetentionRule(
                    RetentionPeriod.Zero,
                    RetentionStrategy.Purge,
                    RetentionPeriod.FromDays(14)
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

        var cascadeDescendant = target
            .CascadeGraphs.Should()
            .ContainSingle()
            .Subject.Descendants.Should()
            .ContainSingle()
            .Subject;
        cascadeDescendant.DescendantEntity.EntityId.Should().Be(_idB);
        cascadeDescendant.LegalMinCutoff.Should().BeNull();
        cascadeDescendant.ResolveTenantLegalMinCutoff.Should().NotBeNull();

        var londonTz = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        var expectedTenant1Cutoff = new HostDeleteLegalMinCutoff(
            CalendarCutoff.Compute(_fixedNow, RetentionPeriod.FromDays(30), londonTz),
            CalendarCutoff.ComputeDate(_fixedNow, RetentionPeriod.FromDays(30), londonTz)
        );
        var expectedNullTenantCutoff = new HostDeleteLegalMinCutoff(
            CalendarCutoff.Compute(_fixedNow, RetentionPeriod.FromDays(14), londonTz),
            CalendarCutoff.ComputeDate(_fixedNow, RetentionPeriod.FromDays(14), londonTz)
        );

        var cutoff1First = await cascadeDescendant.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        var cutoff1Second = await cascadeDescendant.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        var cutoff2First = await cascadeDescendant.ResolveTenantLegalMinCutoff!(
            _tenant2,
            CancellationToken.None
        );
        var cutoff2Second = await cascadeDescendant.ResolveTenantLegalMinCutoff!(
            _tenant2,
            CancellationToken.None
        );
        var cutoffNullFirst = await cascadeDescendant.ResolveTenantLegalMinCutoff!(
            null,
            CancellationToken.None
        );
        var cutoffNullSecond = await cascadeDescendant.ResolveTenantLegalMinCutoff!(
            null,
            CancellationToken.None
        );

        cutoff1First.Should().Be(expectedTenant1Cutoff);
        cutoff1Second.Should().Be(expectedTenant1Cutoff);
        cutoff2First.Should().BeNull();
        cutoff2Second.Should().BeNull();
        cutoffNullFirst.Should().Be(expectedNullTenantCutoff);
        cutoffNullSecond.Should().Be(expectedNullTenantCutoff);

        // Memoised per (EntityId, TenantId?): each tenant (including null) was resolved once.
        ruleProvider
            .ReceivedContexts.Where(c => c.Category == "child-cat")
            .Select(c => c.Tenant?.Id)
            .Should()
            .Equal(_tenant1, _tenant2, null);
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
            TenantColumn: null,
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
            TenantColumn: TenantColumn(),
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
            TenantColumn: null,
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

        // Tenantless derived subtype (_idB): eager cutoff, null TenantId, cascade graphs planned.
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
            .CascadeGraphs.SelectMany(g => g.Descendants)
            .Should()
            .ContainSingle(d => d.DescendantEntity.EntityId == _idD);

        // Tenanted derived subtype (_idC): deferred per-tenant callback, null cutoff and TenantId.
        var subTenanted = target.FallbackSubtypeTargets[1];
        subTenanted.Row.EntityId.Should().Be(_idC);
        subTenanted.Row.TenantId.Should().BeNull();
        subTenanted.Row.KeyValues.Should().Equal(77);
        subTenanted.LegalMinCutoff.Should().BeNull();
        subTenanted.ResolveTenantLegalMinCutoff.Should().NotBeNull();
        subTenanted
            .CascadeGraphs.SelectMany(g => g.Descendants)
            .Should()
            .ContainSingle(d => d.DescendantEntity.EntityId == _idD);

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
            TenantColumn: TenantColumn(),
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
            TenantColumn: TenantColumn(),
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
            TenantColumn: TenantColumn(),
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
        fallback
            .CascadeGraphs.SelectMany(g => g.Descendants)
            .Should()
            .ContainSingle(d => d.DescendantEntity.EntityId == _idD);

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
            TenantColumn: null,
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
            TenantColumn: TenantColumn(),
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
            .CascadeGraphs.Should()
            .ContainSingle()
            .Subject.Descendants.Should()
            .ContainSingle(d => d.DescendantEntity.EntityId == _idC)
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

        // 2) Tenanted parent cascading to tenanted child (directly and via tenantless mid) shares
        // one cascade graph and always uses per-tenant resolver, preserving ukTenant verbatim.
        var mtGraph = targets[1].CascadeGraphs.Should().ContainSingle().Subject;
        var directMtCascade = mtGraph
            .Descendants.Should()
            .ContainSingle(d => d.DescendantEntity.EntityId == _idC)
            .Subject;
        directMtCascade.LegalMinCutoff.Should().BeNull();
        directMtCascade.ResolveTenantLegalMinCutoff.Should().NotBeNull();
        var mtUkCutoff = await directMtCascade.ResolveTenantLegalMinCutoff!(
            _tenant1,
            CancellationToken.None
        );
        mtUkCutoff.Should().Be(ukCutoff);

        // 3) Tenantless dual-marked TPH base with explicit ukTenant: tenanted derived subtype
        // must leave subRow.TenantId null and attach per-tenant LegalMin resolver.
        var fallback = targets[2].FallbackSubtypeTargets.Should().ContainSingle().Subject;
        fallback.Entity.EntityId.Should().Be(tphIdDerived);
        fallback.Row.TenantId.Should().BeNull();
        fallback.LegalMinCutoff.Should().BeNull();
        fallback.ResolveTenantLegalMinCutoff.Should().NotBeNull();
    }

    // --- Helpers & hand-written fakes ---

    private sealed record ServiceHarness(
        HostDeleteGuardService Service,
        FakeCohortReadiness Readiness,
        FakeForeignKeyGraphReader FkReader,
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

        return new ServiceHarness(service, readiness, fkReader, scope, store);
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
            TenantColumn: null,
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
            TenantColumn: TenantColumn(),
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
            TenantColumn: null,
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
            action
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
        public int ReadEdgesCalls { get; private set; }

        public int ReadCalls { get; private set; }

        public Task<IReadOnlyList<ForeignKeyEdge>> ReadEdgesAsync(
            CancellationToken cancellationToken = default
        )
        {
            ReadEdgesCalls++;
            return Task.FromResult(edges);
        }

        public Task<ForeignKeyGraph> ReadAsync(
            IRetentionRegistry registry,
            CancellationToken cancellationToken = default
        )
        {
            ReadCalls++;
            return Task.FromResult(
                new ForeignKeyGraph(edges, [], new Dictionary<Guid, EntityForeignKeyPlan>())
            );
        }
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

        public async Task<HostDeleteOutcome> ExecuteAsync(
            string cohortSchema,
            DateTimeOffset asOfUtc,
            IReadOnlyList<HostDeleteTargetRow> targets,
            Func<CancellationToken, Task> deleteAction,
            CancellationToken cancellationToken = default
        )
        {
            Calls.Add(new StoreCall(cohortSchema, asOfUtc, targets));
            if (outcome == HostDeleteOutcome.Executed)
            {
                await deleteAction(cancellationToken).ConfigureAwait(false);
            }

            return outcome;
        }
    }

    private sealed class FakeTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }
}
