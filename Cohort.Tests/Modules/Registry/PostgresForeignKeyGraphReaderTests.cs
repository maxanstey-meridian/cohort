using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Registry;

[Collection(PostgresCollection.Name)]
public sealed class PostgresForeignKeyGraphReaderTests(PostgresContainerFixture fixture)
{
    private static readonly Guid _parentEntityId = Guid.Parse(
        "f1000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _childEntityId = Guid.Parse(
        "f1000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _partitionedParentId = Guid.Parse(
        "f1000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _partitionedChildId = Guid.Parse(
        "f1000000-0000-0000-0000-000000000004"
    );
    private static readonly Guid _partitionedLeafTargetId = Guid.Parse(
        "f1000000-0000-0000-0000-000000000005"
    );
    private static readonly Guid _tptAlphaParentId = Guid.Parse(
        "f1000000-0000-0000-0000-000000000006"
    );
    private static readonly Guid _tptSubAId = Guid.Parse("f1000000-0000-0000-0000-000000000007");
    private static readonly Guid _tptSubBId = Guid.Parse("f1000000-0000-0000-0000-000000000008");

    [Fact]
    public async Task Reads_all_delete_actions_and_ReadEdgesAsync_matches_ReadAsync_edges_via_DI()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await ExecuteSqlAsync(
            database.MigratorConnectionString,
            """
            CREATE TABLE fk_parents (
                id uuid PRIMARY KEY,
                created_at timestamptz NOT NULL
            );

            CREATE TABLE fk_cascade_children (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL,
                created_at timestamptz NOT NULL,
                CONSTRAINT fk_cascade FOREIGN KEY (parent_id)
                    REFERENCES fk_parents (id) ON DELETE CASCADE
            );

            CREATE TABLE fk_restrict_children (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL,
                CONSTRAINT fk_restrict FOREIGN KEY (parent_id)
                    REFERENCES fk_parents (id) ON DELETE RESTRICT
            );

            CREATE TABLE fk_no_action_deferred_children (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL,
                CONSTRAINT fk_no_action_deferred FOREIGN KEY (parent_id)
                    REFERENCES fk_parents (id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED
            );

            CREATE TABLE fk_set_null_children (
                id uuid PRIMARY KEY,
                parent_id uuid NULL,
                CONSTRAINT fk_set_null FOREIGN KEY (parent_id)
                    REFERENCES fk_parents (id) ON DELETE SET NULL
            );

            CREATE TABLE fk_set_null_cols_parents (
                tenant_id uuid NOT NULL,
                id uuid NOT NULL,
                PRIMARY KEY (tenant_id, id)
            );

            CREATE TABLE fk_set_null_cols_children (
                id uuid PRIMARY KEY,
                tenant_id uuid NOT NULL,
                parent_id uuid NULL,
                CONSTRAINT fk_set_null_cols FOREIGN KEY (tenant_id, parent_id)
                    REFERENCES fk_set_null_cols_parents (tenant_id, id) ON DELETE SET NULL (parent_id)
            );

            CREATE TABLE fk_set_default_children (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
                CONSTRAINT fk_set_default FOREIGN KEY (parent_id)
                    REFERENCES fk_parents (id) ON DELETE SET DEFAULT
            );
            """
        );

        await using var provider = BuildServiceProvider<FkReaderDbContext>(
            database.MigratorConnectionString
        );
        await using var scope = provider.CreateAsyncScope();
        var reader = scope.ServiceProvider.GetRequiredService<IForeignKeyGraphReader>();
        var dbContext = scope.ServiceProvider.GetRequiredService<FkReaderDbContext>();
        var options = scope.ServiceProvider.GetRequiredService<CohortOptions>();
        var registry = EfRetentionRegistry.Build(dbContext.Model, options);

        var graph = await reader.ReadAsync(registry);
        var rawEdges = await reader.ReadEdgesAsync();
        rawEdges.Should().BeEquivalentTo(graph.Edges, o => o.WithStrictOrdering());

        var cascadeEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_cascade")
            .Subject;
        cascadeEdge.DeleteAction.Should().Be(ForeignKeyDeleteAction.Cascade);
        cascadeEdge.ChildSchema.Should().Be("public");
        cascadeEdge.ChildTable.Should().Be("fk_cascade_children");
        cascadeEdge.ChildColumns.Should().Equal("parent_id");
        cascadeEdge.ParentSchema.Should().Be("public");
        cascadeEdge.ParentTable.Should().Be("fk_parents");
        cascadeEdge.ParentColumns.Should().Equal("id");

        var restrictEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_restrict")
            .Subject;
        restrictEdge.DeleteAction.Should().Be(ForeignKeyDeleteAction.Restrict);

        var deferredEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_no_action_deferred")
            .Subject;
        deferredEdge.DeleteAction.Should().Be(ForeignKeyDeleteAction.NoAction);

        var setNullEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_set_null")
            .Subject;
        setNullEdge.DeleteAction.Should().Be(ForeignKeyDeleteAction.SetNull);

        var setNullColsEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_set_null_cols")
            .Subject;
        setNullColsEdge.DeleteAction.Should().Be(ForeignKeyDeleteAction.SetNull);
        setNullColsEdge.ChildColumns.Should().Equal("tenant_id", "parent_id");
        setNullColsEdge.ParentColumns.Should().Equal("tenant_id", "id");

        var setDefaultEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_set_default")
            .Subject;
        setDefaultEdge.DeleteAction.Should().Be(ForeignKeyDeleteAction.SetDefault);

        // Child entity runs before parent entity
        graph.ChildFirstEntityOrder.Should().Equal(_childEntityId, _parentEntityId);

        // Parent has 1 direct blocking graph: 1 cascade edge (retained child) and 3
        // restrict/no-action/set-default terminals.
        var parentPlan = graph.EntityPlans[_parentEntityId];
        var parentGraph = parentPlan.BlockingGraphs.Should().ContainSingle().Subject;
        parentGraph.HasCascadeIntermediates.Should().BeFalse();
        parentGraph.CascadeEdges.Should().ContainSingle();
        parentGraph.RetainedTerminals.Should().ContainSingle();
        parentGraph
            .RestrictTerminals.Select(r => r.TriggeringAction)
            .Should()
            .BeEquivalentTo([
                ForeignKeyDeleteAction.NoAction,
                ForeignKeyDeleteAction.Restrict,
                ForeignKeyDeleteAction.SetDefault,
            ]);
    }

    [Fact]
    public async Task Deduplicates_cloned_partition_constraints_and_resolves_leaf_targeted_fks_to_root()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await ExecuteSqlAsync(
            database.MigratorConnectionString,
            """
            CREATE TABLE part_parents (
                id uuid NOT NULL,
                bucket int NOT NULL,
                created_at timestamptz NOT NULL,
                PRIMARY KEY (id, bucket)
            ) PARTITION BY LIST (bucket);

            CREATE TABLE part_parents_p1 PARTITION OF part_parents FOR VALUES IN (1);
            CREATE TABLE part_parents_p2 PARTITION OF part_parents FOR VALUES IN (2);

            CREATE TABLE alpha_part_leaf_targets (
                id uuid PRIMARY KEY,
                created_at timestamptz NOT NULL
            );

            CREATE TABLE part_children (
                id uuid NOT NULL,
                parent_id uuid NOT NULL,
                leaf_target_id uuid NULL,
                bucket int NOT NULL,
                created_at timestamptz NOT NULL,
                PRIMARY KEY (id, bucket),
                CONSTRAINT fk_part_child_parent FOREIGN KEY (parent_id, bucket)
                    REFERENCES part_parents (id, bucket) ON DELETE RESTRICT
            ) PARTITION BY LIST (bucket);

            CREATE TABLE part_children_p1 PARTITION OF part_children FOR VALUES IN (1);
            CREATE TABLE part_children_p2 PARTITION OF part_children FOR VALUES IN (2);

            ALTER TABLE part_children_p1
                ADD CONSTRAINT fk_leaf_child_to_target FOREIGN KEY (leaf_target_id)
                REFERENCES alpha_part_leaf_targets (id) ON DELETE CASCADE;

            CREATE TABLE leaf_ref_children (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL,
                bucket int NOT NULL,
                CONSTRAINT fk_leaf_target FOREIGN KEY (parent_id, bucket)
                    REFERENCES part_parents_p1 (id, bucket) ON DELETE RESTRICT
            );
            """
        );

        await using var provider = BuildServiceProvider<PartitionedFkReaderDbContext>(
            database.MigratorConnectionString
        );
        await using var scope = provider.CreateAsyncScope();
        var reader = scope.ServiceProvider.GetRequiredService<IForeignKeyGraphReader>();
        var dbContext = scope.ServiceProvider.GetRequiredService<PartitionedFkReaderDbContext>();
        var options = scope.ServiceProvider.GetRequiredService<CohortOptions>();
        var registry = EfRetentionRegistry.Build(dbContext.Model, options);

        var graph = await reader.ReadAsync(registry);

        // Cloned partition constraints on part_children_p1 / part_children_p2 (conparentid != 0)
        // are excluded; direct leaf-partition FK fk_leaf_child_to_target (conparentid == 0) stays.
        graph.Edges.Should().HaveCount(3);

        var rootEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_part_child_parent")
            .Subject;
        rootEdge.ChildTable.Should().Be("part_children");
        rootEdge.ChildRootTable.Should().Be("part_children");
        rootEdge.ParentTable.Should().Be("part_parents");
        rootEdge.ParentRootTable.Should().Be("part_parents");

        var leafParentEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_leaf_target")
            .Subject;
        leafParentEdge.ChildTable.Should().Be("leaf_ref_children");
        leafParentEdge.ChildRootTable.Should().Be("leaf_ref_children");
        leafParentEdge.ParentTable.Should().Be("part_parents_p1");
        leafParentEdge.ParentRootTable.Should().Be("part_parents");

        var leafChildEdge = graph
            .Edges.Should()
            .ContainSingle(e => e.ConstraintName == "fk_leaf_child_to_target")
            .Subject;
        leafChildEdge.ChildTable.Should().Be("part_children_p1");
        leafChildEdge.ChildRootTable.Should().Be("part_children");
        leafChildEdge.ParentTable.Should().Be("alpha_part_leaf_targets");
        leafChildEdge.ParentRootTable.Should().Be("alpha_part_leaf_targets");

        // Child root resolution orders part_children before alpha_part_leaf_targets (despite
        // alphabetical order) and before part_parents.
        graph
            .ChildFirstEntityOrder.Should()
            .Equal(_partitionedChildId, _partitionedLeafTargetId, _partitionedParentId);

        // Both parent-side edges map onto the partitioned parent entity's blocking graph.
        var parentPlan = graph.EntityPlans[_partitionedParentId];
        var parentGraph = parentPlan.BlockingGraphs.Should().ContainSingle().Subject;
        parentGraph.HasCascadeIntermediates.Should().BeFalse();
        parentGraph
            .RestrictTerminals.Select(r => r.Hop.ChildTable)
            .Should()
            .Equal("leaf_ref_children", "part_children");

        // Child root resolution maps part_children_p1 CASCADE onto alpha_part_leaf_targets' plan.
        var leafTargetPlan = graph.EntityPlans[_partitionedLeafTargetId];
        var leafTargetGraph = leafTargetPlan.BlockingGraphs.Should().ContainSingle().Subject;
        leafTargetGraph.HasCascadeIntermediates.Should().BeFalse();
        leafTargetGraph.RetainedTerminals.Should().ContainSingle(t => t.MatchesAllRows);
        leafTargetGraph.CascadeEdges.Should().ContainSingle();
        leafTargetGraph.CascadeEdges[0].Hop.ChildTable.Should().Be("part_children_p1");
        leafTargetGraph.CascadeEdges[0].Hop.ParentTable.Should().Be("alpha_part_leaf_targets");
    }

    [Fact]
    public async Task Reads_tpt_hierarchy_with_unmarked_base_and_two_retained_subtypes_without_false_cycles_or_base_ownership()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await ExecuteSqlAsync(
            database.MigratorConnectionString,
            """
            CREATE TABLE alpha_ext_parents (
                id uuid PRIMARY KEY,
                created_at timestamptz NOT NULL
            );

            CREATE TABLE tpt_bases (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL,
                created_at timestamptz NOT NULL,
                CONSTRAINT fk_tpt_base_parent FOREIGN KEY (parent_id)
                    REFERENCES alpha_ext_parents (id) ON DELETE CASCADE
            );

            CREATE TABLE tpt_sub_a (
                id uuid PRIMARY KEY,
                CONSTRAINT fk_tpt_sub_a_base FOREIGN KEY (id)
                    REFERENCES tpt_bases (id) ON DELETE CASCADE
            );

            CREATE TABLE tpt_sub_b (
                id uuid PRIMARY KEY,
                CONSTRAINT fk_tpt_sub_b_base FOREIGN KEY (id)
                    REFERENCES tpt_bases (id) ON DELETE CASCADE
            );

            CREATE TABLE tpt_sub_unmarked (
                id uuid PRIMARY KEY,
                CONSTRAINT fk_tpt_sub_unmarked_base FOREIGN KEY (id)
                    REFERENCES tpt_bases (id) ON DELETE CASCADE
            );
            """
        );

        await using var provider = BuildServiceProvider<TptFkReaderDbContext>(
            database.MigratorConnectionString
        );
        await using var scope = provider.CreateAsyncScope();
        var reader = scope.ServiceProvider.GetRequiredService<IForeignKeyGraphReader>();
        var dbContext = scope.ServiceProvider.GetRequiredService<TptFkReaderDbContext>();
        var options = scope.ServiceProvider.GetRequiredService<CohortOptions>();
        var registry = EfRetentionRegistry.Build(dbContext.Model, options);

        var graph = await reader.ReadAsync(registry);

        // Both retained subtypes run before alpha_ext_parents without a false TPT cycle.
        graph.ChildFirstEntityOrder.Should().Equal(_tptSubAId, _tptSubBId, _tptAlphaParentId);

        // Unmarked tpt_bases is not treated as a full-table owner: alpha_ext_parents gets one
        // multi-hop blocking graph through tpt_bases to retained terminals tpt_sub_a and tpt_sub_b.
        var parentGraph = graph
            .EntityPlans[_tptAlphaParentId]
            .BlockingGraphs.Should()
            .ContainSingle()
            .Subject;
        parentGraph.HasCascadeIntermediates.Should().BeTrue();
        parentGraph
            .Nodes.Should()
            .Equal(
                ("public", "alpha_ext_parents"),
                ("public", "tpt_bases"),
                ("public", "tpt_sub_a"),
                ("public", "tpt_sub_b")
            );
        parentGraph
            .RetainedTerminals.Select(t => parentGraph.Nodes[t.NodeId].Table)
            .Should()
            .Equal("tpt_sub_a", "tpt_sub_b");

        graph.EntityPlans[_tptSubAId].BlockingGraphs.Should().BeEmpty();
        graph.EntityPlans[_tptSubBId].BlockingGraphs.Should().BeEmpty();
    }

    [Fact]
    public async Task Never_caches_across_calls_when_fk_constraint_is_altered_in_same_scope()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await ExecuteSqlAsync(
            database.MigratorConnectionString,
            """
            CREATE TABLE fk_parents (
                id uuid PRIMARY KEY,
                created_at timestamptz NOT NULL
            );

            CREATE TABLE fk_cascade_children (
                id uuid PRIMARY KEY,
                parent_id uuid NOT NULL,
                created_at timestamptz NOT NULL,
                CONSTRAINT fk_mutable FOREIGN KEY (parent_id)
                    REFERENCES fk_parents (id) ON DELETE RESTRICT
            );
            """
        );

        await using var provider = BuildServiceProvider<FkReaderDbContext>(
            database.MigratorConnectionString
        );
        await using var scope = provider.CreateAsyncScope();
        var reader = scope.ServiceProvider.GetRequiredService<IForeignKeyGraphReader>();
        var dbContext = scope.ServiceProvider.GetRequiredService<FkReaderDbContext>();
        var options = scope.ServiceProvider.GetRequiredService<CohortOptions>();
        var registry = EfRetentionRegistry.Build(dbContext.Model, options);

        var firstGraph = await reader.ReadAsync(registry);
        firstGraph
            .Edges.Should()
            .ContainSingle(e =>
                e.ConstraintName == "fk_mutable"
                && e.DeleteAction == ForeignKeyDeleteAction.Restrict
            );

        await ExecuteSqlAsync(
            database.MigratorConnectionString,
            """
            ALTER TABLE fk_cascade_children DROP CONSTRAINT fk_mutable;
            ALTER TABLE fk_cascade_children
                ADD CONSTRAINT fk_mutable FOREIGN KEY (parent_id)
                REFERENCES fk_parents (id) ON DELETE CASCADE;
            """
        );

        var secondGraph = await reader.ReadAsync(registry);
        secondGraph
            .Edges.Should()
            .ContainSingle(e =>
                e.ConstraintName == "fk_mutable" && e.DeleteAction == ForeignKeyDeleteAction.Cascade
            );
    }

    private static ServiceProvider BuildServiceProvider<TContext>(string connectionString)
        where TContext : DbContext
    {
        var services = new ServiceCollection();
        services.AddDbContext<TContext>(o => o.UseNpgsql(connectionString));
        services.AddCohort<TContext>(o => o.SingleTenant());
        return services.BuildServiceProvider();
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, connection);
        await cmd.ExecuteNonQueryAsync();
    }

    [Retain("fk-parent", nameof(FkParentEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000001")]
    private sealed class FkParentEntity
    {
        public Guid Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("fk-child", nameof(FkCascadeChildEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000002")]
    private sealed class FkCascadeChildEntity
    {
        public Guid Id { get; set; }

        public Guid ParentId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class FkReaderDbContext(DbContextOptions<FkReaderDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FkParentEntity>(b =>
            {
                b.ToTable("fk_parents");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });

            modelBuilder.Entity<FkCascadeChildEntity>(b =>
            {
                b.ToTable("fk_cascade_children");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.ParentId).HasColumnName("parent_id");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });
        }
    }

    [Retain("part-parent", nameof(PartitionedParentEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000003")]
    private sealed class PartitionedParentEntity
    {
        public Guid Id { get; set; }

        public int Bucket { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("part-child", nameof(PartitionedChildEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000004")]
    private sealed class PartitionedChildEntity
    {
        public Guid Id { get; set; }

        public Guid ParentId { get; set; }

        public Guid? LeafTargetId { get; set; }

        public int Bucket { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("part-leaf-target", nameof(PartitionedLeafTargetEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000005")]
    private sealed class PartitionedLeafTargetEntity
    {
        public Guid Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class PartitionedFkReaderDbContext(
        DbContextOptions<PartitionedFkReaderDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PartitionedParentEntity>(b =>
            {
                b.ToTable("part_parents");
                b.HasKey(e => new { e.Id, e.Bucket });
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.Bucket).HasColumnName("bucket");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });

            modelBuilder.Entity<PartitionedChildEntity>(b =>
            {
                b.ToTable("part_children");
                b.HasKey(e => new { e.Id, e.Bucket });
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.ParentId).HasColumnName("parent_id");
                b.Property(e => e.LeafTargetId).HasColumnName("leaf_target_id");
                b.Property(e => e.Bucket).HasColumnName("bucket");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });

            modelBuilder.Entity<PartitionedLeafTargetEntity>(b =>
            {
                b.ToTable("alpha_part_leaf_targets");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });
        }
    }

    [Retain("tpt-alpha-parent", nameof(TptAlphaParentEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000006")]
    private sealed class TptAlphaParentEntity
    {
        public Guid Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private abstract class TptUnmarkedBaseEntity
    {
        public Guid Id { get; set; }

        public Guid ParentId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("tpt-sub-a", nameof(TptUnmarkedBaseEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000007")]
    private sealed class TptSubAEntity : TptUnmarkedBaseEntity;

    [Retain("tpt-sub-b", nameof(TptUnmarkedBaseEntity.CreatedAt))]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000008")]
    private sealed class TptSubBEntity : TptUnmarkedBaseEntity;

    private sealed class TptSubUnmarkedEntity : TptUnmarkedBaseEntity;

    private sealed class TptFkReaderDbContext(DbContextOptions<TptFkReaderDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TptAlphaParentEntity>(b =>
            {
                b.ToTable("alpha_ext_parents");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });

            modelBuilder.Entity<TptUnmarkedBaseEntity>(b =>
            {
                b.UseTptMappingStrategy();
                b.ToTable("tpt_bases");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnName("id");
                b.Property(e => e.ParentId).HasColumnName("parent_id");
                b.Property(e => e.CreatedAt).HasColumnName("created_at");
            });

            modelBuilder.Entity<TptSubAEntity>(b => b.ToTable("tpt_sub_a"));
            modelBuilder.Entity<TptSubBEntity>(b => b.ToTable("tpt_sub_b"));
            modelBuilder.Entity<TptSubUnmarkedEntity>(b => b.ToTable("tpt_sub_unmarked"));
        }
    }
}
