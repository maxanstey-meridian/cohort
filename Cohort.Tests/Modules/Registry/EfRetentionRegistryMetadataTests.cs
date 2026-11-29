using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Xunit;

namespace Cohort.Tests.Modules.Registry;

public sealed class EfRetentionRegistryMetadataTests
{
    private const string DummyConnectionString =
        "Host=127.0.0.1;Port=1;Database=cohort_metadata_unit;Username=u;Password=p";

    [Fact]
    public void Tph_base_only_sets_matches_all_rows_and_collects_concrete_discriminators()
    {
        using var context = CreateContext<TphBaseOnlyContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(TphBaseOnlyRoot));
        meta.MappingKind.Should().Be(EntityMappingKind.Tph);
        meta.TptHierarchy.Should().BeNull();
        meta.PhysicalTables.Should().ContainSingle();
        meta.PhysicalTables[0].Schema.Should().Be("public");
        meta.PhysicalTables[0].TableName.Should().Be("tph_base_only");
        meta.PhysicalTables[0].PrimaryKeyColumns.Select(c => c.ColumnName).Should().Equal("Id");
        meta.PhysicalTables[0].AnchorColumn!.ColumnName.Should().Be("CreatedAt");

        meta.TphFilter.Should().NotBeNull();
        meta.TphFilter!.DiscriminatorColumn.ColumnName.Should().Be("kind");
        meta.TphFilter.MatchesAllRows.Should().BeTrue();
        meta.TphFilter.IncludedDiscriminatorValues.Should()
            .BeEquivalentTo(["root", "child_a", "child_b"]);
    }

    [Fact]
    public void Tph_subtype_only_filters_to_subtype_and_unannotated_descendants()
    {
        using var context = CreateContext<TphSubtypeOnlyContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(TphSubOnlyChild));
        meta.MappingKind.Should().Be(EntityMappingKind.Tph);
        meta.PhysicalTables.Should().ContainSingle();
        meta.PhysicalTables[0].TableName.Should().Be("tph_sub_only");

        meta.TphFilter.Should().NotBeNull();
        meta.TphFilter!.DiscriminatorColumn.ColumnName.Should().Be("Discriminator");
        meta.TphFilter.MatchesAllRows.Should().BeFalse();
        meta.TphFilter.IncludedDiscriminatorValues.Should().BeEquivalentTo([2, 3]);
    }

    [Fact]
    public void Tph_dual_marked_isolates_nearest_retain_owner_and_handles_abstract_base_with_zero_owned_subtypes()
    {
        using var context = CreateContext<TphDualContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var baseMeta = registry.Entities.Single(e => e.EntityType == typeof(TphDualBase));
        baseMeta.TphFilter.Should().NotBeNull();
        baseMeta.TphFilter!.MatchesAllRows.Should().BeFalse();
        baseMeta.TphFilter.IncludedDiscriminatorValues.Should().Equal("base", "unmarked_leaf");

        var markedMeta = registry.Entities.Single(e => e.EntityType == typeof(TphDualMarkedMid));
        markedMeta.TphFilter.Should().NotBeNull();
        markedMeta.TphFilter!.MatchesAllRows.Should().BeFalse();
        markedMeta
            .TphFilter.IncludedDiscriminatorValues.Should()
            .Equal("marked_mid", "deep_under_marked");

        using var allMarkedContext = CreateContext<TphAbstractAllMarkedContext>();
        var allMarkedRegistry = EfRetentionRegistry.Build(
            allMarkedContext.Model,
            SingleTenantOptions()
        );
        var abstractBase = allMarkedRegistry.Entities.Single(e =>
            e.EntityType == typeof(TphAbstractAllMarkedBase)
        );
        abstractBase.TphFilter.Should().NotBeNull();
        abstractBase.TphFilter!.MatchesAllRows.Should().BeFalse();
        abstractBase.TphFilter.IncludedDiscriminatorValues.Should().BeEmpty();
    }

    [Fact]
    public void Tph_with_has_no_discriminator_leaves_tph_filter_null()
    {
        using var context = CreateContext<TphNoDiscriminatorContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(TphNoDiscChild));
        meta.MappingKind.Should().Be(EntityMappingKind.Tph);
        meta.PhysicalTables.Should().ContainSingle();
        meta.PhysicalTables[0].TableName.Should().Be("tph_no_disc");
        meta.TphFilter.Should().BeNull();
    }

    [Fact]
    public void Tph_unmapped_abstract_base_with_has_no_discriminator_discovers_owned_concrete_table_and_handles_dual_marked_empty_base()
    {
        using var ownedContext = CreateContext<TphNoDiscAbstractBaseOwnedContext>();
        var ownedRegistry = EfRetentionRegistry.Build(
            ownedContext.Model,
            MultiTenantOptions("TenantId")
        );

        var ownedBase = ownedRegistry.Entities.Single(e =>
            e.EntityType == typeof(TphNoDiscOwnedBase)
        );
        ownedBase.MappingKind.Should().Be(EntityMappingKind.Tph);
        ownedBase.TphFilter.Should().BeNull();
        ownedBase.Schema.Should().Be("public");
        ownedBase.TableName.Should().Be("tph_no_disc_base_owned");
        ownedBase.PhysicalTables.Should().ContainSingle();
        ownedBase.PhysicalTables[0].Schema.Should().Be("public");
        ownedBase.PhysicalTables[0].TableName.Should().Be("tph_no_disc_base_owned");
        ownedBase
            .PhysicalTables[0]
            .PrimaryKeyColumns.Select(c => c.ColumnName)
            .Should()
            .Equal("Id");
        ownedBase.PhysicalTables[0].AnchorColumn!.ColumnName.Should().Be("created_at");
        ownedBase.PhysicalTables[0].TenantColumn!.ColumnName.Should().Be("tenant_key");

        using var dualContext = CreateContext<TphNoDiscDualMarkedContext>();
        var dualRegistry = EfRetentionRegistry.Build(dualContext.Model, SingleTenantOptions());

        var dualBase = dualRegistry.Entities.Single(e => e.EntityType == typeof(TphNoDiscDualBase));
        dualBase.MappingKind.Should().Be(EntityMappingKind.Tph);
        dualBase.TphFilter.Should().BeNull();
        dualBase.TableName.Should().BeNull();
        dualBase.Schema.Should().BeNull();
        dualBase.PhysicalTables.Should().BeEmpty();

        var dualChild = dualRegistry.Entities.Single(e =>
            e.EntityType == typeof(TphNoDiscDualChild)
        );
        dualChild.MappingKind.Should().Be(EntityMappingKind.Tph);
        dualChild.TphFilter.Should().BeNull();
        dualChild.PhysicalTables.Should().ContainSingle();
        dualChild.PhysicalTables[0].TableName.Should().Be("tph_no_disc_dual");
    }

    [Fact]
    public void Tpt_base_collects_leaf_to_root_descendants_links_and_physical_tables()
    {
        using var context = CreateContext<TptBaseHierarchyContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(TptDocBase));
        meta.MappingKind.Should().Be(EntityMappingKind.Tpt);
        meta.TphFilter.Should().BeNull();
        meta.TptHierarchy.Should().NotBeNull();

        var hierarchy = meta.TptHierarchy!;
        hierarchy.AncestorTables.Should().BeEmpty();
        hierarchy.AnchorTableIndex.Should().Be(-1);
        hierarchy.TenantTableIndex.Should().BeNull();
        hierarchy.ExcludedSubtypeTables.Should().BeEmpty();

        // Leaf-to-root: depth 2 before depth 1, then ordinal (Schema, TableName)
        hierarchy
            .OwnedDescendantTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_doc_credit_notes", "TptDocMemo", "tpt_doc_invoices");

        hierarchy
            .InheritanceLinks.Should()
            .BeEquivalentTo(
                [
                    new TptInheritanceLink(
                        "public",
                        "TptDocMemo",
                        ["Id"],
                        "public",
                        "tpt_doc_base",
                        ["Id"]
                    ),
                    new TptInheritanceLink(
                        "public",
                        "tpt_doc_credit_notes",
                        ["Id"],
                        "public",
                        "tpt_doc_invoices",
                        ["Id"]
                    ),
                    new TptInheritanceLink(
                        "public",
                        "tpt_doc_invoices",
                        ["Id"],
                        "public",
                        "tpt_doc_base",
                        ["Id"]
                    ),
                ],
                o => o.WithStrictOrdering()
            );

        meta.PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("TptDocMemo", "tpt_doc_base", "tpt_doc_credit_notes", "tpt_doc_invoices");
    }

    [Fact]
    public void Tpt_subtype_resolves_anchor_and_tenant_columns_on_ancestor_tables()
    {
        using var context = CreateContext<TptSubtypeAncestorContext>();
        var registry = EfRetentionRegistry.Build(context.Model, MultiTenantOptions("TenantId"));

        var meta = registry.Entities.Single(e => e.EntityType == typeof(TptOakTree));
        meta.MappingKind.Should().Be(EntityMappingKind.Tpt);
        meta.AnchorColumn.ColumnName.Should().Be("planted_at");
        meta.TenantColumn.Should().NotBeNull();
        meta.TenantColumn!.ColumnName.Should().Be("org_tenant_id");

        var hierarchy = meta.TptHierarchy!;
        // Child-to-root order: TptTreeBase (index 0) -> TptPlantBase (index 1)
        hierarchy
            .AncestorTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_trees", "tpt_plants");
        hierarchy.AnchorTableIndex.Should().Be(1);
        hierarchy.TenantTableIndex.Should().Be(0);

        hierarchy.AncestorTables[0].AnchorColumn.Should().BeNull();
        hierarchy.AncestorTables[0].TenantColumn!.ColumnName.Should().Be("org_tenant_id");
        hierarchy.AncestorTables[1].AnchorColumn!.ColumnName.Should().Be("planted_at");
        hierarchy.AncestorTables[1].TenantColumn.Should().BeNull();

        hierarchy.OwnedDescendantTables.Should().BeEmpty();
        hierarchy.ExcludedSubtypeTables.Should().BeEmpty();

        // Full hierarchy inheritance links include sibling default-named TptMoss too.
        hierarchy
            .InheritanceLinks.Select(l => (l.ChildTable, l.ParentTable))
            .Should()
            .Equal(
                ("TptMoss", "tpt_plants"),
                ("tpt_oak_trees", "tpt_trees"),
                ("tpt_trees", "tpt_plants")
            );

        meta.PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_oak_trees", "tpt_plants", "tpt_trees");
    }

    [Fact]
    public void Tpt_dual_marked_separates_owned_descendants_and_nearest_excluded_subtypes()
    {
        using var context = CreateContext<TptDualContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var baseMeta = registry.Entities.Single(e => e.EntityType == typeof(TptPersonBase));
        var baseHierarchy = baseMeta.TptHierarchy!;
        // TptCustomer (default table name) is owned by base; TptEmployee is excluded;
        // TptExecutive (marked child of TptEmployee) is not duplicated into base's
        // ExcludedSubtypeTables.
        baseHierarchy
            .OwnedDescendantTables.Select(t => t.TableName)
            .Should()
            .Equal("TptCustomer");
        baseHierarchy
            .ExcludedSubtypeTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_employees");
        baseMeta
            .PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("TptCustomer", "tpt_people");

        var empMeta = registry.Entities.Single(e => e.EntityType == typeof(TptEmployee));
        var empHierarchy = empMeta.TptHierarchy!;
        empHierarchy.AncestorTables.Select(t => t.TableName).Should().Equal("tpt_people");
        empHierarchy.OwnedDescendantTables.Should().BeEmpty();
        empHierarchy
            .ExcludedSubtypeTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_executives");
        empMeta
            .PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_employees", "tpt_people");

        var execMeta = registry.Entities.Single(e => e.EntityType == typeof(TptExecutive));
        var execHierarchy = execMeta.TptHierarchy!;
        execHierarchy
            .AncestorTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_employees", "tpt_people");
        execHierarchy.OwnedDescendantTables.Should().BeEmpty();
        execHierarchy.ExcludedSubtypeTables.Should().BeEmpty();
        execMeta
            .PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("tpt_employees", "tpt_executives", "tpt_people");
    }

    [Fact]
    public void Tpc_discovers_concrete_tables_for_abstract_base_concrete_base_leaf_and_dual_marked()
    {
        using var abstractCtx = CreateContext<TpcAbstractBaseContext>();
        var abstractRegistry = EfRetentionRegistry.Build(
            abstractCtx.Model,
            MultiTenantOptions("TenantId")
        );

        var abstractMeta = abstractRegistry.Entities.Single(e =>
            e.EntityType == typeof(TpcAbstractEvent)
        );
        abstractMeta.MappingKind.Should().Be(EntityMappingKind.Tpc);
        abstractMeta.TableName.Should().BeNull();
        abstractMeta.Schema.Should().BeNull();
        abstractMeta.TphFilter.Should().BeNull();
        abstractMeta.TptHierarchy.Should().BeNull();
        abstractMeta
            .PhysicalTables.Select(t =>
                (t.Schema, t.TableName, t.AnchorColumn!.ColumnName, t.TenantColumn!.ColumnName)
            )
            .Should()
            .Equal(
                ("public", "tpc_audit_events", "occurred_at", "tenant_key"),
                ("public", "tpc_login_events", "OccurredAt", "TenantId")
            );

        using var concreteAndDualCtx = CreateContext<TpcConcreteAndDualContext>();
        var concreteRegistry = EfRetentionRegistry.Build(
            concreteAndDualCtx.Model,
            SingleTenantOptions()
        );

        var baseMeta = concreteRegistry.Entities.Single(e =>
            e.EntityType == typeof(TpcConcreteBase)
        );
        // Owns itself + unannotated derived concrete subtype, excludes dual-marked leaf.
        baseMeta
            .PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("tpc_concrete_base", "tpc_unmarked_derived");

        var leafMeta = concreteRegistry.Entities.Single(e => e.EntityType == typeof(TpcMarkedLeaf));
        leafMeta.PhysicalTables.Select(t => t.TableName).Should().Equal("tpc_marked_leaf");

        using var leafOnlyCtx = CreateContext<TpcLeafOnlyContext>();
        var leafOnlyRegistry = EfRetentionRegistry.Build(leafOnlyCtx.Model, SingleTenantOptions());
        var singleLeaf = leafOnlyRegistry.Entities.Single(e =>
            e.EntityType == typeof(TpcSingleLeaf)
        );
        singleLeaf.MappingKind.Should().Be(EntityMappingKind.Tpc);
        singleLeaf.PhysicalTables.Select(t => t.TableName).Should().Equal("tpc_single_leaf");
    }

    [Fact]
    public void Table_splitting_populates_single_physical_table_with_no_inheritance_metadata()
    {
        using var context = CreateContext<TableSplittingContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(SplitOrder));
        meta.MappingKind.Should().Be(EntityMappingKind.Plain);
        meta.TphFilter.Should().BeNull();
        meta.TptHierarchy.Should().BeNull();
        meta.PhysicalTables.Should().ContainSingle();
        meta.PhysicalTables[0].Schema.Should().Be("public");
        meta.PhysicalTables[0].TableName.Should().Be("split_orders");
        meta.PhysicalTables[0].PrimaryKeyColumns.Select(c => c.ColumnName).Should().Equal("Id");
        meta.PhysicalTables[0].AnchorColumn!.ColumnName.Should().Be("OrderedAt");
        meta.PhysicalTables[0].TenantColumn.Should().BeNull();
        meta.PhysicalTables[0].ConcreteClrType.Should().Be<SplitOrder>();
        meta.PhysicalTables[0].MappedProperties.Should().ContainKey("OrderedAt");
    }

    [Fact]
    public void Mapped_properties_collect_custom_column_names_value_converters_and_shadow_properties()
    {
        using var context = CreateContext<MappedAndAnonymisedContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(AnonymisedCustomer));
        meta.MappingKind.Should().Be(EntityMappingKind.Plain);
        meta.PhysicalTables.Should().ContainSingle();
        meta.PhysicalTables[0].ConcreteClrType.Should().Be<AnonymisedCustomer>();
        meta.PhysicalTables[0].MappedProperties.Should().NotBeNull();
        meta.PhysicalTables[0].MappedProperties!["Email"].ColumnName.Should().Be("email_address");
        meta.PhysicalTables[0].MappedProperties!["IsDeleted"].ValueConverter.Should().NotBeNull();
        meta.PhysicalTables[0]
            .MappedProperties!["IsDeleted"]
            .ValueConverter!.ProviderClrType.Should()
            .Be<int>();

        meta.MappedProperties.Should().ContainKey("Email");
        var email = meta.MappedProperties["Email"];
        email.PropertyName.Should().Be("Email");
        email.TableSchema.Should().Be("public");
        email.TableName.Should().Be("anonymised_customers");
        email.Column.ColumnName.Should().Be("email_address");
        email.Column.ClrType.Should().Be<string>();

        var isDeleted = meta.MappedProperties["IsDeleted"];
        isDeleted.Column.ColumnName.Should().Be("is_deleted_flag");
        isDeleted.Column.ClrType.Should().Be<bool>();
        isDeleted.Column.ValueConverter.Should().NotBeNull();
        isDeleted.Column.ValueConverter!.ProviderClrType.Should().Be<int>();

        meta.MappedProperties.Should().ContainKey("ShadowMarker");
        meta.MappedProperties["ShadowMarker"].Column.ColumnName.Should().Be("shadow_marker");
    }

    [Fact]
    public void Anonymisation_metadata_discovers_built_in_factory_and_inherited_anonymised_at_in_ordinal_order()
    {
        using var context = CreateContext<MappedAndAnonymisedContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var meta = registry.Entities.Single(e => e.EntityType == typeof(AnonymisedCustomer));
        meta.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");

        meta.AnonymiseMembers.Select(m => m.PropertyName)
            .Should()
            .Equal("DisplayName", "Email", "Notes", "PhoneNumber");

        var displayName = meta.AnonymiseMembers[0];
        displayName.Kind.Should().Be(AnonymiseMemberKind.BuiltIn);
        displayName.Method.Should().Be(AnonymiseMethod.FixedLiteral);
        displayName.Literal.Should().Be("[redacted]");
        displayName.FactoryType.Should().BeNull();
        displayName.TableSchema.Should().Be("public");
        displayName.TableName.Should().Be("anonymised_customers");

        var email = meta.AnonymiseMembers[1];
        email.Kind.Should().Be(AnonymiseMemberKind.Factory);
        email.Method.Should().BeNull();
        email.Literal.Should().BeNull();
        email.FactoryType.Should().Be<FakeEmailFactory>();
        email.Column.ColumnName.Should().Be("email_address");

        var notes = meta.AnonymiseMembers[2];
        notes.Kind.Should().Be(AnonymiseMemberKind.BuiltIn);
        notes.Method.Should().Be(AnonymiseMethod.Null);
        notes.Literal.Should().BeNull();
        notes.FactoryType.Should().BeNull();

        var phone = meta.AnonymiseMembers[3];
        phone.Kind.Should().Be(AnonymiseMemberKind.BuiltIn);
        phone.Method.Should().Be(AnonymiseMethod.EmptyString);
        phone.Literal.Should().BeNull();
        phone.FactoryType.Should().BeNull();

        var overridden = registry.Entities.Single(e =>
            e.EntityType == typeof(OverriddenAnonymisedChild)
        );
        overridden.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        overridden.AnonymiseMembers.Should().BeEmpty();
    }

    [Fact]
    public void Unmapped_abstract_tph_and_tpc_bases_with_empty_physical_tables_still_populate_mapped_properties()
    {
        using var tphDualContext = CreateContext<TphNoDiscDualMarkedContext>();
        var tphDualRegistry = EfRetentionRegistry.Build(
            tphDualContext.Model,
            SingleTenantOptions()
        );
        var tphDualBase = tphDualRegistry.Entities.Single(e =>
            e.EntityType == typeof(TphNoDiscDualBase)
        );
        tphDualBase.PhysicalTables.Should().BeEmpty();
        tphDualBase.TableName.Should().BeNull();
        tphDualBase.Schema.Should().BeNull();
        tphDualBase.MappedProperties.Should().ContainKeys("Id", "CreatedAt");
        tphDualBase.MappedProperties["CreatedAt"].TableSchema.Should().BeNull();
        tphDualBase.MappedProperties["CreatedAt"].TableName.Should().BeNull();

        using var tphOwnedContext = CreateContext<TphNoDiscAbstractBaseOwnedContext>();
        var tphOwnedRegistry = EfRetentionRegistry.Build(
            tphOwnedContext.Model,
            MultiTenantOptions("TenantId")
        );
        var tphOwnedBase = tphOwnedRegistry.Entities.Single(e =>
            e.EntityType == typeof(TphNoDiscOwnedBase)
        );
        tphOwnedBase.PhysicalTables.Should().ContainSingle();
        tphOwnedBase.PhysicalTables[0].ConcreteClrType.Should().Be<TphNoDiscOwnedChild>();
        tphOwnedBase.MappedProperties["CreatedAt"].Column.ColumnName.Should().Be("created_at");
        tphOwnedBase.MappedProperties["TenantId"].Column.ColumnName.Should().Be("tenant_key");
        tphOwnedBase.MappedProperties["CreatedAt"].TableName.Should().Be("tph_no_disc_base_owned");

        using var tpcAllMarkedContext = CreateContext<TpcAbstractAllMarkedContext>();
        var tpcAllMarkedRegistry = EfRetentionRegistry.Build(
            tpcAllMarkedContext.Model,
            SingleTenantOptions()
        );
        var tpcBase = tpcAllMarkedRegistry.Entities.Single(e =>
            e.EntityType == typeof(TpcAllMarkedAbstractBase)
        );
        tpcBase.MappingKind.Should().Be(EntityMappingKind.Tpc);
        tpcBase.PhysicalTables.Should().BeEmpty();
        tpcBase.TableName.Should().BeNull();
        tpcBase.Schema.Should().BeNull();
        tpcBase.MappedProperties.Should().ContainKeys("Id", "CreatedAt", "Secret");
        tpcBase.MappedProperties["Secret"].TableSchema.Should().BeNull();
        tpcBase.MappedProperties["Secret"].TableName.Should().BeNull();
        tpcBase.AnonymiseMembers.Should().ContainSingle(m => m.PropertyName == "Secret");
        tpcBase.AnonymiseMembers[0].TableName.Should().BeNull();
    }

    [Fact]
    public void Tpt_and_tpc_populate_per_table_mapped_properties_and_concrete_clr_types()
    {
        using var tptContext = CreateContext<TptSubtypeAncestorContext>();
        var tptRegistry = EfRetentionRegistry.Build(
            tptContext.Model,
            MultiTenantOptions("TenantId")
        );
        var oak = tptRegistry.Entities.Single(e => e.EntityType == typeof(TptOakTree));

        oak.MappedProperties["PlantedAt"].TableName.Should().Be("tpt_plants");
        oak.MappedProperties["PlantedAt"].Column.ColumnName.Should().Be("planted_at");
        oak.MappedProperties["TenantId"].TableName.Should().Be("tpt_trees");
        oak.MappedProperties["TenantId"].Column.ColumnName.Should().Be("org_tenant_id");
        oak.MappedProperties["Rings"].TableName.Should().Be("tpt_oak_trees");
        oak.MappedProperties["Rings"].Column.ColumnName.Should().Be("Rings");

        var oakTable = oak.PhysicalTables.Single(t => t.TableName == "tpt_oak_trees");
        oakTable.ConcreteClrType.Should().Be<TptOakTree>();
        oakTable.MappedProperties!.Keys.Should().BeEquivalentTo(["Id", "Rings"]);

        var treeTable = oak.PhysicalTables.Single(t => t.TableName == "tpt_trees");
        treeTable.ConcreteClrType.Should().Be<TptTreeBase>();
        treeTable.MappedProperties!.Keys.Should().BeEquivalentTo(["Id", "TenantId"]);
        treeTable.MappedProperties["TenantId"].ColumnName.Should().Be("org_tenant_id");

        var plantTable = oak.PhysicalTables.Single(t => t.TableName == "tpt_plants");
        plantTable.ConcreteClrType.Should().Be<TptPlantBase>();
        plantTable.MappedProperties!.Keys.Should().BeEquivalentTo(["Id", "PlantedAt"]);
        plantTable.MappedProperties["PlantedAt"].ColumnName.Should().Be("planted_at");

        using var tpcContext = CreateContext<TpcAbstractBaseContext>();
        var tpcRegistry = EfRetentionRegistry.Build(
            tpcContext.Model,
            MultiTenantOptions("TenantId")
        );
        var tpcMeta = tpcRegistry.Entities.Single(e => e.EntityType == typeof(TpcAbstractEvent));

        var auditTable = tpcMeta.PhysicalTables.Single(t => t.TableName == "tpc_audit_events");
        auditTable.ConcreteClrType.Should().Be<TpcAuditEvent>();
        auditTable.MappedProperties!["OccurredAt"].ColumnName.Should().Be("occurred_at");
        auditTable.MappedProperties["TenantId"].ColumnName.Should().Be("tenant_key");

        var loginTable = tpcMeta.PhysicalTables.Single(t => t.TableName == "tpc_login_events");
        loginTable.ConcreteClrType.Should().Be<TpcLoginEvent>();
        loginTable.MappedProperties!["OccurredAt"].ColumnName.Should().Be("OccurredAt");
        loginTable.MappedProperties["TenantId"].ColumnName.Should().Be("TenantId");

        // Entity-level MappedProperties resolves against the first concrete table.
        tpcMeta.MappedProperties["OccurredAt"].TableName.Should().Be("tpc_audit_events");
        tpcMeta.MappedProperties["OccurredAt"].Column.ColumnName.Should().Be("occurred_at");
    }

    [Fact]
    public void Erasure_subject_columns_collect_plain_multiple_custom_column_value_converter_and_inherited_attributes_in_ordinal_order()
    {
        using var context = CreateContext<ErasureSubjectPlainAndInheritedContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var plain = registry.Entities.Single(e => e.EntityType == typeof(PlainErasureSubjectRow));
        plain
            .ErasureSubjectColumns.Select(c => c.PropertyName)
            .Should()
            .Equal("AccountId", "OrgId", "SecondaryUserId", "UserId");

        var account = plain.ErasureSubjectColumns[0];
        account.Kind.Should().Be("account");
        account.TableSchema.Should().Be("public");
        account.TableName.Should().Be("erasure_plain_rows");
        account.Column.ColumnName.Should().Be("AccountId");
        account.Column.ClrType.Should().Be<int>();
        account.Column.ValueConverter.Should().BeNull();

        var org = plain.ErasureSubjectColumns[1];
        org.Kind.Should().Be("org");
        org.TableSchema.Should().Be("public");
        org.TableName.Should().Be("erasure_plain_rows");
        org.Column.ColumnName.Should().Be("org_ref");

        var secondary = plain.ErasureSubjectColumns[2];
        secondary.Kind.Should().Be("user");
        secondary.Column.ColumnName.Should().Be("SecondaryUserId");

        var user = plain.ErasureSubjectColumns[3];
        user.Kind.Should().Be("user");
        user.TableSchema.Should().Be("public");
        user.TableName.Should().Be("erasure_plain_rows");
        user.Column.ColumnName.Should().Be("user_subject_key");
        user.Column.ClrType.Should().Be<Guid>();
        user.Column.ValueConverter.Should().NotBeNull();
        user.Column.ValueConverter!.ProviderClrType.Should().Be<string>();

        var overridden = registry.Entities.Single(e =>
            e.EntityType == typeof(OverriddenErasureSubjectChild)
        );
        overridden.ErasureSubjectColumns.Should().ContainSingle();
        overridden.ErasureSubjectColumns[0].PropertyName.Should().Be("OrgId");
        overridden.ErasureSubjectColumns[0].Kind.Should().Be("org");
        overridden.ErasureSubjectColumns[0].TableName.Should().Be("erasure_overridden_children");

        var unmarked = registry.Entities.Single(e => e.EntityType == typeof(NoErasureSubjectRow));
        unmarked.ErasureSubjectColumns.Should().BeEmpty();
    }

    [Fact]
    public void Erasure_subject_columns_resolve_table_and_column_metadata_across_tph_tpt_and_tpc()
    {
        using var tphContext = CreateContext<ErasureSubjectTphContext>();
        var tphRegistry = EfRetentionRegistry.Build(tphContext.Model, SingleTenantOptions());

        var tphBase = tphRegistry.Entities.Single(e => e.EntityType == typeof(ErasureTphBase));
        tphBase.MappingKind.Should().Be(EntityMappingKind.Tph);
        tphBase.ErasureSubjectColumns.Should().ContainSingle();
        tphBase.ErasureSubjectColumns[0].Kind.Should().Be("user");
        tphBase.ErasureSubjectColumns[0].PropertyName.Should().Be("OwnerId");
        tphBase.ErasureSubjectColumns[0].TableSchema.Should().Be("public");
        tphBase.ErasureSubjectColumns[0].TableName.Should().Be("erasure_tph_items");
        tphBase.ErasureSubjectColumns[0].Column.ColumnName.Should().Be("owner_subject_id");

        var tphDerived = tphRegistry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTphDerived)
        );
        tphDerived
            .ErasureSubjectColumns.Select(c => (c.PropertyName, c.Kind, c.Column.ColumnName))
            .Should()
            .Equal(
                ("AgentId", "agent", "agent_subject_id"),
                ("OwnerId", "user", "owner_subject_id")
            );

        using var tptContext = CreateContext<ErasureSubjectTptContext>();
        var tptRegistry = EfRetentionRegistry.Build(tptContext.Model, SingleTenantOptions());

        var tptSub = tptRegistry.Entities.Single(e => e.EntityType == typeof(ErasureTptSubtype));
        tptSub.MappingKind.Should().Be(EntityMappingKind.Tpt);
        tptSub
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("BaseSubjectId", "user", "public", "erasure_tpt_base", "base_subject_id"),
                ("SubSubjectId", "user", "public", "erasure_tpt_sub", "sub_subject_id")
            );

        using var tpcContext = CreateContext<ErasureSubjectTpcContext>();
        var tpcRegistry = EfRetentionRegistry.Build(tpcContext.Model, SingleTenantOptions());

        var tpcBase = tpcRegistry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTpcAbstractBase)
        );
        tpcBase.MappingKind.Should().Be(EntityMappingKind.Tpc);
        tpcBase
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("SubjectId", "user", "public", "erasure_tpc_alpha", "alpha_subject_id"),
                ("SubjectId", "user", "public", "erasure_tpc_beta", "SubjectId")
            );

        var tpcTableA = tpcBase.PhysicalTables.Single(t => t.TableName == "erasure_tpc_alpha");
        tpcTableA.MappedProperties!["SubjectId"].ColumnName.Should().Be("alpha_subject_id");

        var tpcTableB = tpcBase.PhysicalTables.Single(t => t.TableName == "erasure_tpc_beta");
        tpcTableB.MappedProperties!["SubjectId"].ColumnName.Should().Be("SubjectId");
    }

    [Fact]
    public void Erasure_subject_columns_discover_unmarked_derived_subtypes_in_tph_and_deduplicate_shared_columns()
    {
        using var context = CreateContext<ErasureSubjectTphUnmarkedSubtypeContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var baseMeta = registry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTphUnmarkedBase)
        );
        baseMeta.MappingKind.Should().Be(EntityMappingKind.Tph);
        baseMeta
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("AlphaSharedUserId", "user", "public", "erasure_tph_unmarked", "shared_user_id"),
                ("ChildSubjectId", "user", "public", "erasure_tph_unmarked", "child_subject_id")
            );

        var markedSibling = registry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTphMarkedSibling)
        );
        markedSibling
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("SiblingAdminId", "admin", "public", "erasure_tph_unmarked", "sibling_admin_id")
            );
    }

    [Fact]
    public void Erasure_subject_columns_discover_unmarked_derived_subtypes_in_tpt_and_exclude_marked_siblings()
    {
        using var context = CreateContext<ErasureSubjectTptUnmarkedSubtypeContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var baseMeta = registry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTptUnmarkedBase)
        );
        baseMeta.MappingKind.Should().Be(EntityMappingKind.Tpt);
        baseMeta
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("BaseOrgId", "org", "public", "erasure_tpt_unmarked_base", "base_org_id"),
                ("ChildUserId", "user", "public", "erasure_tpt_unmarked_child", "child_user_id"),
                (
                    "GrandchildAgentId",
                    "agent",
                    "public",
                    "erasure_tpt_unmarked_grandchild",
                    "grandchild_agent_id"
                )
            );

        var markedSibling = registry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTptMarkedSibling)
        );
        markedSibling
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("BaseOrgId", "org", "public", "erasure_tpt_unmarked_base", "base_org_id"),
                (
                    "SiblingBillingId",
                    "billing",
                    "public",
                    "erasure_tpt_marked_sibling",
                    "sibling_billing_id"
                )
            );
    }

    [Fact]
    public void Erasure_subject_columns_discover_unmarked_derived_subtype_only_in_tpc_and_skip_unannotated_concrete_tables()
    {
        using var context = CreateContext<ErasureSubjectTpcSingleSubtypeContext>();
        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());

        var baseMeta = registry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTpcSingleSubtypeBase)
        );
        baseMeta.MappingKind.Should().Be(EntityMappingKind.Tpc);
        baseMeta
            .PhysicalTables.Select(t => t.TableName)
            .Should()
            .Equal("erasure_tpc_with_subject", "erasure_tpc_without_subject");
        baseMeta
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("SubtypeUserId", "user", "public", "erasure_tpc_with_subject", "subtype_user_id")
            );

        var markedSibling = registry.Entities.Single(e =>
            e.EntityType == typeof(ErasureTpcMarkedSibling)
        );
        markedSibling
            .ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("MarkedUserId", "user", "public", "erasure_tpc_marked_sibling", "marked_user_id")
            );
    }

    [Fact]
    public void HasRetainedTenantlessEntities_detects_retained_tenantless_entities_and_ignores_others()
    {
        using var withTenantless = CreateContext<TenantlessDetectionWithContext>();
        EfRetentionRegistry.HasRetainedTenantlessEntities(withTenantless.Model).Should().BeTrue();

        using var withoutTenantless = CreateContext<TenantlessDetectionWithoutContext>();
        EfRetentionRegistry
            .HasRetainedTenantlessEntities(withoutTenantless.Model)
            .Should()
            .BeFalse();
    }

    private sealed class TenantlessDetectionWithContext(
        DbContextOptions<TenantlessDetectionWithContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<RetainedTenantlessProbe>();
        }
    }

    private sealed class TenantlessDetectionWithoutContext(
        DbContextOptions<TenantlessDetectionWithoutContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<UnretainedTenantlessProbe>();
            modelBuilder.Entity<RetainedTenantedProbe>();
        }
    }

    [Retain("probe", "CreatedAt")]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000001")]
    [RetentionTenantless]
    private sealed class RetainedTenantlessProbe
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionTenantless]
    private sealed class UnretainedTenantlessProbe
    {
        public int Id { get; set; }
    }

    [Retain("probe-tenanted", "CreatedAt")]
    [RetentionEntityId("f1000000-0000-0000-0000-000000000002")]
    private sealed class RetainedTenantedProbe
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private static TContext CreateContext<TContext>()
        where TContext : DbContext
    {
        var options = new DbContextOptionsBuilder<TContext>()
            .UseNpgsql(DummyConnectionString)
            .Options;
        return (TContext)Activator.CreateInstance(typeof(TContext), options)!;
    }

    private static CohortOptions SingleTenantOptions() =>
        new CohortOptionsBuilder().SingleTenant().Build();

    private static CohortOptions MultiTenantOptions(string tenantProperty) =>
        new CohortOptionsBuilder().MultiTenant(tenantProperty).Build();

    // --- TPH base-only ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000001")]
    [Retain("tph-base", nameof(CreatedAt))]
    private class TphBaseOnlyRoot
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TphBaseOnlyChildA : TphBaseOnlyRoot;

    private sealed class TphBaseOnlyChildB : TphBaseOnlyRoot;

    private sealed class TphBaseOnlyContext(DbContextOptions<TphBaseOnlyContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphBaseOnlyRoot>(e =>
            {
                e.ToTable("tph_base_only");
                e.HasDiscriminator<string>("kind")
                    .HasValue<TphBaseOnlyRoot>("root")
                    .HasValue<TphBaseOnlyChildA>("child_a")
                    .HasValue<TphBaseOnlyChildB>("child_b");
            });
        }
    }

    // --- TPH subtype-only (int discriminator) ---
    private class TphSubOnlyRoot
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000002")]
    [Retain("tph-sub", nameof(CreatedAt))]
    private class TphSubOnlyChild : TphSubOnlyRoot;

    private sealed class TphSubOnlyGrandchild : TphSubOnlyChild;

    private sealed class TphSubtypeOnlyContext(DbContextOptions<TphSubtypeOnlyContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphSubOnlyRoot>(e =>
            {
                e.ToTable("tph_sub_only");
                e.HasDiscriminator<int>("Discriminator")
                    .HasValue<TphSubOnlyRoot>(1)
                    .HasValue<TphSubOnlyChild>(2)
                    .HasValue<TphSubOnlyGrandchild>(3);
            });
        }
    }

    // --- TPH dual-marked ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000003")]
    [Retain("tph-dual-base", nameof(CreatedAt))]
    private class TphDualBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TphDualUnmarkedLeaf : TphDualBase;

    [RetentionEntityId("b1000000-0000-0000-0000-000000000004")]
    [Retain("tph-dual-mid", nameof(CreatedAt))]
    private class TphDualMarkedMid : TphDualBase;

    private sealed class TphDualDeepUnderMarked : TphDualMarkedMid;

    private sealed class TphDualContext(DbContextOptions<TphDualContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphDualBase>(e =>
            {
                e.ToTable("tph_dual");
                e.HasDiscriminator<string>("disc")
                    .HasValue<TphDualBase>("base")
                    .HasValue<TphDualUnmarkedLeaf>("unmarked_leaf")
                    .HasValue<TphDualMarkedMid>("marked_mid")
                    .HasValue<TphDualDeepUnderMarked>("deep_under_marked");
            });
        }
    }

    // --- TPH abstract base where every concrete subtype declares its own [Retain] ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000005")]
    [Retain("tph-abs-base", nameof(CreatedAt))]
    private abstract class TphAbstractAllMarkedBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000006")]
    [Retain("tph-abs-child", nameof(CreatedAt))]
    private sealed class TphAbstractAllMarkedChild : TphAbstractAllMarkedBase;

    private sealed class TphAbstractAllMarkedContext(
        DbContextOptions<TphAbstractAllMarkedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphAbstractAllMarkedBase>(e =>
            {
                e.ToTable("tph_abs_all_marked");
                e.HasDiscriminator<string>("disc").HasValue<TphAbstractAllMarkedChild>("child");
            });
        }
    }

    // --- TPH with HasNoDiscriminator() (unmapped abstract base + single concrete subtype) ---
    private abstract class TphNoDiscBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000007")]
    [Retain("tph-no-disc", nameof(CreatedAt))]
    private sealed class TphNoDiscChild : TphNoDiscBase;

    private sealed class TphNoDiscriminatorContext(
        DbContextOptions<TphNoDiscriminatorContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphNoDiscChild>(e => e.ToTable("tph_no_disc"));
            modelBuilder.Entity<TphNoDiscBase>(e =>
            {
                e.ToTable((string?)null);
                e.HasNoDiscriminator();
            });
        }
    }

    // --- TPH with HasNoDiscriminator() and [Retain] on unmapped abstract base ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000018")]
    [Retain("tph-no-disc-base", nameof(CreatedAt))]
    private abstract class TphNoDiscOwnedBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
        public string TenantId { get; set; } = string.Empty;
    }

    private sealed class TphNoDiscOwnedChild : TphNoDiscOwnedBase;

    private sealed class TphNoDiscAbstractBaseOwnedContext(
        DbContextOptions<TphNoDiscAbstractBaseOwnedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphNoDiscOwnedChild>(e =>
            {
                e.ToTable("tph_no_disc_base_owned");
                e.Property(x => x.CreatedAt).HasColumnName("created_at");
                e.Property(x => x.TenantId).HasColumnName("tenant_key");
            });
            modelBuilder.Entity<TphNoDiscOwnedBase>(e =>
            {
                e.ToTable((string?)null);
                e.HasNoDiscriminator();
            });
        }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000019")]
    [Retain("tph-no-disc-dual-base", nameof(CreatedAt))]
    private abstract class TphNoDiscDualBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000020")]
    [Retain("tph-no-disc-dual-child", nameof(CreatedAt))]
    private sealed class TphNoDiscDualChild : TphNoDiscDualBase;

    private sealed class TphNoDiscDualMarkedContext(
        DbContextOptions<TphNoDiscDualMarkedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TphNoDiscDualChild>(e => e.ToTable("tph_no_disc_dual"));
            modelBuilder.Entity<TphNoDiscDualBase>(e =>
            {
                e.ToTable((string?)null);
                e.HasNoDiscriminator();
            });
        }
    }

    // --- TPT base hierarchy (3-level + default-named subtype) ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000008")]
    [Retain("tpt-doc", nameof(CreatedAt))]
    private abstract class TptDocBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private class TptDocInvoice : TptDocBase
    {
        public string Number { get; set; } = string.Empty;
    }

    private sealed class TptDocCreditNote : TptDocInvoice
    {
        public string Reason { get; set; } = string.Empty;
    }

    private sealed class TptDocMemo : TptDocBase
    {
        public string Body { get; set; } = string.Empty;
    }

    private sealed class TptBaseHierarchyContext(DbContextOptions<TptBaseHierarchyContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TptDocBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("tpt_doc_base");
            });
            modelBuilder.Entity<TptDocInvoice>(e => e.ToTable("tpt_doc_invoices"));
            modelBuilder.Entity<TptDocCreditNote>(e => e.ToTable("tpt_doc_credit_notes"));
            modelBuilder.Entity<TptDocMemo>();
        }
    }

    // --- TPT subtype with anchor & tenant on different ancestors ---
    private abstract class TptPlantBase
    {
        public int Id { get; set; }
        public DateTimeOffset PlantedAt { get; set; }
    }

    private abstract class TptTreeBase : TptPlantBase
    {
        public string TenantId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000009")]
    [Retain("tpt-oak", nameof(PlantedAt))]
    private sealed class TptOakTree : TptTreeBase
    {
        public int Rings { get; set; }
    }

    private sealed class TptMoss : TptPlantBase
    {
        public string Cushion { get; set; } = string.Empty;
    }

    private sealed class TptSubtypeAncestorContext(
        DbContextOptions<TptSubtypeAncestorContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TptPlantBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("tpt_plants");
                e.Property(x => x.PlantedAt).HasColumnName("planted_at");
            });
            modelBuilder.Entity<TptTreeBase>(e =>
            {
                e.ToTable("tpt_trees");
                e.Property(x => x.TenantId).HasColumnName("org_tenant_id");
            });
            modelBuilder.Entity<TptOakTree>(e => e.ToTable("tpt_oak_trees"));
            modelBuilder.Entity<TptMoss>();
        }
    }

    // --- TPT dual-marked (3-level) ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000010")]
    [Retain("tpt-person", nameof(CreatedAt))]
    private abstract class TptPersonBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TptCustomer : TptPersonBase
    {
        public string Account { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000011")]
    [Retain("tpt-emp", nameof(CreatedAt))]
    private class TptEmployee : TptPersonBase
    {
        public string Badge { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000012")]
    [Retain("tpt-exec", nameof(CreatedAt))]
    private sealed class TptExecutive : TptEmployee
    {
        public string Title { get; set; } = string.Empty;
    }

    private sealed class TptDualContext(DbContextOptions<TptDualContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TptPersonBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("tpt_people");
            });
            modelBuilder.Entity<TptCustomer>();
            modelBuilder.Entity<TptEmployee>(e => e.ToTable("tpt_employees"));
            modelBuilder.Entity<TptExecutive>(e => e.ToTable("tpt_executives"));
        }
    }

    // --- TPC abstract base ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000013")]
    [Retain("tpc-event", nameof(OccurredAt))]
    private abstract class TpcAbstractEvent
    {
        public int Id { get; set; }
        public DateTimeOffset OccurredAt { get; set; }
        public string TenantId { get; set; } = string.Empty;
    }

    private sealed class TpcLoginEvent : TpcAbstractEvent;

    private sealed class TpcAuditEvent : TpcAbstractEvent;

    private sealed class TpcAbstractBaseContext(DbContextOptions<TpcAbstractBaseContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TpcAbstractEvent>(e => e.UseTpcMappingStrategy());
            modelBuilder.Entity<TpcLoginEvent>(e => e.ToTable("tpc_login_events"));
            modelBuilder.Entity<TpcAuditEvent>(e =>
            {
                e.ToTable("tpc_audit_events", tb =>
                {
                    tb.Property(x => x.OccurredAt).HasColumnName("occurred_at");
                    tb.Property(x => x.TenantId).HasColumnName("tenant_key");
                });
            });
        }
    }

    // --- TPC concrete base + unannotated derived + dual-marked leaf ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000014")]
    [Retain("tpc-base", nameof(CreatedAt))]
    private class TpcConcreteBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TpcUnmarkedDerived : TpcConcreteBase;

    [RetentionEntityId("b1000000-0000-0000-0000-000000000015")]
    [Retain("tpc-leaf", nameof(CreatedAt))]
    private sealed class TpcMarkedLeaf : TpcConcreteBase;

    private sealed class TpcConcreteAndDualContext(
        DbContextOptions<TpcConcreteAndDualContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TpcConcreteBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.ToTable("tpc_concrete_base");
            });
            modelBuilder.Entity<TpcUnmarkedDerived>(e => e.ToTable("tpc_unmarked_derived"));
            modelBuilder.Entity<TpcMarkedLeaf>(e => e.ToTable("tpc_marked_leaf"));
        }
    }

    // --- TPC single concrete leaf ---
    private abstract class TpcUnmarkedAbstractBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000016")]
    [Retain("tpc-single-leaf", nameof(CreatedAt))]
    private sealed class TpcSingleLeaf : TpcUnmarkedAbstractBase;

    private sealed class TpcLeafOnlyContext(DbContextOptions<TpcLeafOnlyContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TpcUnmarkedAbstractBase>(e => e.UseTpcMappingStrategy());
            modelBuilder.Entity<TpcSingleLeaf>(e => e.ToTable("tpc_single_leaf"));
        }
    }

    // --- Table splitting ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000017")]
    [Retain("split-order", nameof(OrderedAt))]
    private sealed class SplitOrder
    {
        public int Id { get; set; }
        public DateTimeOffset OrderedAt { get; set; }
        public SplitOrderDetail? Detail { get; set; }
    }

    private sealed class SplitOrderDetail
    {
        public int Id { get; set; }
        public string Notes { get; set; } = string.Empty;
    }

    private sealed class TableSplittingContext(DbContextOptions<TableSplittingContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<SplitOrder>(e =>
            {
                e.ToTable("split_orders");
                e.HasOne(x => x.Detail).WithOne().HasForeignKey<SplitOrderDetail>(x => x.Id);
            });
            modelBuilder.Entity<SplitOrderDetail>(e => e.ToTable("split_orders"));
        }
    }

    // --- Mapped properties, ValueConverter, shadow property, and anonymisation metadata ---
    private sealed class FakeEmailFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context) => "anon@example.invalid";
    }

    private abstract class InheritedAnonymisedBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [RetentionAnonymisedAt]
        public virtual DateTimeOffset? AnonymisedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000021")]
    [Retain("anon-customer", nameof(CreatedAt))]
    private sealed class AnonymisedCustomer : InheritedAnonymisedBase
    {
        [Anonymise(AnonymiseMethod.EmptyString)]
        public string PhoneNumber { get; set; } = string.Empty;

        [AnonymiseWith(typeof(FakeEmailFactory))]
        public string Email { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.Null)]
        public string? Notes { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string DisplayName { get; set; } = string.Empty;

        public bool IsDeleted { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000022")]
    [Retain("anon-overridden", nameof(CreatedAt))]
    private sealed class OverriddenAnonymisedChild : InheritedAnonymisedBase
    {
        public override DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class MappedAndAnonymisedContext(
        DbContextOptions<MappedAndAnonymisedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            var boolToInt = new ValueConverter<bool, int>(v => v ? 1 : 0, v => v != 0);

            modelBuilder.Entity<AnonymisedCustomer>(e =>
            {
                e.ToTable("anonymised_customers");
                e.Property(x => x.Email).HasColumnName("email_address");
                e.Property(x => x.IsDeleted)
                    .HasColumnName("is_deleted_flag")
                    .HasConversion(boolToInt);
                e.Property<DateTimeOffset?>("ShadowMarker").HasColumnName("shadow_marker");
            });

            modelBuilder.Entity<OverriddenAnonymisedChild>(e =>
                e.ToTable("overridden_anonymised_children")
            );
        }
    }

    // --- TPC abstract base where every concrete subtype is separately retained ---
    [RetentionEntityId("b1000000-0000-0000-0000-000000000023")]
    [Retain("tpc-all-marked-base", nameof(CreatedAt))]
    private abstract class TpcAllMarkedAbstractBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Secret { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000024")]
    [Retain("tpc-all-marked-child", nameof(CreatedAt))]
    private sealed class TpcAllMarkedConcreteChild : TpcAllMarkedAbstractBase;

    private sealed class TpcAbstractAllMarkedContext(
        DbContextOptions<TpcAbstractAllMarkedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TpcAllMarkedAbstractBase>(e => e.UseTpcMappingStrategy());
            modelBuilder.Entity<TpcAllMarkedConcreteChild>(e => e.ToTable("tpc_all_marked_child"));
        }
    }

    // --- [ErasureSubject] metadata: Plain, inherited, TPH, TPT, and TPC ---
    private abstract class ErasureSubjectInheritedBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [ErasureSubject("org")]
        public virtual string OrgId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000025")]
    [Retain("erasure-plain", nameof(CreatedAt))]
    private sealed class PlainErasureSubjectRow : ErasureSubjectInheritedBase
    {
        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        [ErasureSubject("user")]
        public string SecondaryUserId { get; set; } = string.Empty;

        [ErasureSubject("account")]
        public int AccountId { get; set; }

        public string Notes { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000026")]
    [Retain("erasure-overridden", nameof(CreatedAt))]
    private sealed class OverriddenErasureSubjectChild : ErasureSubjectInheritedBase
    {
        public override string OrgId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000027")]
    [Retain("erasure-unmarked", nameof(CreatedAt))]
    private sealed class NoErasureSubjectRow
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class ErasureSubjectPlainAndInheritedContext(
        DbContextOptions<ErasureSubjectPlainAndInheritedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            var guidToString = new ValueConverter<Guid, string>(
                v => v.ToString("D"),
                v => Guid.Parse(v)
            );

            modelBuilder.Entity<PlainErasureSubjectRow>(e =>
            {
                e.ToTable("erasure_plain_rows");
                e.Property(x => x.OrgId).HasColumnName("org_ref");
                e.Property(x => x.UserId)
                    .HasColumnName("user_subject_key")
                    .HasConversion(guidToString);
            });
            modelBuilder.Entity<OverriddenErasureSubjectChild>(e =>
                e.ToTable("erasure_overridden_children")
            );
            modelBuilder.Entity<NoErasureSubjectRow>(e => e.ToTable("erasure_unmarked_rows"));
        }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000028")]
    [Retain("erasure-tph-base", nameof(CreatedAt))]
    private class ErasureTphBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [ErasureSubject("user")]
        public string OwnerId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000029")]
    [Retain("erasure-tph-derived", nameof(CreatedAt))]
    private sealed class ErasureTphDerived : ErasureTphBase
    {
        [ErasureSubject("agent")]
        public string AgentId { get; set; } = string.Empty;
    }

    private sealed class ErasureSubjectTphContext(
        DbContextOptions<ErasureSubjectTphContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasureTphBase>(e =>
            {
                e.ToTable("erasure_tph_items");
                e.HasDiscriminator<string>("kind")
                    .HasValue<ErasureTphBase>("base")
                    .HasValue<ErasureTphDerived>("derived");
                e.Property(x => x.OwnerId).HasColumnName("owner_subject_id");
            });
            modelBuilder.Entity<ErasureTphDerived>(e =>
                e.Property(x => x.AgentId).HasColumnName("agent_subject_id")
            );
        }
    }

    private abstract class ErasureTptBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [ErasureSubject("user")]
        public string BaseSubjectId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-00000000002a")]
    [Retain("erasure-tpt-sub", nameof(CreatedAt))]
    private sealed class ErasureTptSubtype : ErasureTptBase
    {
        [ErasureSubject("user")]
        public string SubSubjectId { get; set; } = string.Empty;
    }

    private sealed class ErasureSubjectTptContext(
        DbContextOptions<ErasureSubjectTptContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasureTptBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("erasure_tpt_base");
                e.Property(x => x.BaseSubjectId).HasColumnName("base_subject_id");
            });
            modelBuilder.Entity<ErasureTptSubtype>(e =>
            {
                e.ToTable("erasure_tpt_sub");
                e.Property(x => x.SubSubjectId).HasColumnName("sub_subject_id");
            });
        }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-00000000002b")]
    [Retain("erasure-tpc-base", nameof(CreatedAt))]
    private abstract class ErasureTpcAbstractBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [ErasureSubject("user")]
        public string SubjectId { get; set; } = string.Empty;
    }

    private sealed class ErasureTpcAlpha : ErasureTpcAbstractBase;

    private sealed class ErasureTpcBeta : ErasureTpcAbstractBase;

    private sealed class ErasureSubjectTpcContext(
        DbContextOptions<ErasureSubjectTpcContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasureTpcAbstractBase>(e => e.UseTpcMappingStrategy());
            modelBuilder.Entity<ErasureTpcAlpha>(e =>
                e.ToTable("erasure_tpc_alpha", tb =>
                    tb.Property(x => x.SubjectId).HasColumnName("alpha_subject_id")
                )
            );
            modelBuilder.Entity<ErasureTpcBeta>(e => e.ToTable("erasure_tpc_beta"));
        }
    }

    // --- Unmarked derived subtypes with [ErasureSubject] across TPH, TPT, and TPC ---
    [RetentionEntityId("b1000000-0000-0000-0000-00000000002c")]
    [Retain("erasure-tph-unmarked", nameof(CreatedAt))]
    private abstract class ErasureTphUnmarkedBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class ErasureTphUnmarkedAlpha : ErasureTphUnmarkedBase
    {
        [ErasureSubject("user")]
        public string ChildSubjectId { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string AlphaSharedUserId { get; set; } = string.Empty;
    }

    private sealed class ErasureTphUnmarkedBeta : ErasureTphUnmarkedBase
    {
        [ErasureSubject("user")]
        public string BetaSharedUserId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-00000000002d")]
    [Retain("erasure-tph-marked-sibling", nameof(CreatedAt))]
    private sealed class ErasureTphMarkedSibling : ErasureTphUnmarkedBase
    {
        [ErasureSubject("admin")]
        public string SiblingAdminId { get; set; } = string.Empty;
    }

    private sealed class ErasureSubjectTphUnmarkedSubtypeContext(
        DbContextOptions<ErasureSubjectTphUnmarkedSubtypeContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasureTphUnmarkedBase>(e =>
            {
                e.ToTable("erasure_tph_unmarked");
                e.HasDiscriminator<string>("kind")
                    .HasValue<ErasureTphUnmarkedAlpha>("alpha")
                    .HasValue<ErasureTphUnmarkedBeta>("beta")
                    .HasValue<ErasureTphMarkedSibling>("marked");
            });
            modelBuilder.Entity<ErasureTphUnmarkedAlpha>(e =>
            {
                e.Property(x => x.ChildSubjectId).HasColumnName("child_subject_id");
                e.Property(x => x.AlphaSharedUserId).HasColumnName("shared_user_id");
            });
            modelBuilder.Entity<ErasureTphUnmarkedBeta>(e =>
                e.Property(x => x.BetaSharedUserId).HasColumnName("shared_user_id")
            );
            modelBuilder.Entity<ErasureTphMarkedSibling>(e =>
                e.Property(x => x.SiblingAdminId).HasColumnName("sibling_admin_id")
            );
        }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-00000000002e")]
    [Retain("erasure-tpt-unmarked", nameof(CreatedAt))]
    private abstract class ErasureTptUnmarkedBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }

        [ErasureSubject("org")]
        public string BaseOrgId { get; set; } = string.Empty;
    }

    private class ErasureTptUnmarkedChild : ErasureTptUnmarkedBase
    {
        [ErasureSubject("user")]
        public string ChildUserId { get; set; } = string.Empty;
    }

    private sealed class ErasureTptUnmarkedGrandchild : ErasureTptUnmarkedChild
    {
        [ErasureSubject("agent")]
        public string GrandchildAgentId { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-00000000002f")]
    [Retain("erasure-tpt-marked-sibling", nameof(CreatedAt))]
    private sealed class ErasureTptMarkedSibling : ErasureTptUnmarkedBase
    {
        [ErasureSubject("billing")]
        public string SiblingBillingId { get; set; } = string.Empty;
    }

    private sealed class ErasureSubjectTptUnmarkedSubtypeContext(
        DbContextOptions<ErasureSubjectTptUnmarkedSubtypeContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasureTptUnmarkedBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("erasure_tpt_unmarked_base");
                e.Property(x => x.BaseOrgId).HasColumnName("base_org_id");
            });
            modelBuilder.Entity<ErasureTptUnmarkedChild>(e =>
            {
                e.ToTable("erasure_tpt_unmarked_child");
                e.Property(x => x.ChildUserId).HasColumnName("child_user_id");
            });
            modelBuilder.Entity<ErasureTptUnmarkedGrandchild>(e =>
            {
                e.ToTable("erasure_tpt_unmarked_grandchild");
                e.Property(x => x.GrandchildAgentId).HasColumnName("grandchild_agent_id");
            });
            modelBuilder.Entity<ErasureTptMarkedSibling>(e =>
            {
                e.ToTable("erasure_tpt_marked_sibling");
                e.Property(x => x.SiblingBillingId).HasColumnName("sibling_billing_id");
            });
        }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000030")]
    [Retain("erasure-tpc-single-subtype", nameof(CreatedAt))]
    private abstract class ErasureTpcSingleSubtypeBase
    {
        public int Id { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class ErasureTpcWithSubject : ErasureTpcSingleSubtypeBase
    {
        [ErasureSubject("user")]
        public string SubtypeUserId { get; set; } = string.Empty;
    }

    private sealed class ErasureTpcWithoutSubject : ErasureTpcSingleSubtypeBase
    {
        public string Notes { get; set; } = string.Empty;
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000031")]
    [Retain("erasure-tpc-marked-sibling", nameof(CreatedAt))]
    private sealed class ErasureTpcMarkedSibling : ErasureTpcSingleSubtypeBase
    {
        [ErasureSubject("user")]
        public string MarkedUserId { get; set; } = string.Empty;
    }

    private sealed class ErasureSubjectTpcSingleSubtypeContext(
        DbContextOptions<ErasureSubjectTpcSingleSubtypeContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ErasureTpcSingleSubtypeBase>(e => e.UseTpcMappingStrategy());
            modelBuilder.Entity<ErasureTpcWithSubject>(e =>
                e.ToTable("erasure_tpc_with_subject", tb =>
                    tb.Property(x => x.SubtypeUserId).HasColumnName("subtype_user_id")
                )
            );
            modelBuilder.Entity<ErasureTpcWithoutSubject>(e =>
                e.ToTable("erasure_tpc_without_subject")
            );
            modelBuilder.Entity<ErasureTpcMarkedSibling>(e =>
                e.ToTable("erasure_tpc_marked_sibling", tb =>
                    tb.Property(x => x.MarkedUserId).HasColumnName("marked_user_id")
                )
            );
        }
    }

    [Fact]
    public void Build_prefers_composed_type_mapping_converter_over_raw_value_converter()
    {
        using var context = CreateContext<ExplicitUshortConverterContext>();
        var pkProp = context
            .Model.FindEntityType(typeof(ExplicitUshortConverterEntity))!
            .FindProperty(nameof(ExplicitUshortConverterEntity.Kind))!;

        pkProp.GetValueConverter().Should().NotBeNull();
        pkProp.GetValueConverter()!.ProviderClrType.Should().Be<ushort>();
        pkProp.FindTypeMapping()!.Converter!.ProviderClrType.Should().Be<int>();

        var registry = EfRetentionRegistry.Build(context.Model, SingleTenantOptions());
        var meta = registry.Entities.Single(e =>
            e.EntityType == typeof(ExplicitUshortConverterEntity)
        );
        var kindCol = meta.PrimaryKeyColumns.Single(c => c.ColumnName == "kind_ushort");

        kindCol.ValueConverter.Should().NotBeNull();
        kindCol.ValueConverter!.ProviderClrType.Should().Be<int>();
    }

    private enum ExplicitUshortKind
    {
        Alpha = 1,
        Beta = 2,
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000032")]
    [Retain("explicit-ushort-converter", nameof(CreatedAt))]
    private sealed class ExplicitUshortConverterEntity
    {
        public ExplicitUshortKind Kind { get; set; }
        public int Sequence { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class ExplicitUshortConverterContext(
        DbContextOptions<ExplicitUshortConverterContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ExplicitUshortConverterEntity>(e =>
            {
                e.ToTable("explicit_ushort_converter_entities");
                e.HasKey(x => new { x.Kind, x.Sequence });
                e.Property(x => x.Kind)
                    .HasColumnName("kind_ushort")
                    .HasConversion(v => (ushort)v, v => (ExplicitUshortKind)v);
            });
        }
    }

    [Fact]
    public void Tpt_renamed_subtype_composite_pk_columns_resolve_on_inheritance_links_and_physical_tables()
    {
        using var context = CreateContext<TptRenamedPkContext>();
        var registry = EfRetentionRegistry.Build(context.Model, MultiTenantOptions("TenantKey"));

        var childMeta = registry.Entities.Single(e => e.EntityType == typeof(TptRenamedPkChild));
        childMeta.MappingKind.Should().Be(EntityMappingKind.Tpt);
        childMeta
            .PrimaryKeyColumns.Select(c => c.ColumnName)
            .Should()
            .Equal("child_tenant_key", "child_record_id");
        childMeta.TenantColumn.Should().NotBeNull();
        childMeta.TenantColumn!.ColumnName.Should().Be("base_tenant_key");

        var hierarchy = childMeta.TptHierarchy!;
        hierarchy.TenantTableIndex.Should().Be(0);
        hierarchy.AnchorTableIndex.Should().Be(0);
        hierarchy.InheritanceLinks.Should().ContainSingle();

        var link = hierarchy.InheritanceLinks[0];
        link.ChildSchema.Should().Be("public");
        link.ChildTable.Should().Be("tpt_renamed_pk_child");
        link.ChildPkColumns.Should().Equal("child_tenant_key", "child_record_id");
        link.ParentSchema.Should().Be("public");
        link.ParentTable.Should().Be("tpt_renamed_pk_base");
        link.ParentPkColumns.Should().Equal("base_tenant_key", "base_record_id");

        var childTable = childMeta.PhysicalTables.Single(t =>
            t.TableName == "tpt_renamed_pk_child"
        );
        childTable
            .PrimaryKeyColumns.Select(c => c.ColumnName)
            .Should()
            .Equal("child_tenant_key", "child_record_id");

        var baseTable = childMeta.PhysicalTables.Single(t => t.TableName == "tpt_renamed_pk_base");
        baseTable
            .PrimaryKeyColumns.Select(c => c.ColumnName)
            .Should()
            .Equal("base_tenant_key", "base_record_id");
    }

    private abstract class TptRenamedPkBase
    {
        public string TenantKey { get; set; } = string.Empty;
        public int RecordId { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000033")]
    [Retain("tpt-renamed-pk-child", nameof(CreatedAt))]
    private sealed class TptRenamedPkChild : TptRenamedPkBase
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class TptRenamedPkContext(DbContextOptions<TptRenamedPkContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TptRenamedPkBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.HasKey(x => new { x.TenantKey, x.RecordId });
                e.ToTable("tpt_renamed_pk_base", tb =>
                {
                    tb.Property(x => x.TenantKey).HasColumnName("base_tenant_key");
                    tb.Property(x => x.RecordId).HasColumnName("base_record_id");
                });
            });
            modelBuilder.Entity<TptRenamedPkChild>(e => e.ToTable("tpt_renamed_pk_child", tb =>
                {
                    tb.Property(x => x.TenantKey).HasColumnName("child_tenant_key");
                    tb.Property(x => x.RecordId).HasColumnName("child_record_id");
                }));
        }
    }

    [Fact]
    public void Tpc_distinct_non_default_column_overrides_on_both_concrete_tables_resolve_per_table_and_erasure_subject()
    {
        using var context = CreateContext<TpcDistinctOverridesContext>();
        var registry = EfRetentionRegistry.Build(context.Model, MultiTenantOptions("TenantId"));

        var meta = registry.Entities.Single(e => e.EntityType == typeof(TpcDistinctOverridesBase));
        meta.MappingKind.Should().Be(EntityMappingKind.Tpc);

        meta.PhysicalTables.Select(t =>
                (
                    t.Schema,
                    t.TableName,
                    t.AnchorColumn!.ColumnName,
                    t.TenantColumn!.ColumnName,
                    t.MappedProperties!["SubjectId"].ColumnName
                )
            )
            .Should()
            .Equal(
                (
                    "public",
                    "tpc_distinct_alpha",
                    "alpha_occurred_at",
                    "alpha_tenant_id",
                    "alpha_subject_id"
                ),
                (
                    "public",
                    "tpc_distinct_beta",
                    "beta_occurred_at",
                    "beta_tenant_id",
                    "beta_subject_id"
                )
            );

        meta.ErasureSubjectColumns.Select(c =>
                (c.PropertyName, c.Kind, c.TableSchema, c.TableName, c.Column.ColumnName)
            )
            .Should()
            .Equal(
                ("SubjectId", "user", "public", "tpc_distinct_alpha", "alpha_subject_id"),
                ("SubjectId", "user", "public", "tpc_distinct_beta", "beta_subject_id")
            );

        meta.MappedProperties["OccurredAt"].TableName.Should().Be("tpc_distinct_alpha");
        meta.MappedProperties["OccurredAt"].Column.ColumnName.Should().Be("alpha_occurred_at");
    }

    [RetentionEntityId("b1000000-0000-0000-0000-000000000034")]
    [Retain("tpc-distinct-overrides", nameof(OccurredAt))]
    private abstract class TpcDistinctOverridesBase
    {
        public int Id { get; set; }
        public DateTimeOffset OccurredAt { get; set; }
        public string TenantId { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string SubjectId { get; set; } = string.Empty;
    }

    private sealed class TpcDistinctAlpha : TpcDistinctOverridesBase;

    private sealed class TpcDistinctBeta : TpcDistinctOverridesBase;

    private sealed class TpcDistinctOverridesContext(
        DbContextOptions<TpcDistinctOverridesContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TpcDistinctOverridesBase>(e => e.UseTpcMappingStrategy());
            modelBuilder.Entity<TpcDistinctAlpha>(e => e.ToTable("tpc_distinct_alpha", tb =>
                {
                    tb.Property(x => x.OccurredAt).HasColumnName("alpha_occurred_at");
                    tb.Property(x => x.TenantId).HasColumnName("alpha_tenant_id");
                    tb.Property(x => x.SubjectId).HasColumnName("alpha_subject_id");
                }));
            modelBuilder.Entity<TpcDistinctBeta>(e => e.ToTable("tpc_distinct_beta", tb =>
                {
                    tb.Property(x => x.OccurredAt).HasColumnName("beta_occurred_at");
                    tb.Property(x => x.TenantId).HasColumnName("beta_tenant_id");
                    tb.Property(x => x.SubjectId).HasColumnName("beta_subject_id");
                }));
        }
    }
}
