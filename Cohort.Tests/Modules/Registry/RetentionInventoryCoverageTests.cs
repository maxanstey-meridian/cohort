using Cohort.Domain;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests.Modules.Registry;

public sealed class RetentionInventoryCoverageTests
{
    private static readonly Guid _entityId = Guid.Parse("20000000-0000-0000-0000-000000000001");

    [Fact]
    public void ValidateHostCategories_returns_complete_when_categories_match_exactly()
    {
        var snapshot = SnapshotWithCategories("audit", "billing", "support");

        var report = snapshot.ValidateHostCategories(["support", "audit", "billing"]);

        report.IsComplete.Should().BeTrue();
        report.UncoveredRegisteredCategories.Should().BeEmpty();
        report.UnknownHostCategories.Should().BeEmpty();
    }

    [Fact]
    public void ValidateHostCategories_returns_complete_when_both_sides_are_empty()
    {
        var snapshot = SnapshotWithCategories();

        var report = snapshot.ValidateHostCategories([]);

        report.IsComplete.Should().BeTrue();
        report.UncoveredRegisteredCategories.Should().BeEmpty();
        report.UnknownHostCategories.Should().BeEmpty();
    }

    [Fact]
    public void ValidateHostCategories_reports_uncovered_registered_categories_sorted_ordinally()
    {
        var snapshot = SnapshotWithCategories("zeta", "alpha", "Billing", "audit");

        var report = snapshot.ValidateHostCategories(["audit"]);

        report.IsComplete.Should().BeFalse();
        report.UncoveredRegisteredCategories.Should().Equal("Billing", "alpha", "zeta");
        report.UnknownHostCategories.Should().BeEmpty();
    }

    [Fact]
    public void ValidateHostCategories_reports_unknown_host_categories_sorted_ordinally()
    {
        var snapshot = SnapshotWithCategories("audit");

        var report = snapshot.ValidateHostCategories(["zeta", "audit", "Beta", "alpha"]);

        report.IsComplete.Should().BeFalse();
        report.UncoveredRegisteredCategories.Should().BeEmpty();
        report.UnknownHostCategories.Should().Equal("Beta", "alpha", "zeta");
    }

    [Fact]
    public void ValidateHostCategories_reports_simultaneous_drift_in_both_directions()
    {
        var snapshot = SnapshotWithCategories("audit", "billing", "invoices");

        var report = snapshot.ValidateHostCategories(["billing", "legacy", "archives"]);

        report.IsComplete.Should().BeFalse();
        report.UncoveredRegisteredCategories.Should().Equal("audit", "invoices");
        report.UnknownHostCategories.Should().Equal("archives", "legacy");
    }

    [Fact]
    public void ValidateHostCategories_deduplicates_duplicate_host_entries()
    {
        var snapshot = SnapshotWithCategories("audit");

        var report = snapshot.ValidateHostCategories([
            "audit",
            "audit",
            "extra",
            "extra",
            "alpha",
            "alpha",
        ]);

        report.IsComplete.Should().BeFalse();
        report.UncoveredRegisteredCategories.Should().BeEmpty();
        report.UnknownHostCategories.Should().Equal("alpha", "extra");
    }

    [Fact]
    public void ValidateHostCategories_uses_ordinal_case_sensitive_comparison()
    {
        var snapshot = SnapshotWithCategories("billing");

        var report = snapshot.ValidateHostCategories(["Billing"]);

        report.IsComplete.Should().BeFalse();
        report.UncoveredRegisteredCategories.Should().Equal("billing");
        report.UnknownHostCategories.Should().Equal("Billing");
    }

    [Fact]
    public void ValidateHostCategories_throws_ArgumentNullException_when_collection_is_null()
    {
        var snapshot = SnapshotWithCategories("audit");

        var act = () => snapshot.ValidateHostCategories(null!);

        act.Should().Throw<ArgumentNullException>().WithParameterName("knownCategories");
    }

    [Fact]
    public void ValidateHostCategories_throws_ArgumentException_when_any_element_is_null()
    {
        var snapshot = SnapshotWithCategories("audit");

        var act = () => snapshot.ValidateHostCategories(["audit", null!]);

        act.Should().Throw<ArgumentException>().WithParameterName("knownCategories");
    }

    [Fact]
    public void RetainedEntityDescriptor_SupportsErasure_is_true_when_subject_kinds_are_present()
    {
        var descriptor = Descriptor(["customer"]);

        descriptor.SupportsErasure.Should().BeTrue();
    }

    [Fact]
    public void RetainedEntityDescriptor_SupportsErasure_is_false_when_subject_kinds_are_empty()
    {
        var descriptor = Descriptor([]);

        descriptor.SupportsErasure.Should().BeFalse();
    }

    private static RetentionInventorySnapshot SnapshotWithCategories(params string[] categories)
    {
        var categoryInventories = categories
            .Select(category => new RetentionCategoryInventory(category, [], false))
            .ToArray();

        return new RetentionInventorySnapshot(categoryInventories, [], []);
    }

    private static RetainedEntityDescriptor Descriptor(IReadOnlyList<string> erasureSubjectKinds) =>
        new(
            _entityId,
            typeof(object),
            "audit",
            "CreatedAt",
            "created_at",
            [new RetainedTableDescriptor("public", "audit_logs")],
            RetentionTenancyScope.TenantScoped,
            ["email"],
            erasureSubjectKinds
        );
}
