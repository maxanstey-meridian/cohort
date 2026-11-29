using ArchUnitNET.Domain;
using ArchUnitNET.Loader;
using ArchUnitNET.xUnit;
using Cohort.Domain;
using FluentAssertions;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;

namespace Cohort.Tests.LayerB.FkMatrix;

public sealed class FkMatrixOracleSelfTests
{
    private static readonly Architecture _layerBAndCohortArchitecture = new ArchLoader()
        .LoadAssemblies(typeof(FkMatrixExpectedOutcome).Assembly, typeof(HoldGuard).Assembly)
        .Build();

    [Fact]
    public void LayerBAndFkMatrixOracleTypes_HaveZeroDependencyOnCohortAssembly()
    {
        var pureLayerBTypes = Types()
            .That()
            .Are(
                typeof(LayerBCohortTables),
                typeof(FkNodeRole),
                typeof(FkDeleteAction),
                typeof(FkTriggerAction),
                typeof(FkChildState),
                typeof(FkRowPostState),
                typeof(FkMatrixCell),
                typeof(FkMatrixExclusion),
                typeof(FkExpectedOutcome),
                typeof(FkMatrixEnumeration),
                typeof(FkMatrixExpectedOutcome)
            )
            .As("Pure Layer B & FK Matrix Oracle Types");

        var cohortTypes = Types().That().ResideInAssembly(typeof(HoldGuard).Assembly).As("Cohort");

        pureLayerBTypes.GetObjects(_layerBAndCohortArchitecture).Should().HaveCount(11);
        cohortTypes.GetObjects(_layerBAndCohortArchitecture).Should().NotBeEmpty();

        Types()
            .That()
            .Are(pureLayerBTypes)
            .Should()
            .NotDependOnAny(cohortTypes)
            .Check(_layerBAndCohortArchitecture);
    }

    [Fact]
    public void FkMatrixEnumerateCells_HasZeroDuplicateCaseIds_AndAccountsForAll250Combinations()
    {
        var enumeration = FkMatrixExpectedOutcome.EnumerateCells();

        enumeration.Cells.Should().HaveCount(485);
        enumeration.Exclusions.Should().NotBeEmpty();

        enumeration.Cells.Select(c => c.CaseId).Should().OnlyHaveUniqueItems();
        enumeration.Exclusions.Select(e => e.Key).Should().OnlyHaveUniqueItems();

        var cellTuples = enumeration
            .Cells.Select(c => (c.ChildRole, c.FkAction, c.ParentRole, c.Trigger))
            .ToHashSet();
        var exclusionTuples = enumeration
            .Exclusions.Select(e => (e.ChildRole, e.FkAction, e.ParentRole, e.Trigger))
            .ToHashSet();

        cellTuples
            .Intersect(exclusionTuples)
            .Should()
            .BeEmpty("a combination cannot be both executed and excluded");

        var accounted = cellTuples.Union(exclusionTuples).ToHashSet();
        accounted.Should().HaveCount(250);

        FkNodeRole[] retainedRoles =
        [
            FkNodeRole.RetainedPurge,
            FkNodeRole.RetainedAnonymise,
            FkNodeRole.RetainedSoftDelete,
        ];

        foreach (var childRole in retainedRoles)
        {
            foreach (var fkAction in System.Enum.GetValues<FkDeleteAction>())
            {
                foreach (var parentRole in System.Enum.GetValues<FkNodeRole>())
                {
                    var hostDeleteStates = enumeration
                        .Cells.Where(c =>
                            c.Trigger == FkTriggerAction.HostDelete
                            && c.ParentRole == parentRole
                            && c.FkAction == fkAction
                            && c.ChildRole == childRole
                        )
                        .Select(c => c.ChildState)
                        .ToList();

                    hostDeleteStates
                        .Should()
                        .BeEquivalentTo([
                            FkChildState.NotDue,
                            FkChildState.Held,
                            FkChildState.Due,
                            FkChildState.LegalMin,
                        ]);
                }

                foreach (
                    var nonPurgeParent in new[]
                    {
                        FkNodeRole.RetainedAnonymise,
                        FkNodeRole.RetainedSoftDelete,
                    }
                )
                {
                    var nonPurgeSweepStates = enumeration
                        .Cells.Where(c =>
                            c.Trigger == FkTriggerAction.CohortSweep
                            && c.ParentRole == nonPurgeParent
                            && c.FkAction == fkAction
                            && c.ChildRole == childRole
                        )
                        .Select(c => c.ChildState)
                        .ToList();

                    nonPurgeSweepStates
                        .Should()
                        .BeEquivalentTo([FkChildState.NotDue, FkChildState.Due]);
                }
            }
        }

        foreach (var cell in enumeration.Cells)
        {
            var outcome = FkMatrixExpectedOutcome.Compute(
                cell.ChildRole,
                cell.FkAction,
                cell.ParentRole,
                cell.ChildState,
                cell.Trigger
            );

            outcome.Should().NotBeNull();
        }
    }

    [Fact]
    public void FkMatrixCompute_HoldsCriticalProtectionInvariants()
    {
        FkNodeRole[] retainedRoles =
        [
            FkNodeRole.RetainedPurge,
            FkNodeRole.RetainedAnonymise,
            FkNodeRole.RetainedSoftDelete,
        ];
        FkChildState[] protectedSweepStates = [FkChildState.NotDue, FkChildState.Held];

        foreach (var childRole in retainedRoles)
        {
            foreach (var childState in protectedSweepStates)
            {
                var sweepOutcome = FkMatrixExpectedOutcome.Compute(
                    childRole,
                    FkDeleteAction.Cascade,
                    FkNodeRole.RetainedPurge,
                    childState,
                    FkTriggerAction.CohortSweep
                );

                sweepOutcome.ParentPostState.Should().Be(FkRowPostState.Survives);
                sweepOutcome.ChildPostState.Should().Be(FkRowPostState.Survives);
                sweepOutcome.ExpectParentBlocked.Should().BeTrue();
                sweepOutcome.ExpectCh001.Should().BeFalse();
            }

            foreach (var parentRole in System.Enum.GetValues<FkNodeRole>())
            {
                var heldHostDeleteOutcome = FkMatrixExpectedOutcome.Compute(
                    childRole,
                    FkDeleteAction.Cascade,
                    parentRole,
                    FkChildState.Held,
                    FkTriggerAction.HostDelete
                );

                heldHostDeleteOutcome.ParentPostState.Should().Be(FkRowPostState.Survives);
                heldHostDeleteOutcome.ChildPostState.Should().Be(FkRowPostState.Survives);
                heldHostDeleteOutcome.ExpectCh001.Should().BeTrue();
                heldHostDeleteOutcome.ExpectHostDeleteProtected.Should().BeTrue();

                var legalMinHostDeleteOutcome = FkMatrixExpectedOutcome.Compute(
                    childRole,
                    FkDeleteAction.Cascade,
                    parentRole,
                    FkChildState.LegalMin,
                    FkTriggerAction.HostDelete
                );

                legalMinHostDeleteOutcome.ParentPostState.Should().Be(FkRowPostState.Purged);
                legalMinHostDeleteOutcome.ChildPostState.Should().Be(FkRowPostState.Purged);
                legalMinHostDeleteOutcome.ExpectCh001.Should().BeFalse();
                legalMinHostDeleteOutcome.ExpectParentBlocked.Should().BeFalse();
                legalMinHostDeleteOutcome.ExpectHostDeleteProtected.Should().BeTrue();
            }
        }

        (
            FkDeleteAction Action,
            FkNodeRole ChildRole,
            FkRowPostState ExpectedChildPostState
        )[] combinedSetNullCases =
        [
            (
                FkDeleteAction.SetNull,
                FkNodeRole.RetainedAnonymise,
                FkRowPostState.AnonymisedAndFkNulled
            ),
            (
                FkDeleteAction.SetNull,
                FkNodeRole.RetainedSoftDelete,
                FkRowPostState.SoftDeletedAndFkNulled
            ),
            (
                FkDeleteAction.SetNullCols,
                FkNodeRole.RetainedAnonymise,
                FkRowPostState.AnonymisedAndFkSubsetNulled
            ),
            (
                FkDeleteAction.SetNullCols,
                FkNodeRole.RetainedSoftDelete,
                FkRowPostState.SoftDeletedAndFkSubsetNulled
            ),
        ];

        foreach (var (fkAction, childRole, expectedChildPostState) in combinedSetNullCases)
        {
            var outcome = FkMatrixExpectedOutcome.Compute(
                childRole,
                fkAction,
                FkNodeRole.RetainedPurge,
                FkChildState.Due,
                FkTriggerAction.CohortSweep
            );

            outcome.ParentPostState.Should().Be(FkRowPostState.Purged);
            outcome.ChildPostState.Should().Be(expectedChildPostState);
            outcome.ExpectCh001.Should().BeFalse();
            outcome.ExpectParentBlocked.Should().BeFalse();
            outcome.ExpectHostDeleteProtected.Should().BeFalse();
        }
    }
}
