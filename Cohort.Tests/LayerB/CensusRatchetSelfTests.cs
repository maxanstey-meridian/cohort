using ArchUnitNET.Domain;
using ArchUnitNET.Loader;
using ArchUnitNET.xUnit;
using Cohort.Domain;
using Cohort.Tests.LayerB.FkMatrix;
using FluentAssertions;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;

namespace Cohort.Tests.LayerB;

public sealed class CensusRatchetSelfTests
{
    private static readonly Architecture _layerBAndCohortArchitecture = new ArchLoader()
        .LoadAssemblies(typeof(CensusRatchet).Assembly, typeof(HoldGuard).Assembly)
        .Build();

    [Fact]
    public void Evaluate_FailingBaselineEntry_TriggersFailedRegression()
    {
        var baseline = new CensusBaseline(
            CensusBaseline.ExpectedSchemaVersion,
            ["corpus/stock-ef-identity/sweep-due-users-cascade"]
        );
        LayerBCaseResult[] results =
        [
            new(
                "corpus/stock-ef-identity/sweep-due-users-cascade",
                Passed: false,
                FailureReason: "NotImplementedException: stub"
            ),
        ];

        var evaluation = CensusRatchet.Evaluate(results, baseline);

        evaluation.HasRegressions.Should().BeTrue();
        evaluation
            .Regressions.Should()
            .ContainSingle()
            .Which.Should()
            .Be(
                new CensusRegression(
                    "corpus/stock-ef-identity/sweep-due-users-cascade",
                    CensusRegressionKind.Failed,
                    "NotImplementedException: stub"
                )
            );
        evaluation.BaselinePassing.Should().BeEmpty();
        evaluation.KnownShortfalls.Should().BeEmpty();
        evaluation.Promotable.Should().BeEmpty();
    }

    [Fact]
    public void Evaluate_StaleBaselineEntryMissingFromRun_TriggersStaleRegression()
    {
        var baseline = new CensusBaseline(
            CensusBaseline.ExpectedSchemaVersion,
            ["corpus/retired-case/missing-from-run"]
        );
        LayerBCaseResult[] results =
        [
            new("corpus/abp-style/tenant-isolation-nullable-tenant-id", Passed: false, "stub"),
        ];

        var evaluation = CensusRatchet.Evaluate(results, baseline);

        evaluation.HasRegressions.Should().BeTrue();
        evaluation
            .Regressions.Should()
            .ContainSingle(r =>
                r.CaseId == "corpus/retired-case/missing-from-run"
                && r.Kind == CensusRegressionKind.Stale
            );
        evaluation.KnownShortfalls.Should().ContainSingle();
    }

    [Fact]
    public void Evaluate_NonBaselineFailingCase_ClassifiedAsKnownShortfallWithZeroRegressions()
    {
        var baseline = new CensusBaseline(CensusBaseline.ExpectedSchemaVersion, []);
        LayerBCaseResult[] results =
        [
            new(
                "corpus/eshop-ordering/restrict-child-blocks-parent-purge",
                Passed: false,
                FailureReason: "NotImplementedException: stub"
            ),
        ];

        var evaluation = CensusRatchet.Evaluate(results, baseline);

        evaluation.HasRegressions.Should().BeFalse();
        evaluation.Regressions.Should().BeEmpty();
        evaluation.Promotable.Should().BeEmpty();
        evaluation.BaselinePassing.Should().BeEmpty();
        evaluation
            .KnownShortfalls.Should()
            .ContainSingle(c =>
                c.CaseId == "corpus/eshop-ordering/restrict-child-blocks-parent-purge"
            );
    }

    [Fact]
    public void Evaluate_NonBaselinePassingCase_ClassifiedAsPromotableWithZeroRegressions()
    {
        var baseline = new CensusBaseline(
            CensusBaseline.ExpectedSchemaVersion,
            ["corpus/baseline/already-pinned"]
        );
        LayerBCaseResult[] results =
        [
            new("corpus/baseline/already-pinned", Passed: true),
            new("corpus/wayfinder-soft-delete/idempotent-skip-already-soft-deleted", Passed: true),
        ];

        var evaluation = CensusRatchet.Evaluate(results, baseline);

        evaluation.HasRegressions.Should().BeFalse();
        evaluation.Regressions.Should().BeEmpty();
        evaluation
            .BaselinePassing.Should()
            .ContainSingle(c => c.CaseId == "corpus/baseline/already-pinned");
        evaluation
            .Promotable.Should()
            .ContainSingle(c =>
                c.CaseId == "corpus/wayfinder-soft-delete/idempotent-skip-already-soft-deleted"
            );
        evaluation.KnownShortfalls.Should().BeEmpty();
    }

    [Fact]
    public void Evaluate_DuplicateCaseIdsInResults_ThrowsArgumentException()
    {
        var baseline = new CensusBaseline(CensusBaseline.ExpectedSchemaVersion, []);
        LayerBCaseResult[] results =
        [
            new("corpus/duplicate-case", Passed: true),
            new("corpus/duplicate-case", Passed: false, "stub"),
        ];

        var act = () => CensusRatchet.Evaluate(results, baseline);

        act.Should().Throw<ArgumentException>().WithMessage("*Duplicate*corpus/duplicate-case*");
    }

    [Fact]
    public async Task RunCaseAsync_SetupExceptionPropagatesUncaught_WhileActAndJudgeExceptionBecomesFailedResult()
    {
        var setupFailure = () =>
            LayerBExecutionHelper.RunCaseAsync(
                "self-test/setup-failure",
                setupAsync: () => Task.FromException(new InvalidOperationException("broken DDL")),
                actAndJudgeAsync: () => Task.CompletedTask
            );

        await setupFailure
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("broken DDL");

        var genericSetupFailure = () =>
            LayerBExecutionHelper.RunCaseAsync<int>(
                "self-test/generic-setup-failure",
                setupAsync: () =>
                    Task.FromException<int>(new InvalidOperationException("broken seed")),
                actAndJudgeAsync: _ => Task.CompletedTask
            );

        await genericSetupFailure
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("broken seed");

        var actFailureResult = await LayerBExecutionHelper.RunCaseAsync(
            "self-test/act-failure",
            setupAsync: () => Task.CompletedTask,
            actAndJudgeAsync: () => Task.FromException(new NotImplementedException("phase 0 stub"))
        );

        actFailureResult.CaseId.Should().Be("self-test/act-failure");
        actFailureResult.Passed.Should().BeFalse();
        actFailureResult.FailureReason.Should().Contain("NotImplementedException: phase 0 stub");

        var genericActFailureResult = await LayerBExecutionHelper.RunCaseAsync(
            "self-test/generic-act-failure",
            setupAsync: () => Task.FromResult(42),
            actAndJudgeAsync: state =>
                Task.FromException(new NotImplementedException($"stub {state}"))
        );

        genericActFailureResult.CaseId.Should().Be("self-test/generic-act-failure");
        genericActFailureResult.Passed.Should().BeFalse();
        genericActFailureResult.FailureReason.Should().Contain("NotImplementedException: stub 42");

        var passResult = await LayerBExecutionHelper.RunCaseAsync(
            "self-test/pass",
            setupAsync: () => Task.FromResult("ok"),
            actAndJudgeAsync: _ => Task.CompletedTask
        );

        passResult.Passed.Should().BeTrue();
        passResult.FailureReason.Should().BeNull();
    }

    [Fact]
    public void RealCensusBaselineJson_LoadsCleanlyWithSchemaVersionOne()
    {
        var repoRoot = CensusRatchet.FindRepoRoot();
        var baselinePath = Path.Combine(repoRoot, "Cohort.Tests", "LayerB", "census-baseline.json");

        var baseline = CensusBaseline.Load(baselinePath);

        baseline.SchemaVersion.Should().Be(1);
        baseline.PassingCases.Should().NotBeNull();
    }

    [Fact]
    public void CensusRatchetAndFkMatrixOracleTypes_HaveZeroDependencyOnCohortAssembly()
    {
        var pureLayerBTypes = Types()
            .That()
            .Are(
                typeof(CensusRatchet),
                typeof(CensusBaseline),
                typeof(CensusRegression),
                typeof(CensusRegressionKind),
                typeof(CensusEvaluationResult),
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
            .As("Pure Layer B Ratchet & FK Matrix Oracle Types");

        var cohortTypes = Types().That().ResideInAssembly(typeof(HoldGuard).Assembly).As("Cohort");

        pureLayerBTypes.GetObjects(_layerBAndCohortArchitecture).Should().HaveCount(15);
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

        enumeration.Cells.Should().NotBeEmpty();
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
                var hostDeleteOutcome = FkMatrixExpectedOutcome.Compute(
                    childRole,
                    FkDeleteAction.Cascade,
                    parentRole,
                    FkChildState.Held,
                    FkTriggerAction.HostDelete
                );

                hostDeleteOutcome.ParentPostState.Should().Be(FkRowPostState.Survives);
                hostDeleteOutcome.ChildPostState.Should().Be(FkRowPostState.Survives);
                hostDeleteOutcome.ExpectCh001.Should().BeTrue();
                hostDeleteOutcome.ExpectHostDeleteProtected.Should().BeTrue();
            }
        }
    }
}
