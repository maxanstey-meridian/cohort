using Cohort.Tests.LayerB.Corpus;
using Cohort.Tests.LayerB.FkMatrix;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Xunit;
using Xunit.Abstractions;

namespace Cohort.Tests.LayerB;

[Collection(PostgresCollection.Name)]
public sealed class LayerBCensusRunnerTests(
    PostgresContainerFixture postgres,
    ITestOutputHelper output
)
{
    private static Dictionary<string, int> ExpectedSuiteMinimumCaseCounts() =>
        new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["StockEfIdentity"] = 3,
            ["AbpStyle"] = 4,
            ["EShopOrdering"] = 3,
            ["CasebridgeStyle"] = 5,
            ["SpeechScribeStyle"] = 3,
            ["WayfinderSoftDelete"] = 4,
            ["FkMatrix"] = FkMatrixExpectedOutcome.EnumerateCells().Cells.Count,
        };

    [Fact]
    [Trait("Category", "LayerB")]
    public async Task RunFullLayerBCensusAsync()
    {
        ILayerBSuite[] suites =
        [
            new StockEfIdentitySuite(),
            new AbpStyleSuite(),
            new EShopOrderingSuite(),
            new CasebridgeStyleSuite(),
            new SpeechScribeStyleSuite(),
            new WayfinderSoftDeleteSuite(),
            new FkMatrixSuite(),
        ];

        var expectedManifest = ExpectedSuiteMinimumCaseCounts();
        var executedSuiteCounts = new Dictionary<string, int>(StringComparer.Ordinal);
        var allCases = new List<LayerBCaseResult>();
        var excludedCombinations = new List<string>();

        foreach (var suite in suites)
        {
            var suiteResult = await suite.RunAsync(postgres);
            executedSuiteCounts
                .TryAdd(suiteResult.SuiteName, suiteResult.Cases.Count)
                .Should()
                .BeTrue($"Layer B suite '{suiteResult.SuiteName}' must not be registered twice.");
            allCases.AddRange(suiteResult.Cases);
            excludedCombinations.AddRange(suiteResult.ExcludedCombinations);
        }

        var repoRoot = TestRepoPaths.FindRepoRoot();
        var baselinePath = Path.Combine(repoRoot, "Cohort.Tests", "LayerB", "census-baseline.json");
        var reportPath = Path.Combine(
            repoRoot,
            "Cohort.Tests",
            "TestResults",
            "layer-b-census.json"
        );

        var baseline = CensusBaseline.Load(baselinePath);
        var evaluation = CensusRatchet.Evaluate(allCases, baseline);

        CensusRatchet.WriteReport(reportPath, evaluation, excludedCombinations);

        var summary = CensusRatchet.FormatSummary(evaluation, excludedCombinations);
        output.WriteLine(summary);

        executedSuiteCounts
            .Keys.Should()
            .BeEquivalentTo(
                expectedManifest.Keys,
                "every pinned Layer B suite must execute with no omissions or unregistered suites."
            );

        foreach (var (suiteName, minimumCaseCount) in expectedManifest)
        {
            executedSuiteCounts[suiteName]
                .Should()
                .BeGreaterThanOrEqualTo(
                    minimumCaseCount,
                    $"Layer B suite '{suiteName}' must execute at least {minimumCaseCount} cases."
                );
        }

        allCases.Should().NotBeEmpty("Layer B suites must execute at least one case.");
        evaluation.HasRegressions.Should().BeFalse(summary);
    }
}
