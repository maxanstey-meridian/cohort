using Cohort.Tests.LayerB.Corpus;
using Cohort.Tests.LayerB.FkMatrix;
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

        var allCases = new List<LayerBCaseResult>();
        var excludedCombinations = new List<string>();

        foreach (var suite in suites)
        {
            var suiteResult = await suite.RunAsync(postgres);
            allCases.AddRange(suiteResult.Cases);
            excludedCombinations.AddRange(suiteResult.ExcludedCombinations);
        }

        var repoRoot = CensusRatchet.FindRepoRoot();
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

        allCases.Should().NotBeEmpty("Layer B suites must execute at least one case.");
        evaluation.HasRegressions.Should().BeFalse(summary);
    }
}
