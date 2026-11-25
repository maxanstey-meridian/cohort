using Cohort.Tests.Support.Postgres;

namespace Cohort.Tests.LayerB;

public sealed record LayerBCaseResult(string CaseId, bool Passed, string? FailureReason = null);

public sealed record LayerBSuiteResult(
    string SuiteName,
    IReadOnlyList<LayerBCaseResult> Cases,
    IReadOnlyList<string> ExcludedCombinations
);

public interface ILayerBSuite
{
    public string SuiteName { get; }

    public Task<LayerBSuiteResult> RunAsync(
        PostgresContainerFixture postgres,
        CancellationToken cancellationToken = default
    );
}
