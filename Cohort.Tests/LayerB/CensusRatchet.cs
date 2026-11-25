using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Cohort.Tests.LayerB;

public enum CensusRegressionKind
{
    Failed,
    Stale,
}

public sealed record CensusRegression(string CaseId, CensusRegressionKind Kind, string Reason);

public sealed record CensusEvaluationResult(
    IReadOnlyList<LayerBCaseResult> BaselinePassing,
    IReadOnlyList<CensusRegression> Regressions,
    IReadOnlyList<LayerBCaseResult> Promotable,
    IReadOnlyList<LayerBCaseResult> KnownShortfalls
)
{
    public bool HasRegressions => Regressions.Count > 0;

    public int TotalExecuted =>
        BaselinePassing.Count
        + Regressions.Count(r => r.Kind == CensusRegressionKind.Failed)
        + Promotable.Count
        + KnownShortfalls.Count;
}

public static class CensusRatchet
{
    private static readonly JsonSerializerOptions _reportJsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    public static CensusEvaluationResult Evaluate(
        IReadOnlyList<LayerBCaseResult> results,
        CensusBaseline baseline
    )
    {
        ArgumentNullException.ThrowIfNull(results);
        ArgumentNullException.ThrowIfNull(baseline);

        if (baseline.SchemaVersion != CensusBaseline.ExpectedSchemaVersion)
        {
            throw new ArgumentException(
                $"Unsupported census baseline schemaVersion {baseline.SchemaVersion}; expected {CensusBaseline.ExpectedSchemaVersion}.",
                nameof(baseline)
            );
        }

        var baselineSet = new HashSet<string>(StringComparer.Ordinal);
        foreach (var baselineId in baseline.PassingCases)
        {
            if (string.IsNullOrWhiteSpace(baselineId))
            {
                throw new ArgumentException(
                    "Census baseline contains a blank passing case ID.",
                    nameof(baseline)
                );
            }

            if (!baselineSet.Add(baselineId))
            {
                throw new ArgumentException(
                    $"Census baseline contains duplicate passing case ID '{baselineId}'.",
                    nameof(baseline)
                );
            }
        }

        var resultsById = new Dictionary<string, LayerBCaseResult>(StringComparer.Ordinal);
        foreach (var result in results)
        {
            ArgumentNullException.ThrowIfNull(result);

            if (string.IsNullOrWhiteSpace(result.CaseId))
            {
                throw new ArgumentException(
                    "Layer B case results contain a blank CaseId.",
                    nameof(results)
                );
            }

            if (!resultsById.TryAdd(result.CaseId, result))
            {
                throw new ArgumentException(
                    $"Duplicate Layer B CaseId '{result.CaseId}' detected in evaluation results.",
                    nameof(results)
                );
            }
        }

        var baselinePassing = new List<LayerBCaseResult>();
        var regressions = new List<CensusRegression>();
        var promotable = new List<LayerBCaseResult>();
        var knownShortfalls = new List<LayerBCaseResult>();

        foreach (var result in resultsById.Values.OrderBy(r => r.CaseId, StringComparer.Ordinal))
        {
            if (baselineSet.Contains(result.CaseId))
            {
                if (result.Passed)
                {
                    baselinePassing.Add(result);
                }
                else
                {
                    regressions.Add(
                        new CensusRegression(
                            result.CaseId,
                            CensusRegressionKind.Failed,
                            string.IsNullOrWhiteSpace(result.FailureReason)
                                ? "Baseline case failed without a recorded reason."
                                : result.FailureReason
                        )
                    );
                }
            }
            else if (result.Passed)
            {
                promotable.Add(result);
            }
            else
            {
                knownShortfalls.Add(result);
            }
        }

        foreach (var baselineId in baselineSet.OrderBy(id => id, StringComparer.Ordinal))
        {
            if (!resultsById.ContainsKey(baselineId))
            {
                regressions.Add(
                    new CensusRegression(
                        baselineId,
                        CensusRegressionKind.Stale,
                        "Baseline case was not executed in this run."
                    )
                );
            }
        }

        regressions.Sort((a, b) => StringComparer.Ordinal.Compare(a.CaseId, b.CaseId));

        return new CensusEvaluationResult(
            baselinePassing,
            regressions,
            promotable,
            knownShortfalls
        );
    }

    public static void WriteReport(
        string reportPath,
        CensusEvaluationResult evaluation,
        IReadOnlyList<string> excludedCombinations
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reportPath);
        ArgumentNullException.ThrowIfNull(evaluation);
        ArgumentNullException.ThrowIfNull(excludedCombinations);

        var directory = Path.GetDirectoryName(reportPath);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        var report = new CensusReportDocument(
            SchemaVersion: CensusBaseline.ExpectedSchemaVersion,
            HasRegressions: evaluation.HasRegressions,
            Summary: new CensusReportSummary(
                TotalExecuted: evaluation.TotalExecuted,
                BaselinePassing: evaluation.BaselinePassing.Count,
                Regressions: evaluation.Regressions.Count,
                Promotable: evaluation.Promotable.Count,
                KnownShortfalls: evaluation.KnownShortfalls.Count,
                ExcludedCombinations: excludedCombinations.Count
            ),
            BaselinePassing: evaluation.BaselinePassing.Select(c => c.CaseId).ToList(),
            Regressions: evaluation.Regressions,
            Promotable: evaluation.Promotable.Select(c => c.CaseId).ToList(),
            KnownShortfalls: evaluation
                .KnownShortfalls.Select(c => new CensusShortfallEntry(
                    c.CaseId,
                    c.FailureReason ?? string.Empty
                ))
                .ToList(),
            ExcludedCombinations: excludedCombinations
        );

        var json = JsonSerializer.Serialize(report, _reportJsonOptions);
        File.WriteAllText(reportPath, json + Environment.NewLine, new UTF8Encoding(false));
    }

    public static string FormatSummary(
        CensusEvaluationResult evaluation,
        IReadOnlyList<string> excludedCombinations
    )
    {
        ArgumentNullException.ThrowIfNull(evaluation);
        ArgumentNullException.ThrowIfNull(excludedCombinations);

        var builder = new StringBuilder();
        builder.AppendLine("Layer B Census Summary");
        builder.AppendLine(
            string.Format(
                CultureInfo.InvariantCulture,
                "  Executed: {0} | Baseline passing: {1} | Regressions: {2} | Promotable: {3} | Known shortfalls: {4} | Excluded FK combinations: {5}",
                evaluation.TotalExecuted,
                evaluation.BaselinePassing.Count,
                evaluation.Regressions.Count,
                evaluation.Promotable.Count,
                evaluation.KnownShortfalls.Count,
                excludedCombinations.Count
            )
        );

        if (evaluation.Regressions.Count > 0)
        {
            builder.AppendLine("Regressions:");
            foreach (var regression in evaluation.Regressions)
            {
                builder.AppendLine(
                    string.Format(
                        CultureInfo.InvariantCulture,
                        "  - [{0}] {1}: {2}",
                        regression.Kind,
                        regression.CaseId,
                        FirstLine(regression.Reason)
                    )
                );
            }
        }

        if (evaluation.Promotable.Count > 0)
        {
            builder.AppendLine("Promotable cases:");
            foreach (var item in evaluation.Promotable)
            {
                builder.AppendLine(
                    string.Format(CultureInfo.InvariantCulture, "  - {0}", item.CaseId)
                );
            }
        }

        if (evaluation.KnownShortfalls.Count > 0)
        {
            builder.AppendLine(
                string.Format(
                    CultureInfo.InvariantCulture,
                    "Known shortfalls ({0}):",
                    evaluation.KnownShortfalls.Count
                )
            );
            foreach (var shortfall in evaluation.KnownShortfalls)
            {
                builder.AppendLine(
                    string.Format(
                        CultureInfo.InvariantCulture,
                        "  - {0}: {1}",
                        shortfall.CaseId,
                        FirstLine(shortfall.FailureReason ?? "Failed without reason.")
                    )
                );
            }
        }

        if (excludedCombinations.Count > 0)
        {
            builder.AppendLine(
                string.Format(
                    CultureInfo.InvariantCulture,
                    "Excluded FK combinations ({0}):",
                    excludedCombinations.Count
                )
            );
            foreach (var excluded in excludedCombinations)
            {
                builder.AppendLine(
                    string.Format(CultureInfo.InvariantCulture, "  - {0}", excluded)
                );
            }
        }

        return builder.ToString().TrimEnd();
    }

    public static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "Cohort.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new InvalidOperationException(
            $"Could not locate repository root containing Cohort.slnx from '{AppContext.BaseDirectory}'."
        );
    }

    private static string FirstLine(string text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return string.Empty;
        }

        var newlineIndex = text.IndexOfAny(['\r', '\n']);
        return newlineIndex < 0 ? text : text[..newlineIndex];
    }

    private sealed record CensusReportSummary(
        int TotalExecuted,
        int BaselinePassing,
        int Regressions,
        int Promotable,
        int KnownShortfalls,
        int ExcludedCombinations
    );

    private sealed record CensusShortfallEntry(string CaseId, string FailureReason);

    private sealed record CensusReportDocument(
        int SchemaVersion,
        bool HasRegressions,
        CensusReportSummary Summary,
        IReadOnlyList<string> BaselinePassing,
        IReadOnlyList<CensusRegression> Regressions,
        IReadOnlyList<string> Promotable,
        IReadOnlyList<CensusShortfallEntry> KnownShortfalls,
        IReadOnlyList<string> ExcludedCombinations
    );
}
