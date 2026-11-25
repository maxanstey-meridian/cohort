using System.Globalization;
using System.Text;

namespace Cohort.Tests.Support.Judge;

public sealed record JudgeMismatch(
    string Table,
    string Key,
    string Column,
    string Expected,
    string Actual,
    string Reason
);

public sealed record JudgeResult(IReadOnlyList<JudgeMismatch> Mismatches)
{
    public static JudgeResult Match { get; } = new([]);

    public bool IsMatch => Mismatches.Count == 0;

    public static JudgeResult FromMismatches(IReadOnlyList<JudgeMismatch> mismatches)
    {
        ArgumentNullException.ThrowIfNull(mismatches);
        return mismatches.Count == 0 ? Match : new JudgeResult(mismatches);
    }

    public string FormatDiagnostics()
    {
        if (IsMatch)
        {
            return "Judge matched (0 mismatches).";
        }

        var builder = new StringBuilder();
        builder.AppendLine(
            string.Format(
                CultureInfo.InvariantCulture,
                "Judge detected {0} mismatch(es):",
                Mismatches.Count
            )
        );

        for (var i = 0; i < Mismatches.Count; i++)
        {
            var mismatch = Mismatches[i];
            builder.AppendLine(
                string.Format(
                    CultureInfo.InvariantCulture,
                    "  [{0}] {1} ({2}) column '{3}': expected={4}, actual={5} — {6}",
                    i + 1,
                    mismatch.Table,
                    mismatch.Key,
                    mismatch.Column,
                    mismatch.Expected,
                    mismatch.Actual,
                    mismatch.Reason
                )
            );
        }

        return builder.ToString().TrimEnd();
    }
}
