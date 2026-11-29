using System.Globalization;
using Cohort.Domain;

namespace Cohort.Cli;

internal static class CohortCliFormatter
{
    private static readonly string[] _previewHeaders =
    [
        "Entity",
        "Category",
        "Strategy",
        "WouldAffect",
        "Held",
        "Blocked",
        "Skipped",
        "NullAnchor",
        "Retained",
    ];

    private static readonly bool[] _previewRightAlign =
    [
        false,
        false,
        false,
        true,
        true,
        true,
        true,
        true,
        true,
    ];

    private static readonly string[] _liveHeaders =
    [
        "Entity",
        "Category",
        "Strategy",
        "Affected",
        "Held",
        "Blocked",
        "Skipped",
        "NullAnchor",
        "Retained",
        "Deferred",
    ];

    private static readonly bool[] _liveRightAlign =
    [
        false,
        false,
        false,
        true,
        true,
        true,
        true,
        true,
        true,
        true,
    ];

    internal static void WritePreviewTable(
        TextWriter stdout,
        IReadOnlyList<EntityPreviewCount> counts,
        string? sectionHeader = null
    )
    {
        ArgumentNullException.ThrowIfNull(stdout);
        ArgumentNullException.ThrowIfNull(counts);

        if (!string.IsNullOrWhiteSpace(sectionHeader))
        {
            stdout.WriteLine(sectionHeader);
        }

        if (counts.Count == 0)
        {
            stdout.WriteLine("(no retained entities matched)");
            return;
        }

        var rows = new string[counts.Count][];
        for (var i = 0; i < counts.Count; i++)
        {
            var count = counts[i];
            rows[i] =
            [
                count.EntityType.Name,
                count.Category,
                count.Strategy.ToString(),
                count.WouldAffect.ToString(CultureInfo.InvariantCulture),
                count.HeldCount.ToString(CultureInfo.InvariantCulture),
                count.CurrentlyBlockedCount.ToString(CultureInfo.InvariantCulture),
                count.SkippedCount.ToString(CultureInfo.InvariantCulture),
                count.NullAnchorCount.ToString(CultureInfo.InvariantCulture),
                count.RetainedCount.ToString(CultureInfo.InvariantCulture),
            ];
        }

        WriteTable(stdout, _previewHeaders, _previewRightAlign, rows);
    }

    internal static void WriteLiveTable(
        TextWriter stdout,
        IReadOnlyList<EntitySweepCount> counts,
        string? sectionHeader = null,
        bool? erasureComplete = null
    )
    {
        ArgumentNullException.ThrowIfNull(stdout);
        ArgumentNullException.ThrowIfNull(counts);

        if (!string.IsNullOrWhiteSpace(sectionHeader))
        {
            stdout.WriteLine(sectionHeader);
        }

        if (counts.Count == 0)
        {
            stdout.WriteLine("(no retained entities matched)");
        }
        else
        {
            var rows = new string[counts.Count][];
            for (var i = 0; i < counts.Count; i++)
            {
                var count = counts[i];
                rows[i] =
                [
                    count.EntityType.Name,
                    count.Category,
                    count.Strategy.ToString(),
                    count.Affected.ToString(CultureInfo.InvariantCulture),
                    count.HeldCount.ToString(CultureInfo.InvariantCulture),
                    count.BlockedCount.ToString(CultureInfo.InvariantCulture),
                    count.SkippedCount.ToString(CultureInfo.InvariantCulture),
                    count.NullAnchorCount.ToString(CultureInfo.InvariantCulture),
                    count.RetainedCount.ToString(CultureInfo.InvariantCulture),
                    count.DeferredCount.ToString(CultureInfo.InvariantCulture),
                ];
            }

            WriteTable(stdout, _liveHeaders, _liveRightAlign, rows);
        }

        if (erasureComplete is { } complete)
        {
            stdout.WriteLine(complete ? "Erasure complete: true" : "Erasure complete: false");
        }
    }

    internal static void WriteCaveatsBanner(TextWriter stdout, IReadOnlyList<string> caveats)
    {
        ArgumentNullException.ThrowIfNull(stdout);
        ArgumentNullException.ThrowIfNull(caveats);

        var unique = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var caveat in caveats)
        {
            if (!string.IsNullOrWhiteSpace(caveat) && seen.Add(caveat))
            {
                unique.Add(caveat);
            }
        }

        if (unique.Count == 0)
        {
            return;
        }

        stdout.WriteLine();
        stdout.WriteLine("WARNING / CAVEATS");
        foreach (var caveat in unique)
        {
            stdout.WriteLine($"- {caveat}");
        }
    }

    internal static void WriteEntityFailures(
        TextWriter stderr,
        IReadOnlyList<string> failures,
        string? scopeLabel = null
    )
    {
        ArgumentNullException.ThrowIfNull(stderr);
        ArgumentNullException.ThrowIfNull(failures);

        foreach (var failure in failures)
        {
            if (!string.IsNullOrWhiteSpace(scopeLabel))
            {
                stderr.WriteLine($"[{scopeLabel}] {failure}");
            }
            else
            {
                stderr.WriteLine(failure);
            }
        }
    }

    private static void WriteTable(
        TextWriter stdout,
        string[] headers,
        bool[] rightAlign,
        string[][] rows
    )
    {
        var widths = new int[headers.Length];
        for (var col = 0; col < headers.Length; col++)
        {
            widths[col] = headers[col].Length;
        }

        foreach (var row in rows)
        {
            for (var col = 0; col < headers.Length; col++)
            {
                if (row[col].Length > widths[col])
                {
                    widths[col] = row[col].Length;
                }
            }
        }

        stdout.WriteLine(FormatRow(headers, widths, rightAlign));

        var separator = new string[headers.Length];
        for (var col = 0; col < headers.Length; col++)
        {
            separator[col] = new string('-', widths[col]);
        }

        stdout.WriteLine(string.Join("-+-", separator));

        foreach (var row in rows)
        {
            stdout.WriteLine(FormatRow(row, widths, rightAlign));
        }
    }

    private static string FormatRow(string[] cells, int[] widths, bool[] rightAlign)
    {
        var formatted = new string[cells.Length];
        for (var col = 0; col < cells.Length; col++)
        {
            formatted[col] = rightAlign[col]
                ? cells[col].PadLeft(widths[col])
                : cells[col].PadRight(widths[col]);
        }

        return string.Join(" | ", formatted);
    }
}
