using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests;

public sealed partial class OracleRowsDiscovererTests
{
    private static readonly (string ArrayName, string Prefix)[] _capabilityArrays =
    [
        ("strategies", "cap_strategy_"),
        ("fkActions", "cap_fk_"),
        ("efMappings", "cap_ef_"),
        ("softDeleteShapes", "cap_soft_delete_"),
        ("runtimeModes", "cap_runtime_"),
        ("readinessRefusals", "cap_readiness_"),
    ];

    [Fact]
    public async Task RowsDiscoverer_ProducesDeterministicCollisionFreeInventoryAcrossAllNineSlices()
    {
        var repoRoot = FindRepoRoot();
        var caseDir = Path.Combine(repoRoot, "__oracle__", "cohort");
        var rowsScriptPath = Path.Combine(caseDir, "rows.cs");

        var firstRun = await RunProcessAsync(
            "dotnet",
            ["run", rowsScriptPath, caseDir],
            repoRoot,
            environmentOverrides: new Dictionary<string, string?> { ["COHORT_REPO_ROOT"] = null }
        );
        AssertExitCode(firstRun, 0, "first rows.cs run");

        var secondRun = await RunProcessAsync(
            "dotnet",
            ["run", rowsScriptPath, caseDir],
            repoRoot,
            environmentOverrides: new Dictionary<string, string?> { ["COHORT_REPO_ROOT"] = null }
        );
        AssertExitCode(secondRun, 0, "second rows.cs run");

        secondRun
            .StdOut.Should()
            .Be(firstRun.StdOut, "rows.cs must emit byte-for-byte deterministic JSONL");

        var rawLines = firstRun
            .StdOut.Replace("\r\n", "\n", StringComparison.Ordinal)
            .TrimEnd('\n')
            .Split('\n');
        rawLines.Should().NotBeEmpty("rows.cs must emit at least one JSONL row");

        var rows = new List<DiscoveredRow>(rawLines.Length);
        foreach (var line in rawLines)
        {
            line.Should().NotBeNullOrWhiteSpace("every stdout line must be a JSON object");

            using var doc = JsonDocument.Parse(line);
            var element = doc.RootElement;
            element.ValueKind.Should().Be(JsonValueKind.Object);

            var id = ReadRequiredString(element, "id");
            var slice = ReadRequiredString(element, "slice");
            var where = ReadRequiredString(element, "where");

            RowIdPattern().IsMatch(id).Should().BeTrue($"row id '{id}' must match ^[a-z0-9_]+$");

            rows.Add(new DiscoveredRow(id, slice, where));
        }

        var allIds = rows.Select(static row => row.Id).ToList();
        allIds.Should().OnlyHaveUniqueItems("discovered row IDs must not contain duplicates");

        var normalizedIds = rows.Select(static row => NormalizeLedgerId(row.Id)).ToList();
        normalizedIds
            .Should()
            .OnlyHaveUniqueItems("discovered row IDs must not collide under ledger normalization");

        var (canonicalSlices, expectedCapabilityRows) = ReadCapabilitiesMetadata(repoRoot);
        var expectedRulingRows = ReadRulingRows(repoRoot);

        canonicalSlices.Should().HaveCount(9);
        foreach (var row in rows)
        {
            canonicalSlices
                .Should()
                .Contain(row.Slice, $"row '{row.Id}' references unknown slice '{row.Slice}'");
        }

        var slicesWithRows = rows.Select(static row => row.Slice).Distinct(StringComparer.Ordinal);
        slicesWithRows
            .Should()
            .BeEquivalentTo(canonicalSlices, "all 9 canonical slices must have at least 1 row");

        rows.Count.Should().BeInRange(120, 220);

        var rowsById = rows.ToDictionary(static row => row.Id, StringComparer.Ordinal);
        foreach (var expectedRuling in expectedRulingRows)
        {
            rowsById
                .Should()
                .ContainKey(
                    expectedRuling.Id,
                    $"every ruling in docs/rulings.json must be emitted as '{expectedRuling.Id}'"
                );
            rowsById[expectedRuling.Id]
                .Should()
                .Be(
                    expectedRuling,
                    $"ruling row '{expectedRuling.Id}' must match slice and where from docs/rulings.json"
                );
        }

        foreach (var expectedCapability in expectedCapabilityRows)
        {
            rowsById
                .Should()
                .ContainKey(
                    expectedCapability.Id,
                    $"every capability in docs/capabilities.json must be emitted as '{expectedCapability.Id}'"
                );
            rowsById[expectedCapability.Id]
                .Should()
                .Be(
                    expectedCapability,
                    $"capability row '{expectedCapability.Id}' must match slice and where from docs/capabilities.json"
                );
        }

        var apiRows = rows.Where(static r => r.Id.StartsWith("api_", StringComparison.Ordinal))
            .ToList();
        foreach (var apiRow in apiRows)
        {
            apiRow
                .Where.Should()
                .StartWith(
                    "Cohort/",
                    $"API row '{apiRow.Id}' must point to a repo-relative path under Cohort/"
                );
            apiRow
                .Where.Should()
                .EndWith(".cs", $"API row '{apiRow.Id}' must point to a C# source file");
            apiRow
                .Where.Should()
                .NotContain("\\", $"API row '{apiRow.Id}' must use forward slashes in where");
            File.Exists(Path.Combine(repoRoot, apiRow.Where))
                .Should()
                .BeTrue($"API row '{apiRow.Id}' where path '{apiRow.Where}' must exist on disk");
        }

        rows.Count(static r => r.Id.StartsWith("api_attr_", StringComparison.Ordinal))
            .Should()
            .Be(11, "all 11 public attributes must be discovered");
        rows.Count(static r => r.Id.StartsWith("api_enum_", StringComparison.Ordinal))
            .Should()
            .Be(21, "all 21 public enum members must be discovered");
        rows.Count(static r => r.Id.StartsWith("api_port_", StringComparison.Ordinal))
            .Should()
            .Be(14, "all 14 public interface port members must be discovered");
        rows.Count(static r => r.Id.StartsWith("api_opt_", StringComparison.Ordinal))
            .Should()
            .Be(10, "all 10 CohortOptionsBuilder members must be discovered");
        rows.Count(static r => r.Id.StartsWith("api_ext_", StringComparison.Ordinal))
            .Should()
            .Be(12, "all 12 public extension/factory/guard members must be discovered");
        rows.Count(static r => r.Id.StartsWith("api_type_", StringComparison.Ordinal))
            .Should()
            .Be(15, "all 15 public type entry points must be discovered");

        DiscoveredRow[] expectedConcreteRows =
        [
            new(
                "api_ext_service_collection_extensions_add_cohort",
                "readiness",
                "Cohort/Hosting/ServiceCollectionExtensions.cs"
            ),
            new(
                "api_ext_service_collection_extensions_add_cohort_worker",
                "worker",
                "Cohort/Hosting/ServiceCollectionExtensions.cs"
            ),
            new(
                "api_ext_service_collection_extensions_add_retirement_step",
                "sweep-strategies",
                "Cohort/Hosting/ServiceCollectionExtensions.cs"
            ),
            new("api_attr_retain", "readiness", "Cohort/Abstractions/RetainAttribute.cs"),
            new(
                "api_port_retention_holds_place_async",
                "holds",
                "Cohort/Abstractions/IRetentionHolds.cs"
            ),
            new("api_opt_multi_tenant", "readiness", "Cohort/Hosting/CohortOptionsBuilder.cs"),
            new(
                "api_type_cohort_readiness_exception",
                "readiness",
                "Cohort/Abstractions/CohortReadinessException.cs"
            ),
            new("ruling_host_deletes", "host-delete", "docs/rulings.json#ruling-host-deletes"),
            new(
                "cap_fk_set_null_cols",
                "fk-graph",
                "docs/capabilities.json#fkActions.set-null-cols"
            ),
        ];

        foreach (var expected in expectedConcreteRows)
        {
            rowsById
                .Should()
                .ContainKey(expected.Id, $"expected concrete row '{expected.Id}' to be emitted");
            rowsById[expected.Id]
                .Should()
                .Be(expected, $"concrete row '{expected.Id}' must match expected slice and where");
        }
    }

    [Fact]
    public async Task RowsDiscoverer_IntegratesWithOracleLedgerDraftMode()
    {
        var ledgerPath = ResolveLedgerPath();
        var repoRoot = FindRepoRoot();
        var sourceCaseDir = Path.Combine(repoRoot, "__oracle__", "cohort");
        var tempCaseDir = CreateTempDirectory("cohort-rows-draft");

        try
        {
            File.Copy(
                Path.Combine(sourceCaseDir, "oracle.conf.json"),
                Path.Combine(tempCaseDir, "oracle.conf.json")
            );
            File.Copy(Path.Combine(sourceCaseDir, "rows.cs"), Path.Combine(tempCaseDir, "rows.cs"));
            // Pin the same .NET SDK as the repo so tempCaseDir outside the tree
            // does not roll forward to a newer host SDK under dotnet test.
            File.Copy(
                Path.Combine(repoRoot, "global.json"),
                Path.Combine(tempCaseDir, "global.json")
            );

            var result = await RunProcessAsync(
                "node",
                [ledgerPath, "rows", tempCaseDir, "--draft"],
                repoRoot,
                environmentOverrides: new Dictionary<string, string?>
                {
                    ["COHORT_REPO_ROOT"] = repoRoot,
                }
            );
            AssertExitCode(result, 0, "ledger rows --draft");

            var (canonicalSlices, _) = ReadCapabilitiesMetadata(repoRoot);
            foreach (var slice in canonicalSlices)
            {
                var stubPath = Path.Combine(tempCaseDir, $"{slice}.oracle.yaml");
                File.Exists(stubPath)
                    .Should()
                    .BeTrue($"ledger rows --draft must create '{slice}.oracle.yaml'");

                var content = await File.ReadAllTextAsync(stubPath);
                content
                    .Should()
                    .NotBeNullOrWhiteSpace($"'{slice}.oracle.yaml' stub must not be empty");
            }
        }
        finally
        {
            DeleteDirectoryIfExists(tempCaseDir);
        }
    }

    [Fact]
    public async Task RowsDiscoverer_FailsLoudlyOnMissingOrInvalidSource()
    {
        var repoRoot = FindRepoRoot();
        var rowsScriptPath = Path.Combine(repoRoot, "__oracle__", "cohort", "rows.cs");

        await AssertNegativeCaseAsync(
            repoRoot,
            rowsScriptPath,
            "unknown-slice-in-rulings",
            mutateTempRepo: async tempRepo =>
            {
                var rulingsPath = Path.Combine(tempRepo, "docs", "rulings.json");
                var text = await File.ReadAllTextAsync(rulingsPath);
                var updated = text.Replace(
                    "\"slice\": \"readiness\"",
                    "\"slice\": \"nonexistent-slice\"",
                    StringComparison.Ordinal
                );
                updated
                    .Should()
                    .NotBe(text, "test setup must actually corrupt a slice in rulings.json");
                await File.WriteAllTextAsync(rulingsPath, updated);
            },
            expectedDiagnosticSubstring: "nonexistent-slice"
        );

        await AssertNegativeCaseAsync(
            repoRoot,
            rowsScriptPath,
            "missing-capabilities-json",
            mutateTempRepo: tempRepo =>
            {
                File.Delete(Path.Combine(tempRepo, "docs", "capabilities.json"));
                return Task.CompletedTask;
            },
            expectedDiagnosticSubstring: "capabilities.json"
        );

        await AssertNegativeCaseAsync(
            repoRoot,
            rowsScriptPath,
            "missing-public-api-md",
            mutateTempRepo: tempRepo =>
            {
                File.Delete(Path.Combine(tempRepo, "docs", "public-api.md"));
                return Task.CompletedTask;
            },
            expectedDiagnosticSubstring: "public-api.md"
        );

        await AssertNegativeCaseAsync(
            repoRoot,
            rowsScriptPath,
            "missing-cohort-dir",
            mutateTempRepo: tempRepo =>
            {
                Directory.Delete(Path.Combine(tempRepo, "Cohort"), recursive: true);
                return Task.CompletedTask;
            },
            expectedDiagnosticSubstring: "Cohort"
        );

        await AssertNegativeCaseAsync(
            repoRoot,
            rowsScriptPath,
            "undocumented-public-type-drift",
            mutateTempRepo: async tempRepo =>
            {
                var probePath = Path.Combine(
                    tempRepo,
                    "Cohort",
                    "Abstractions",
                    "UndocumentedDriftProbe.cs"
                );
                await File.WriteAllTextAsync(
                    probePath,
                    """
                    namespace Cohort.Domain;

                    public sealed class UndocumentedDriftProbe
                    {
                    }
                    """
                );
            },
            expectedDiagnosticSubstring: "UndocumentedDriftProbe"
        );

        await AssertNegativeCaseAsync(
            repoRoot,
            rowsScriptPath,
            "normalized-id-collision",
            mutateTempRepo: async tempRepo =>
            {
                var rulingsPath = Path.Combine(tempRepo, "docs", "rulings.json");
                await File.WriteAllTextAsync(
                    rulingsPath,
                    """
                    {
                      "schemaVersion": 1,
                      "rulings": [
                        {
                          "id": "ruling-foo-bar",
                          "slice": "readiness",
                          "title": "Collision probe A",
                          "summary": "First colliding ruling",
                          "rule": "First colliding ruling"
                        },
                        {
                          "id": "ruling-foobar",
                          "slice": "readiness",
                          "title": "Collision probe B",
                          "summary": "Second colliding ruling",
                          "rule": "Second colliding ruling"
                        }
                      ]
                    }
                    """
                );
            },
            expectedDiagnosticSubstring: "collision"
        );
    }

    private static async Task AssertNegativeCaseAsync(
        string repoRoot,
        string rowsScriptPath,
        string caseName,
        Func<string, Task> mutateTempRepo,
        string expectedDiagnosticSubstring
    )
    {
        var tempRepo = CreateTempRepoCopy(repoRoot, caseName);
        try
        {
            await mutateTempRepo(tempRepo);

            var result = await RunProcessAsync(
                "dotnet",
                ["run", rowsScriptPath],
                repoRoot,
                environmentOverrides: new Dictionary<string, string?>
                {
                    ["COHORT_REPO_ROOT"] = tempRepo,
                }
            );

            result
                .ExitCode.Should()
                .NotBe(
                    0,
                    $"negative case '{caseName}' must exit non-zero.\nSTDOUT:\n{result.StdOut}\nSTDERR:\n{result.StdErr}"
                );
            result
                .StdErr.Should()
                .NotBeNullOrWhiteSpace(
                    $"negative case '{caseName}' must write a diagnostic to stderr"
                );
            result
                .StdErr.Should()
                .ContainEquivalentOf(
                    expectedDiagnosticSubstring,
                    $"negative case '{caseName}' stderr should explain the failure.\nSTDERR:\n{result.StdErr}"
                );
        }
        finally
        {
            DeleteDirectoryIfExists(tempRepo);
        }
    }

    private static string CreateTempRepoCopy(string repoRoot, string caseName)
    {
        var tempRepo = CreateTempDirectory($"cohort-rows-neg-{caseName}");

        File.Copy(Path.Combine(repoRoot, "Cohort.slnx"), Path.Combine(tempRepo, "Cohort.slnx"));

        var tempDocs = Path.Combine(tempRepo, "docs");
        Directory.CreateDirectory(tempDocs);
        File.Copy(
            Path.Combine(repoRoot, "docs", "rulings.json"),
            Path.Combine(tempDocs, "rulings.json")
        );
        File.Copy(
            Path.Combine(repoRoot, "docs", "capabilities.json"),
            Path.Combine(tempDocs, "capabilities.json")
        );
        File.Copy(
            Path.Combine(repoRoot, "docs", "public-api.md"),
            Path.Combine(tempDocs, "public-api.md")
        );

        CopyDirectoryExcludingBuildOutputs(
            Path.Combine(repoRoot, "Cohort"),
            Path.Combine(tempRepo, "Cohort")
        );

        return tempRepo;
    }

    private static void CopyDirectoryExcludingBuildOutputs(string sourceDir, string destDir)
    {
        Directory.CreateDirectory(destDir);

        foreach (var filePath in Directory.EnumerateFiles(sourceDir))
        {
            var destFile = Path.Combine(destDir, Path.GetFileName(filePath));
            File.Copy(filePath, destFile);
        }

        foreach (var subDir in Directory.EnumerateDirectories(sourceDir))
        {
            var dirName = Path.GetFileName(subDir);
            if (
                dirName.Equals("bin", StringComparison.OrdinalIgnoreCase)
                || dirName.Equals("obj", StringComparison.OrdinalIgnoreCase)
            )
            {
                continue;
            }

            CopyDirectoryExcludingBuildOutputs(subDir, Path.Combine(destDir, dirName));
        }
    }

    private static (
        HashSet<string> CanonicalSlices,
        List<DiscoveredRow> ExpectedCapabilityRows
    ) ReadCapabilitiesMetadata(string repoRoot)
    {
        var path = Path.Combine(repoRoot, "docs", "capabilities.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var root = document.RootElement;

        var slices = new HashSet<string>(StringComparer.Ordinal);
        foreach (var slice in root.GetProperty("slices").EnumerateArray())
        {
            slices.Add(ReadRequiredString(slice, "id"));
        }

        var expectedRows = new List<DiscoveredRow>();
        foreach (var (arrayName, prefix) in _capabilityArrays)
        {
            foreach (var entry in root.GetProperty(arrayName).EnumerateArray())
            {
                var rawId = ReadRequiredString(entry, "id");
                var slice = ReadRequiredString(entry, "slice");
                expectedRows.Add(
                    new DiscoveredRow(
                        prefix + ToSnakeCase(rawId),
                        slice,
                        $"docs/capabilities.json#{arrayName}.{rawId}"
                    )
                );
            }
        }

        return (slices, expectedRows);
    }

    private static List<DiscoveredRow> ReadRulingRows(string repoRoot)
    {
        var path = Path.Combine(repoRoot, "docs", "rulings.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var root = document.RootElement;

        var expectedRows = new List<DiscoveredRow>();
        foreach (var ruling in root.GetProperty("rulings").EnumerateArray())
        {
            var rawId = ReadRequiredString(ruling, "id");
            var slice = ReadRequiredString(ruling, "slice");
            var trimmed = rawId.StartsWith("ruling-", StringComparison.Ordinal)
                ? rawId["ruling-".Length..]
                : rawId;
            expectedRows.Add(
                new DiscoveredRow(
                    "ruling_" + ToSnakeCase(trimmed),
                    slice,
                    $"docs/rulings.json#{rawId}"
                )
            );
        }

        return expectedRows;
    }

    private static string ReadRequiredString(JsonElement element, string propertyName)
    {
        element
            .TryGetProperty(propertyName, out var property)
            .Should()
            .BeTrue($"expected property '{propertyName}'");
        property.ValueKind.Should().Be(JsonValueKind.String);
        var value = property.GetString();
        value.Should().NotBeNullOrWhiteSpace($"property '{propertyName}' must not be blank");
        return value!;
    }

    private static string ToSnakeCase(string input)
    {
        var builder = new StringBuilder(input.Length + 8);

        for (var i = 0; i < input.Length; i++)
        {
            var ch = input[i];
            if (ch == '-')
            {
                builder.Append('_');
                continue;
            }

            if (char.IsUpper(ch))
            {
                if (i > 0)
                {
                    var prev = input[i - 1];
                    var nextIsLower = i + 1 < input.Length && char.IsLower(input[i + 1]);
                    if (
                        char.IsLower(prev)
                        || char.IsDigit(prev)
                        || (char.IsUpper(prev) && nextIsLower)
                    )
                    {
                        builder.Append('_');
                    }
                }

                builder.Append(char.ToLowerInvariant(ch));
            }
            else
            {
                builder.Append(char.ToLowerInvariant(ch));
            }
        }

        return builder.ToString();
    }

    private static string NormalizeLedgerId(string id)
    {
        var builder = new StringBuilder(id.Length);
        foreach (var ch in id)
        {
            if (char.IsAsciiLetterOrDigit(ch))
            {
                builder.Append(char.ToLowerInvariant(ch));
            }
        }

        return builder.ToString();
    }

    private static string ResolveLedgerPath()
    {
        var envOverride = Environment.GetEnvironmentVariable("ORACLE_LEDGER_PATH");
        var candidate = !string.IsNullOrWhiteSpace(envOverride)
            ? envOverride
            : Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.UserProfile),
                ".gemini",
                "config",
                "skills",
                "oracle",
                "scripts",
                "ledger.mjs"
            );

        File.Exists(candidate)
            .Should()
            .BeTrue(
                $"oracle ledger script must exist at '{candidate}' (set ORACLE_LEDGER_PATH to override)"
            );

        return candidate;
    }

    private static string FindRepoRoot()
    {
        var current = new DirectoryInfo(AppContext.BaseDirectory);
        while (current is not null)
        {
            if (File.Exists(Path.Combine(current.FullName, "Cohort.slnx")))
            {
                return current.FullName;
            }

            current = current.Parent;
        }

        throw new InvalidOperationException(
            $"Could not locate Cohort.slnx walking upward from '{AppContext.BaseDirectory}'."
        );
    }

    private static string CreateTempDirectory(string prefix)
    {
        var path = Path.Combine(Path.GetTempPath(), $"{prefix}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        return path;
    }

    private static void DeleteDirectoryIfExists(string path)
    {
        if (Directory.Exists(path))
        {
            Directory.Delete(path, recursive: true);
        }
    }

    private static void AssertExitCode(ProcessResult result, int expected, string label)
    {
        result
            .ExitCode.Should()
            .Be(
                expected,
                $"{label} exited with {result.ExitCode}.\nSTDOUT:\n{result.StdOut}\nSTDERR:\n{result.StdErr}"
            );
    }

    private static async Task<ProcessResult> RunProcessAsync(
        string fileName,
        IReadOnlyList<string> arguments,
        string workingDirectory,
        IReadOnlyDictionary<string, string?>? environmentOverrides = null
    )
    {
        var startInfo = new ProcessStartInfo
        {
            FileName = fileName,
            WorkingDirectory = workingDirectory,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };

        foreach (var argument in arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }

        if (environmentOverrides is not null)
        {
            foreach (var (key, value) in environmentOverrides)
            {
                if (value is null)
                {
                    startInfo.Environment.Remove(key);
                }
                else
                {
                    startInfo.Environment[key] = value;
                }
            }
        }

        using var process = Process.Start(startInfo)
            ?? throw new InvalidOperationException($"Failed to start process '{fileName}'.");

        var stdOutTask = process.StandardOutput.ReadToEndAsync();
        var stdErrTask = process.StandardError.ReadToEndAsync();

        await process.WaitForExitAsync();

        var stdOut = await stdOutTask;
        var stdErr = await stdErrTask;

        return new ProcessResult(process.ExitCode, stdOut, stdErr);
    }

    [GeneratedRegex("^[a-z0-9_]+$", RegexOptions.CultureInvariant)]
    private static partial Regex RowIdPattern();

    private sealed record DiscoveredRow(string Id, string Slice, string Where);

    private sealed record ProcessResult(int ExitCode, string StdOut, string StdErr);
}
