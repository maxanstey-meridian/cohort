using System.Diagnostics;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests;

public sealed class OracleProofTests
{
    private const string CalibrationTestsRelativePath =
        "Cohort.Tests/ShortfallPlumbingCalibrationTests.cs";
    private const string TestProjectRelativePath = "Cohort.Tests/Cohort.Tests.csproj";

    [Fact]
    public async Task OracleLedger_OneRowShortfallRoundTrip_ClosesCleanly()
    {
        var ledgerPath = ResolveLedgerPath();
        var repoRoot = FindRepoRoot();
        var tempDir = CreateTempDirectory();

        try
        {
            var caseDir = Path.Combine(tempDir, "case");
            Directory.CreateDirectory(caseDir);

            await WriteOracleCaseSetupAsync(
                caseDir,
                rowId: "ShortfallCalibration_FailsUntilSliceIsImplemented",
                slice: "holds"
            );

            var freezeResult = await RunProcessAsync(
                "node",
                [ledgerPath, "freeze", caseDir, "--words", "phase-1-oracle-proof"],
                repoRoot
            );
            AssertExitCode(freezeResult, 0, "ledger freeze");

            var rowsResult = await RunProcessAsync("node", [ledgerPath, "rows", caseDir], repoRoot);
            AssertExitCode(rowsResult, 0, "ledger rows");

            var sliceFilePath = Path.Combine(caseDir, "holds.oracle.yaml");
            await File.WriteAllTextAsync(
                sliceFilePath,
                """
                kind: cli
                slice: holds
                rows:
                  - id: ShortfallCalibration_FailsUntilSliceIsImplemented
                    status: shortfall
                    when: PlaceAsync is called for a retained row before the holds slice is implemented
                    expect: Returns PlaceHoldOutcome.Placed after inserting the hold row
                    source: ruling
                    shortfall: Phase 0 stub throws NotImplementedException for the holds slice
                    reason: null
                    question: null
                """
            );

            var claimsPath = Path.Combine(tempDir, "claims.yaml");
            await File.WriteAllTextAsync(
                claimsPath,
                """
                claims:
                  - id: ShortfallCalibration_FailsUntilSliceIsImplemented
                    redCondition: Fails if PlaceAsync throws instead of returning PlaceHoldOutcome.Placed
                """
            );

            var validateResult = await RunProcessAsync(
                "node",
                [ledgerPath, "validate", caseDir],
                repoRoot
            );
            AssertExitCode(validateResult, 0, "ledger validate");

            var lockResult = await RunProcessAsync("node", [ledgerPath, "lock", caseDir], repoRoot);
            AssertExitCode(lockResult, 0, "ledger lock");

            var resultsXmlPath = Path.Combine(tempDir, "results.xml");
            var dotnetTestResult = await RunProcessAsync(
                "dotnet",
                [
                    "test",
                    Path.Combine(repoRoot, TestProjectRelativePath),
                    "--no-build",
                    "--filter",
                    "FullyQualifiedName~ShortfallCalibration_FailsUntilSliceIsImplemented",
                    "--logger",
                    $"junit;LogFilePath={resultsXmlPath};MethodFormat=Default;FailureBodyFormat=Verbose",
                ],
                repoRoot
            );
            dotnetTestResult
                .ExitCode.Should()
                .NotBe(
                    0,
                    "the shortfall calibration test must fail until the holds slice is implemented"
                );
            File.Exists(resultsXmlPath)
                .Should()
                .BeTrue("dotnet test with JunitXml.TestLogger must emit results.xml");

            var calibrationTestsPath = Path.Combine(repoRoot, CalibrationTestsRelativePath);
            var ingestResult = await RunProcessAsync(
                "node",
                [ledgerPath, "results", caseDir, resultsXmlPath, "--tests", calibrationTestsPath],
                repoRoot
            );
            AssertExitCode(ingestResult, 0, "ledger results");

            var verifyResult = await RunProcessAsync(
                "node",
                [ledgerPath, "verify", caseDir, claimsPath],
                repoRoot
            );
            AssertExitCode(verifyResult, 0, "ledger verify");

            var openResult = await RunProcessAsync("node", [ledgerPath, "open", caseDir], repoRoot);
            AssertExitCode(openResult, 0, "ledger open");
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task OracleLedger_ShortfallRowPassingInJunit_FailsResultsCheck()
    {
        var ledgerPath = ResolveLedgerPath();
        var repoRoot = FindRepoRoot();
        var tempDir = CreateTempDirectory();

        try
        {
            var caseDir = Path.Combine(tempDir, "case");
            Directory.CreateDirectory(caseDir);

            await WriteOracleCaseSetupAsync(
                caseDir,
                rowId: "NormalTest_PassesUnderDefaultFilter",
                slice: "holds"
            );

            var freezeResult = await RunProcessAsync(
                "node",
                [ledgerPath, "freeze", caseDir, "--words", "phase-1-oracle-proof-colour-mismatch"],
                repoRoot
            );
            AssertExitCode(freezeResult, 0, "ledger freeze");

            var rowsResult = await RunProcessAsync("node", [ledgerPath, "rows", caseDir], repoRoot);
            AssertExitCode(rowsResult, 0, "ledger rows");

            var sliceFilePath = Path.Combine(caseDir, "holds.oracle.yaml");
            await File.WriteAllTextAsync(
                sliceFilePath,
                """
                kind: cli
                slice: holds
                rows:
                  - id: NormalTest_PassesUnderDefaultFilter
                    status: shortfall
                    when: HoldGuard.SqlState is read on a passing test marked shortfall
                    expect: Returns CH001
                    source: ruling
                    shortfall: Deliberate mismatch to prove ledger rejects green shortfall rows
                    reason: null
                    question: null
                """
            );

            var validateResult = await RunProcessAsync(
                "node",
                [ledgerPath, "validate", caseDir],
                repoRoot
            );
            AssertExitCode(validateResult, 0, "ledger validate");

            var lockResult = await RunProcessAsync("node", [ledgerPath, "lock", caseDir], repoRoot);
            AssertExitCode(lockResult, 0, "ledger lock");

            var resultsXmlPath = Path.Combine(tempDir, "results.xml");
            var dotnetTestResult = await RunProcessAsync(
                "dotnet",
                [
                    "test",
                    Path.Combine(repoRoot, TestProjectRelativePath),
                    "--no-build",
                    "--filter",
                    "FullyQualifiedName~NormalTest_PassesUnderDefaultFilter",
                    "--logger",
                    $"junit;LogFilePath={resultsXmlPath};MethodFormat=Default;FailureBodyFormat=Verbose",
                ],
                repoRoot
            );
            AssertExitCode(dotnetTestResult, 0, "dotnet test (passing calibration test)");
            File.Exists(resultsXmlPath)
                .Should()
                .BeTrue("dotnet test with JunitXml.TestLogger must emit results.xml");

            var calibrationTestsPath = Path.Combine(repoRoot, CalibrationTestsRelativePath);
            var ingestResult = await RunProcessAsync(
                "node",
                [ledgerPath, "results", caseDir, resultsXmlPath, "--tests", calibrationTestsPath],
                repoRoot
            );
            ingestResult
                .ExitCode.Should()
                .NotBe(0, "ledger results must reject a passing test marked as shortfall");
            ingestResult
                .StdErr.Should()
                .Contain(
                    "expected red, got green",
                    $"stderr was:\n{ingestResult.StdErr}\nstdout was:\n{ingestResult.StdOut}"
                );
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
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

    private static string CreateTempDirectory()
    {
        var path = Path.Combine(Path.GetTempPath(), $"cohort-oracle-proof-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        return path;
    }

    private static async Task WriteOracleCaseSetupAsync(string caseDir, string rowId, string slice)
    {
        var confPath = Path.Combine(caseDir, "oracle.conf.json");
        await File.WriteAllTextAsync(confPath, """{"kind":"cli","rows":["node","rows.mjs"]}""");

        var rowsScriptPath = Path.Combine(caseDir, "rows.mjs");
        await File.WriteAllTextAsync(
            rowsScriptPath,
            $$"""console.log(JSON.stringify({ id: "{{rowId}}", slice: "{{slice}}" }));"""
        );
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
        string workingDirectory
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

        using var process = Process.Start(startInfo)
            ?? throw new InvalidOperationException($"Failed to start process '{fileName}'.");

        var stdOutTask = process.StandardOutput.ReadToEndAsync();
        var stdErrTask = process.StandardError.ReadToEndAsync();

        await process.WaitForExitAsync();

        var stdOut = await stdOutTask;
        var stdErr = await stdErrTask;

        return new ProcessResult(process.ExitCode, stdOut, stdErr);
    }

    private sealed record ProcessResult(int ExitCode, string StdOut, string StdErr);
}
