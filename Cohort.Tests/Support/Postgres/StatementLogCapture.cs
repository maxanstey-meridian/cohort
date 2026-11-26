using System.Text;
using System.Text.RegularExpressions;
using Npgsql;

namespace Cohort.Tests.Support.Postgres;

// Hand-rolled over PostgreSQL's server-side `log_statement=all` stderr stream because
// client-side hooks (`DbCommandInterceptor`, `DiagnosticListener`) cannot prove zero wire-level
// SQL was sent on PostgreSQL 14 refusal and miss trigger-emitted server SQL, while
// `pg_stat_statements` aggregates normalized queries without per-connection ordering or
// unparameterized statement attribution.
public sealed partial class StatementLogCapture
{
    private static readonly TimeSpan _defaultReadTimeout = TimeSpan.FromSeconds(10);

    private readonly PostgresContainerFixture _fixture;
    private readonly DateTime _sinceUtc;

    public StatementLogCapture(PostgresContainerFixture fixture)
    {
        ArgumentNullException.ThrowIfNull(fixture);

        _fixture = fixture;
        ApplicationName = $"cohort_probe_{Guid.NewGuid():N}";
        // Subtract a small buffer so Docker's 1-second log timestamp granularity never clips lines.
        _sinceUtc = DateTime.UtcNow.AddSeconds(-5);
    }

    public string ApplicationName { get; }

    public string BuildCapturedConnectionString(string baseConnectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(baseConnectionString);

        var builder = new NpgsqlConnectionStringBuilder(baseConnectionString)
        {
            Pooling = false,
            ApplicationName = ApplicationName,
        };

        return builder.ConnectionString;
    }

    public async Task<IReadOnlyList<string>> ReadStatementsAsync(
        CancellationToken cancellationToken = default
    )
    {
        var sentinel = $"cohort_sentinel_{Guid.NewGuid():N}";
        await EmitSentinelAsync(sentinel, cancellationToken);

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(_defaultReadTimeout);

        string stderr;
        while (true)
        {
            if (timeoutCts.IsCancellationRequested)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw new TimeoutException(
                    $"Timed out after {_defaultReadTimeout} waiting for PostgreSQL statement-log sentinel '{sentinel}'."
                );
            }

            stderr = await _fixture.GetContainerStderrLogsAsync(_sinceUtc, timeoutCts.Token);
            if (stderr.Contains(sentinel, StringComparison.Ordinal))
            {
                break;
            }

            try
            {
                await Task.Delay(10, timeoutCts.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"Timed out after {_defaultReadTimeout} waiting for PostgreSQL statement-log sentinel '{sentinel}'."
                );
            }
        }

        return ParseStatements(stderr, ApplicationName, sentinel);
    }

    private async Task EmitSentinelAsync(string sentinel, CancellationToken cancellationToken)
    {
        var controlBuilder = new NpgsqlConnectionStringBuilder(_fixture.AdminConnectionString)
        {
            Pooling = false,
            ApplicationName = sentinel,
        };

        await using var connection = new NpgsqlConnection(controlBuilder.ConnectionString);
        await connection.OpenAsync(cancellationToken);

        await using var command = new NpgsqlCommand($"SELECT 1 /* {sentinel} */;", connection);
        await command.ExecuteScalarAsync(cancellationToken);
    }

    internal static IReadOnlyList<string> ParseStatements(
        string stderr,
        string applicationName,
        string sentinel
    )
    {
        var statements = new List<string>();
        var prefix = $"{applicationName} | ";
        StringBuilder? current = null;

        var lines = stderr.Split('\n');
        foreach (var rawLine in lines)
        {
            var line = rawLine.TrimEnd('\r');

            if (line.Contains(sentinel, StringComparison.Ordinal))
            {
                break;
            }

            if (current is not null && line.StartsWith('\t'))
            {
                current.Append('\n');
                current.Append(line.AsSpan(1));
                continue;
            }

            if (current is not null)
            {
                statements.Add(current.ToString());
                current = null;
            }

            if (!line.StartsWith(prefix, StringComparison.Ordinal))
            {
                continue;
            }

            var rest = line[prefix.Length..];
            var match = StatementLogLineRegex().Match(rest);
            if (match.Success)
            {
                current = new StringBuilder(match.Groups["sql"].Value);
            }
        }

        if (current is not null)
        {
            statements.Add(current.ToString());
        }

        return statements;
    }

    [GeneratedRegex(
        @"^LOG:\s+(?:statement|execute\s+[^:]+):\s+(?<sql>.*)$",
        RegexOptions.CultureInvariant
    )]
    private static partial Regex StatementLogLineRegex();
}
