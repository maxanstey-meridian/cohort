using System.Globalization;
using Npgsql;

namespace Cohort.Tests.Support.Judge;

public sealed record ExpectedEntitySummary(
    string EntityId,
    string Category,
    string Strategy,
    long Affected,
    long Held = 0,
    long Blocked = 0,
    long Deferred = 0,
    long NullAnchor = 0,
    IReadOnlyCollection<string>? ExpectedRecordKeys = null
);

public sealed record ExpectedRetentionRun(
    Guid RunId,
    string? TenantId,
    string RunKind,
    string Status,
    bool RequireCompletedAt,
    IReadOnlyList<ExpectedEntitySummary> EntitySummaries
);

public sealed class LedgerJudge
{
    private readonly string _adminConnectionString;

    public LedgerJudge(string adminConnectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(adminConnectionString);
        _adminConnectionString = adminConnectionString;
    }

    public async Task<JudgeResult> VerifyRunAsync(
        string schema,
        ExpectedRetentionRun expected,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        ArgumentNullException.ThrowIfNull(expected);

        await using var connection = new NpgsqlConnection(_adminConnectionString);
        await connection.OpenAsync(cancellationToken);

        var mismatches = new List<JudgeMismatch>();

        await VerifyRunRowAsync(connection, schema, expected, mismatches, cancellationToken);
        await VerifyEntitySummariesAsync(
            connection,
            schema,
            expected,
            mismatches,
            cancellationToken
        );
        await VerifyRunRowsAsync(connection, schema, expected, mismatches, cancellationToken);

        return JudgeResult.FromMismatches(mismatches);
    }

    private static async Task VerifyRunRowAsync(
        NpgsqlConnection connection,
        string schema,
        ExpectedRetentionRun expected,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var tableDisplay = $"{schema}.retention_runs";
        var keyDisplay = $"run_id={expected.RunId}";
        var qualifiedTable =
            $"{TablePostStateJudge.QuoteIdentifier(schema)}.{TablePostStateJudge.QuoteIdentifier("retention_runs")}";

        await using var command = new NpgsqlCommand(
            $"""
            SELECT run_id, tenant_id::text, run_kind, status, started_at, completed_at
            FROM {qualifiedTable}
            WHERE run_id = @runId;
            """,
            connection
        );
        command.Parameters.AddWithValue("runId", expected.RunId);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "*",
                    "retention_runs row present",
                    "row missing",
                    "Expected retention_runs row for run_id, but none was found."
                )
            );
            return;
        }

        var actualTenantId = reader.IsDBNull(1) ? null : reader.GetString(1);
        var actualRunKind = reader.GetString(2);
        var actualStatus = reader.GetString(3);
        var startedAtRaw = reader.IsDBNull(4) ? null : reader.GetValue(4);
        var completedAtRaw = reader.IsDBNull(5) ? null : reader.GetValue(5);

        if (!string.Equals(expected.TenantId, actualTenantId, StringComparison.Ordinal))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "tenant_id",
                    expected.TenantId ?? "null",
                    actualTenantId ?? "null",
                    "Run tenant_id did not match expectation."
                )
            );
        }

        if (!string.Equals(expected.RunKind, actualRunKind, StringComparison.Ordinal))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "run_kind",
                    expected.RunKind,
                    actualRunKind,
                    "Run run_kind did not match expectation."
                )
            );
        }

        if (!string.Equals(expected.Status, actualStatus, StringComparison.Ordinal))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "status",
                    expected.Status,
                    actualStatus,
                    "Run status did not match expectation."
                )
            );
        }

        var hasStartedAt = TablePostStateJudge.TryConvertTimestamp(
            startedAtRaw,
            out var actualStartedAt
        );
        if (!hasStartedAt)
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "started_at",
                    "non-null timestamp",
                    TablePostStateJudge.FormatValue(startedAtRaw),
                    "Expected started_at to be populated."
                )
            );
        }

        if (expected.RequireCompletedAt)
        {
            if (!TablePostStateJudge.TryConvertTimestamp(completedAtRaw, out var actualCompletedAt))
            {
                mismatches.Add(
                    new JudgeMismatch(
                        tableDisplay,
                        keyDisplay,
                        "completed_at",
                        "non-null timestamp",
                        TablePostStateJudge.FormatValue(completedAtRaw),
                        "Expected completed_at to be populated."
                    )
                );
            }
            else if (
                hasStartedAt
                && actualCompletedAt.ToUniversalTime() < actualStartedAt.ToUniversalTime()
            )
            {
                mismatches.Add(
                    new JudgeMismatch(
                        tableDisplay,
                        keyDisplay,
                        "completed_at",
                        $">= {actualStartedAt.ToUniversalTime():O}",
                        $"{actualCompletedAt.ToUniversalTime():O}",
                        "completed_at is earlier than started_at."
                    )
                );
            }
        }
    }

    private static async Task VerifyEntitySummariesAsync(
        NpgsqlConnection connection,
        string schema,
        ExpectedRetentionRun expected,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var tableDisplay = $"{schema}.retention_run_entity_summaries";
        var qualifiedTable =
            $"{TablePostStateJudge.QuoteIdentifier(schema)}.{TablePostStateJudge.QuoteIdentifier("retention_run_entity_summaries")}";

        await using var command = new NpgsqlCommand(
            $"""
            SELECT entity_id::text, category, strategy, affected, held, blocked, deferred, null_anchor
            FROM {qualifiedTable}
            WHERE run_id = @runId;
            """,
            connection
        );
        command.Parameters.AddWithValue("runId", expected.RunId);

        var actualByEntity = new Dictionary<string, ActualEntitySummary>(StringComparer.Ordinal);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var summary = new ActualEntitySummary(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetInt64(3),
                    reader.GetInt64(4),
                    reader.GetInt64(5),
                    reader.GetInt64(6),
                    reader.GetInt64(7)
                );
                if (!actualByEntity.TryAdd(summary.EntityId, summary))
                {
                    mismatches.Add(
                        new JudgeMismatch(
                            tableDisplay,
                            $"run_id={expected.RunId}, entity_id={summary.EntityId}",
                            "entity_id",
                            "1 summary row per (run_id, entity_id)",
                            "duplicate summary row",
                            $"Found duplicate entity summary row for entity '{summary.EntityId}' in run '{expected.RunId}'."
                        )
                    );
                }
            }
        }

        var expectedIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var expectedSummary in expected.EntitySummaries)
        {
            expectedIds.Add(expectedSummary.EntityId);
            var keyDisplay = $"run_id={expected.RunId}, entity_id={expectedSummary.EntityId}";

            if (!actualByEntity.TryGetValue(expectedSummary.EntityId, out var actual))
            {
                mismatches.Add(
                    new JudgeMismatch(
                        tableDisplay,
                        keyDisplay,
                        "*",
                        "entity summary present",
                        "row missing",
                        $"Expected summary row for entity '{expectedSummary.EntityId}', but none was found."
                    )
                );
                continue;
            }

            VerifyStringColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "category",
                expectedSummary.Category,
                actual.Category
            );
            VerifyStringColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "strategy",
                expectedSummary.Strategy,
                actual.Strategy
            );
            VerifyCountColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "affected",
                expectedSummary.Affected,
                actual.Affected
            );
            VerifyCountColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "held",
                expectedSummary.Held,
                actual.Held
            );
            VerifyCountColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "blocked",
                expectedSummary.Blocked,
                actual.Blocked
            );
            VerifyCountColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "deferred",
                expectedSummary.Deferred,
                actual.Deferred
            );
            VerifyCountColumn(
                mismatches,
                tableDisplay,
                keyDisplay,
                "null_anchor",
                expectedSummary.NullAnchor,
                actual.NullAnchor
            );
        }

        foreach (var extraEntityId in actualByEntity.Keys.Where(id => !expectedIds.Contains(id)))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    $"run_id={expected.RunId}, entity_id={extraEntityId}",
                    "*",
                    "no summary row",
                    "unexpected summary row present",
                    $"Found unexpected entity summary row for '{extraEntityId}'."
                )
            );
        }
    }

    private static async Task VerifyRunRowsAsync(
        NpgsqlConnection connection,
        string schema,
        ExpectedRetentionRun expected,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var tableDisplay = $"{schema}.retention_run_rows";
        var qualifiedTable =
            $"{TablePostStateJudge.QuoteIdentifier(schema)}.{TablePostStateJudge.QuoteIdentifier("retention_run_rows")}";

        await using var command = new NpgsqlCommand(
            $"""
            SELECT entity_id::text, record_key
            FROM {qualifiedTable}
            WHERE run_id = @runId;
            """,
            connection
        );
        command.Parameters.AddWithValue("runId", expected.RunId);

        var actualKeysByEntity = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var entityId = reader.GetString(0);
                var recordKey = reader.GetString(1);
                if (!actualKeysByEntity.TryGetValue(entityId, out var keys))
                {
                    keys = new HashSet<string>(StringComparer.Ordinal);
                    actualKeysByEntity[entityId] = keys;
                }

                keys.Add(recordKey);
            }
        }

        if (string.Equals(expected.RunKind, "erasure", StringComparison.OrdinalIgnoreCase))
        {
            var leakedRows = actualKeysByEntity
                .SelectMany(kv => kv.Value.Select(key => $"{kv.Key}:{key}"))
                .OrderBy(item => item, StringComparer.Ordinal)
                .ToList();

            if (leakedRows.Count > 0)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        tableDisplay,
                        $"run_id={expected.RunId}",
                        "record_key",
                        "0 rows (GDPR count-only erasure invariant)",
                        string.Format(
                            CultureInfo.InvariantCulture,
                            "{0} leaked row(s): [{1}]",
                            leakedRows.Count,
                            string.Join(", ", leakedRows)
                        ),
                        "Erasure run must not record subject record keys in retention_run_rows."
                    )
                );
            }

            return;
        }

        var checkedEntities = new HashSet<string>(StringComparer.Ordinal);
        foreach (var expectedSummary in expected.EntitySummaries)
        {
            checkedEntities.Add(expectedSummary.EntityId);
            if (expectedSummary.ExpectedRecordKeys is null)
            {
                continue;
            }

            var expectedKeys = new HashSet<string>(
                expectedSummary.ExpectedRecordKeys,
                StringComparer.Ordinal
            );
            var actualKeys = actualKeysByEntity.TryGetValue(expectedSummary.EntityId, out var found)
                ? found
                : new HashSet<string>(StringComparer.Ordinal);

            var missingKeys = expectedKeys
                .Except(actualKeys, StringComparer.Ordinal)
                .OrderBy(k => k, StringComparer.Ordinal)
                .ToList();
            var extraKeys = actualKeys
                .Except(expectedKeys, StringComparer.Ordinal)
                .OrderBy(k => k, StringComparer.Ordinal)
                .ToList();

            var keyDisplay = $"run_id={expected.RunId}, entity_id={expectedSummary.EntityId}";
            if (missingKeys.Count > 0)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        tableDisplay,
                        keyDisplay,
                        "record_key",
                        string.Join(", ", missingKeys),
                        "missing",
                        "Expected retired record key(s) missing from retention_run_rows."
                    )
                );
            }

            if (extraKeys.Count > 0)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        tableDisplay,
                        keyDisplay,
                        "record_key",
                        "absent",
                        string.Join(", ", extraKeys),
                        "Unexpected extra record key(s) present in retention_run_rows."
                    )
                );
            }
        }

        foreach (
            var (extraEntityId, extraKeys) in actualKeysByEntity.Where(kv =>
                !checkedEntities.Contains(kv.Key)
            )
        )
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    $"run_id={expected.RunId}, entity_id={extraEntityId}",
                    "record_key",
                    "0 rows",
                    string.Join(", ", extraKeys.OrderBy(k => k, StringComparer.Ordinal)),
                    $"Found retention_run_rows entries for unexpected entity '{extraEntityId}'."
                )
            );
        }
    }

    private static void VerifyStringColumn(
        List<JudgeMismatch> mismatches,
        string tableDisplay,
        string keyDisplay,
        string column,
        string expected,
        string actual
    )
    {
        if (!string.Equals(expected, actual, StringComparison.Ordinal))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    column,
                    expected,
                    actual,
                    $"Summary column '{column}' did not match expectation."
                )
            );
        }
    }

    private static void VerifyCountColumn(
        List<JudgeMismatch> mismatches,
        string tableDisplay,
        string keyDisplay,
        string column,
        long expected,
        long actual
    )
    {
        if (expected != actual)
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    column,
                    expected.ToString(CultureInfo.InvariantCulture),
                    actual.ToString(CultureInfo.InvariantCulture),
                    $"Summary count '{column}' did not match expectation."
                )
            );
        }
    }

    private sealed record ActualEntitySummary(
        string EntityId,
        string Category,
        string Strategy,
        long Affected,
        long Held,
        long Blocked,
        long Deferred,
        long NullAnchor
    );
}
