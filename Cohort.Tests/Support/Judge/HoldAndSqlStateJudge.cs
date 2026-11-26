using System.Globalization;
using Npgsql;

namespace Cohort.Tests.Support.Judge;

public sealed class HoldAndSqlStateJudge
{
    public const string DefaultBlockedSqlState = "CH001";

    private readonly string _adminConnectionString;

    public HoldAndSqlStateJudge(string adminConnectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(adminConnectionString);
        _adminConnectionString = adminConnectionString;
    }

    public async Task<JudgeResult> VerifyActiveHoldAsync(
        string schema,
        Guid holdId,
        string? expectedEntityId = null,
        string? expectedRecordKey = null,
        string? expectedTenantId = null,
        string? expectedReason = null,
        DateTimeOffset? asOf = null,
        bool requireNullTenantId = false,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        if (expectedTenantId is not null && requireNullTenantId)
        {
            throw new ArgumentException(
                "Cannot specify both expectedTenantId and requireNullTenantId.",
                nameof(requireNullTenantId)
            );
        }

        var tableDisplay = $"{schema}.retention_holds";
        var keyDisplay = $"hold_id={holdId}";
        var hold = await ReadHoldAsync(schema, holdId, cancellationToken);

        if (hold is null)
        {
            return JudgeResult.FromMismatches([
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "*",
                    "active hold present",
                    "hold missing",
                    "Expected active hold row in retention_holds, but no row was found."
                ),
            ]);
        }

        var mismatches = new List<JudgeMismatch>();

        if (hold.RemovedAt is not null)
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "removed_at",
                    "null",
                    TablePostStateJudge.FormatValue(hold.RemovedAt),
                    "Expected hold to be active (removed_at IS NULL), but removed_at is populated."
                )
            );
        }

        var effectiveAsOf = asOf ?? DateTimeOffset.UtcNow;
        if (hold.ExpiresAt is { } exp && exp <= effectiveAsOf)
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "expires_at",
                    $"null or > {TablePostStateJudge.FormatValue(effectiveAsOf)}",
                    TablePostStateJudge.FormatValue(exp),
                    "Expected hold to be active (unexpired), but expires_at is at or before asOf."
                )
            );
        }

        if (requireNullTenantId && hold.TenantId is not null)
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "tenant_id",
                    "null",
                    hold.TenantId,
                    "Expected single-tenant hold to have tenant_id IS NULL, but tenant_id is populated."
                )
            );
        }

        VerifyOptionalField(
            mismatches,
            tableDisplay,
            keyDisplay,
            "entity_id",
            expectedEntityId,
            hold.EntityId
        );
        VerifyOptionalField(
            mismatches,
            tableDisplay,
            keyDisplay,
            "record_key",
            expectedRecordKey,
            hold.RecordKey
        );
        VerifyOptionalField(
            mismatches,
            tableDisplay,
            keyDisplay,
            "tenant_id",
            expectedTenantId,
            hold.TenantId
        );
        VerifyOptionalField(
            mismatches,
            tableDisplay,
            keyDisplay,
            "reason",
            expectedReason,
            hold.Reason
        );

        return JudgeResult.FromMismatches(mismatches);
    }

    public async Task<JudgeResult> VerifyRemovedHoldAsync(
        string schema,
        Guid holdId,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);

        var tableDisplay = $"{schema}.retention_holds";
        var keyDisplay = $"hold_id={holdId}";
        var hold = await ReadHoldAsync(schema, holdId, cancellationToken);

        if (hold is null)
        {
            return JudgeResult.FromMismatches([
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "*",
                    "removed hold present",
                    "hold missing",
                    "Expected removed hold row in retention_holds, but no row was found."
                ),
            ]);
        }

        var mismatches = new List<JudgeMismatch>();

        if (hold.RemovedAt is null)
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    "removed_at",
                    "non-null timestamp",
                    "null",
                    "Expected hold to be removed (removed_at IS NOT NULL), but removed_at is null."
                )
            );
        }

        return JudgeResult.FromMismatches(mismatches);
    }

    public async Task<JudgeResult> AssertStatementBlockedWithSqlStateAsync(
        string connectionString,
        string sql,
        string? verificationSchema = null,
        string? verificationTable = null,
        IReadOnlyDictionary<string, object?>? targetRowKey = null,
        string expectedSqlState = DefaultBlockedSqlState,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedSqlState);

        var targetDisplay =
            verificationSchema is not null && verificationTable is not null
                ? $"{verificationSchema}.{verificationTable}"
                : "<statement>";
        var keyDisplay = targetRowKey is not null
            ? TablePostStateJudge.FormatKey(targetRowKey)
            : "<statement>";

        var mismatches = new List<JudgeMismatch>();

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand(sql, connection);

            try
            {
                await command.ExecuteNonQueryAsync(cancellationToken);
                mismatches.Add(
                    new JudgeMismatch(
                        targetDisplay,
                        keyDisplay,
                        "SQLSTATE",
                        expectedSqlState,
                        "statement succeeded",
                        $"Expected statement to fail with SQLSTATE '{expectedSqlState}', but it succeeded."
                    )
                );
            }
            catch (PostgresException ex)
            {
                if (!string.Equals(ex.SqlState, expectedSqlState, StringComparison.Ordinal))
                {
                    mismatches.Add(
                        new JudgeMismatch(
                            targetDisplay,
                            keyDisplay,
                            "SQLSTATE",
                            expectedSqlState,
                            ex.SqlState,
                            $"Statement failed with unexpected SQLSTATE '{ex.SqlState}': {ex.MessageText}"
                        )
                    );
                }
            }
        }

        if (
            verificationSchema is not null
            && verificationTable is not null
            && targetRowKey is not null
        )
        {
            await using var adminConnection = new NpgsqlConnection(_adminConnectionString);
            await adminConnection.OpenAsync(cancellationToken);

            var qualifiedTable =
                $"{TablePostStateJudge.QuoteIdentifier(verificationSchema)}.{TablePostStateJudge.QuoteIdentifier(verificationTable)}";
            var survivingCount = await TablePostStateJudge.CountMatchingRowsAsync(
                adminConnection,
                qualifiedTable,
                targetRowKey,
                cancellationToken
            );

            if (survivingCount == 0)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        targetDisplay,
                        keyDisplay,
                        "*",
                        "target row intact",
                        "row missing",
                        "Target row was deleted despite expected trigger block."
                    )
                );
            }
        }

        return JudgeResult.FromMismatches(mismatches);
    }

    public async Task<JudgeResult> AssertStatementSucceedsAsync(
        string connectionString,
        string sql,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);

        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new NpgsqlCommand(sql, connection);

        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
            return JudgeResult.Match;
        }
        catch (PostgresException ex)
        {
            return JudgeResult.FromMismatches([
                new JudgeMismatch(
                    "<statement>",
                    "<statement>",
                    "SQLSTATE",
                    "statement succeeds",
                    string.Format(
                        CultureInfo.InvariantCulture,
                        "PostgresException {0}: {1}",
                        ex.SqlState,
                        ex.MessageText
                    ),
                    "Expected statement to succeed, but PostgreSQL rejected it."
                ),
            ]);
        }
    }

    private async Task<HoldRow?> ReadHoldAsync(
        string schema,
        Guid holdId,
        CancellationToken cancellationToken
    )
    {
        await using var connection = new NpgsqlConnection(_adminConnectionString);
        await connection.OpenAsync(cancellationToken);

        var qualifiedTable =
            $"{TablePostStateJudge.QuoteIdentifier(schema)}.{TablePostStateJudge.QuoteIdentifier("retention_holds")}";
        await using var command = new NpgsqlCommand(
            $"""
            SELECT hold_id, entity_id::text, record_key, tenant_id::text, reason, created_at, expires_at, removed_at
            FROM {qualifiedTable}
            WHERE hold_id = @holdId;
            """,
            connection
        );
        command.Parameters.AddWithValue("holdId", holdId);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var expiresAtRaw = reader.IsDBNull(6) ? null : reader.GetValue(6);
        DateTimeOffset? expiresAt = TablePostStateJudge.TryConvertTimestamp(
            expiresAtRaw,
            out var parsedExpiresAt
        )
            ? parsedExpiresAt
            : null;

        var removedAtRaw = reader.IsDBNull(7) ? null : reader.GetValue(7);
        DateTimeOffset? removedAt = TablePostStateJudge.TryConvertTimestamp(
            removedAtRaw,
            out var parsedRemovedAt
        )
            ? parsedRemovedAt
            : null;

        return new HoldRow(
            reader.GetGuid(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            expiresAt,
            removedAt
        );
    }

    private static void VerifyOptionalField(
        List<JudgeMismatch> mismatches,
        string tableDisplay,
        string keyDisplay,
        string column,
        string? expected,
        string? actual
    )
    {
        if (expected is not null && !string.Equals(expected, actual, StringComparison.Ordinal))
        {
            mismatches.Add(
                new JudgeMismatch(
                    tableDisplay,
                    keyDisplay,
                    column,
                    expected,
                    actual ?? "null",
                    $"Hold column '{column}' did not match expectation."
                )
            );
        }
    }

    private sealed record HoldRow(
        Guid HoldId,
        string EntityId,
        string RecordKey,
        string? TenantId,
        string? Reason,
        DateTimeOffset? ExpiresAt,
        DateTimeOffset? RemovedAt
    );
}
