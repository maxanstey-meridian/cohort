using System.Globalization;
using Npgsql;

namespace Cohort.Tests.Support.Judge;

public sealed class TablePostStateJudge
{
    private readonly string _adminConnectionString;

    public TablePostStateJudge(string adminConnectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(adminConnectionString);
        _adminConnectionString = adminConnectionString;
    }

    public async Task<JudgeResult> VerifyAsync(
        string schema,
        string table,
        IReadOnlyList<RowExpectation> expectations,
        bool strictRowCount = false,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        ArgumentNullException.ThrowIfNull(expectations);

        await using var connection = new NpgsqlConnection(_adminConnectionString);
        await connection.OpenAsync(cancellationToken);

        return await VerifyAsync(
            connection,
            schema,
            table,
            expectations,
            strictRowCount,
            cancellationToken
        );
    }

    private static async Task<JudgeResult> VerifyAsync(
        NpgsqlConnection adminConnection,
        string schema,
        string table,
        IReadOnlyList<RowExpectation> expectations,
        bool strictRowCount = false,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(adminConnection);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        ArgumentNullException.ThrowIfNull(expectations);

        var qualifiedTable = $"{QuoteIdentifier(schema)}.{QuoteIdentifier(table)}";
        var displayTable = $"{schema}.{table}";
        var mismatches = new List<JudgeMismatch>();

        foreach (var expectation in expectations)
        {
            switch (expectation)
            {
                case PurgedRowExpectation purged:
                    await VerifyPurgedAsync(
                        adminConnection,
                        qualifiedTable,
                        displayTable,
                        purged,
                        mismatches,
                        cancellationToken
                    );
                    break;
                case PresentRowExpectation present:
                    await VerifyPresentAsync(
                        adminConnection,
                        qualifiedTable,
                        displayTable,
                        present,
                        mismatches,
                        cancellationToken
                    );
                    break;
                case SoftDeletedRowExpectation softDeleted:
                    await VerifySoftDeletedAsync(
                        adminConnection,
                        qualifiedTable,
                        displayTable,
                        softDeleted,
                        mismatches,
                        cancellationToken
                    );
                    break;
                case AnonymisedRowExpectation anonymised:
                    await VerifyAnonymisedAsync(
                        adminConnection,
                        qualifiedTable,
                        displayTable,
                        anonymised,
                        mismatches,
                        cancellationToken
                    );
                    break;
                default:
                    throw new NotSupportedException(
                        $"Unsupported row expectation type '{expectation.GetType().Name}'."
                    );
            }
        }

        if (strictRowCount)
        {
            var seenKeys = new HashSet<string>(StringComparer.Ordinal);
            foreach (var expectation in expectations)
            {
                var formattedKey = FormatKey(expectation.KeyValues);
                if (!seenKeys.Add(formattedKey))
                {
                    mismatches.Add(
                        new JudgeMismatch(
                            displayTable,
                            formattedKey,
                            "*",
                            "unique expectation key",
                            "duplicate expectation key",
                            $"Duplicate row expectation for key '{formattedKey}' under strictRowCount."
                        )
                    );
                }
            }

            var expectedSurvivingRows = expectations
                .Where(e => e is not PurgedRowExpectation)
                .Select(e => FormatKey(e.KeyValues))
                .Distinct(StringComparer.Ordinal)
                .Count();
            var actualTotalRows = await CountAllRowsAsync(
                adminConnection,
                qualifiedTable,
                cancellationToken
            );

            if (actualTotalRows != expectedSurvivingRows)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        "*",
                        "COUNT(*)",
                        expectedSurvivingRows.ToString(CultureInfo.InvariantCulture),
                        actualTotalRows.ToString(CultureInfo.InvariantCulture),
                        $"Strict row-count mismatch: expected {expectedSurvivingRows} row(s), found {actualTotalRows}."
                    )
                );
            }
        }

        return JudgeResult.FromMismatches(mismatches);
    }

    private static async Task VerifyPurgedAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        string displayTable,
        PurgedRowExpectation expectation,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var count = await CountMatchingRowsAsync(
            connection,
            qualifiedTable,
            expectation.KeyValues,
            cancellationToken
        );

        if (count > 0)
        {
            mismatches.Add(
                new JudgeMismatch(
                    displayTable,
                    FormatKey(expectation.KeyValues),
                    "*",
                    "purged (0 rows)",
                    string.Format(CultureInfo.InvariantCulture, "{0} row(s) present", count),
                    "Expected row to be purged, but it still exists."
                )
            );
        }
    }

    private static async Task VerifyPresentAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        string displayTable,
        PresentRowExpectation expectation,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var keyDisplay = FormatKey(expectation.KeyValues);
        var columns = expectation.ExpectedColumnValues.Keys.ToList();

        if (columns.Count == 0)
        {
            var count = await CountMatchingRowsAsync(
                connection,
                qualifiedTable,
                expectation.KeyValues,
                cancellationToken
            );

            if (count == 0)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        keyDisplay,
                        "*",
                        "row present",
                        "row missing",
                        "Expected row to be present, but no matching row was found."
                    )
                );
            }
            else if (count > 1)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        keyDisplay,
                        "*",
                        "1 matching row",
                        string.Format(CultureInfo.InvariantCulture, "{0} matching rows", count),
                        "Key matched multiple rows."
                    )
                );
            }

            return;
        }

        var actualRow = await SelectSingleMatchingRowAsync(
            connection,
            qualifiedTable,
            displayTable,
            keyDisplay,
            expectation.KeyValues,
            columns,
            missingExpected: "row present",
            missingReason: "Expected row to be present, but no matching row was found.",
            mismatches,
            cancellationToken
        );
        if (actualRow is null)
        {
            return;
        }

        foreach (var (column, expectedValue) in expectation.ExpectedColumnValues)
        {
            var actualValue = actualRow[column];
            if (!ValuesEqual(expectedValue, actualValue))
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        keyDisplay,
                        column,
                        FormatValue(expectedValue),
                        FormatValue(actualValue),
                        $"Column '{column}' value did not match expectation."
                    )
                );
            }
        }
    }

    private static async Task VerifySoftDeletedAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        string displayTable,
        SoftDeletedRowExpectation expectation,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var keyDisplay = FormatKey(expectation.KeyValues);
        var columns = new List<string> { expectation.DeletedAtColumn };
        if (
            expectation.FlagColumn is not null
            && !columns.Contains(expectation.FlagColumn, StringComparer.Ordinal)
        )
        {
            columns.Add(expectation.FlagColumn);
        }

        foreach (var column in expectation.ExpectedColumnValues.Keys)
        {
            if (!columns.Contains(column, StringComparer.Ordinal))
            {
                columns.Add(column);
            }
        }

        var actualRow = await SelectSingleMatchingRowAsync(
            connection,
            qualifiedTable,
            displayTable,
            keyDisplay,
            expectation.KeyValues,
            columns,
            missingExpected: "soft-deleted row present",
            missingReason: "Expected soft-deleted row to remain present, but no matching row was found.",
            mismatches,
            cancellationToken
        );
        if (actualRow is null)
        {
            return;
        }

        if (expectation.FlagColumn is not null)
        {
            var flagValue = actualRow[expectation.FlagColumn];
            if (flagValue is not true)
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        keyDisplay,
                        expectation.FlagColumn,
                        "true",
                        FormatValue(flagValue),
                        $"Expected soft-delete flag column '{expectation.FlagColumn}' to be true."
                    )
                );
            }
        }

        var deletedAtValue = actualRow[expectation.DeletedAtColumn];
        if (!TryConvertTimestamp(deletedAtValue, out var actualDeletedAt))
        {
            mismatches.Add(
                new JudgeMismatch(
                    displayTable,
                    keyDisplay,
                    expectation.DeletedAtColumn,
                    "non-null timestamp",
                    FormatValue(deletedAtValue),
                    $"Expected soft-delete timestamp column '{expectation.DeletedAtColumn}' to be populated."
                )
            );
        }
        else if (
            expectation.ExpectedDeletedAtMin is { } expectedMin
            && actualDeletedAt.ToUniversalTime() < expectedMin.ToUniversalTime()
        )
        {
            mismatches.Add(
                new JudgeMismatch(
                    displayTable,
                    keyDisplay,
                    expectation.DeletedAtColumn,
                    $">= {expectedMin.ToUniversalTime():O}",
                    $"{actualDeletedAt.ToUniversalTime():O}",
                    "Soft-delete timestamp is earlier than the expected minimum."
                )
            );
        }

        foreach (var (column, expectedValue) in expectation.ExpectedColumnValues)
        {
            var actualValue = actualRow[column];
            if (!ValuesEqual(expectedValue, actualValue))
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        keyDisplay,
                        column,
                        FormatValue(expectedValue),
                        FormatValue(actualValue),
                        $"Column '{column}' value did not match expectation."
                    )
                );
            }
        }
    }

    private static async Task VerifyAnonymisedAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        string displayTable,
        AnonymisedRowExpectation expectation,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var keyDisplay = FormatKey(expectation.KeyValues);
        var columns = new List<string>(expectation.ExpectedBlankColumns.Keys);
        if (!columns.Contains(expectation.AnonymisedAtColumn, StringComparer.Ordinal))
        {
            columns.Add(expectation.AnonymisedAtColumn);
        }

        var actualRow = await SelectSingleMatchingRowAsync(
            connection,
            qualifiedTable,
            displayTable,
            keyDisplay,
            expectation.KeyValues,
            columns,
            missingExpected: "anonymised row present",
            missingReason: "Expected anonymised row to remain present, but no matching row was found.",
            mismatches,
            cancellationToken
        );
        if (actualRow is null)
        {
            return;
        }

        var anonymisedAtValue = actualRow[expectation.AnonymisedAtColumn];
        if (!TryConvertTimestamp(anonymisedAtValue, out _))
        {
            mismatches.Add(
                new JudgeMismatch(
                    displayTable,
                    keyDisplay,
                    expectation.AnonymisedAtColumn,
                    "non-null timestamp",
                    FormatValue(anonymisedAtValue),
                    $"Expected anonymised timestamp column '{expectation.AnonymisedAtColumn}' to be populated."
                )
            );
        }

        foreach (var (column, expectedBlankValue) in expectation.ExpectedBlankColumns)
        {
            var actualValue = actualRow[column];
            if (!ValuesEqual(expectedBlankValue, actualValue))
            {
                mismatches.Add(
                    new JudgeMismatch(
                        displayTable,
                        keyDisplay,
                        column,
                        FormatValue(expectedBlankValue),
                        FormatValue(actualValue),
                        $"Expected PII column '{column}' to be blanked."
                    )
                );
            }
        }
    }

    private static async Task<Dictionary<string, object?>?> SelectSingleMatchingRowAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        string displayTable,
        string keyDisplay,
        IReadOnlyDictionary<string, object?> keyValues,
        List<string> columns,
        string missingExpected,
        string missingReason,
        List<JudgeMismatch> mismatches,
        CancellationToken cancellationToken
    )
    {
        var rows = await SelectMatchingRowsAsync(
            connection,
            qualifiedTable,
            keyValues,
            columns,
            cancellationToken
        );

        if (rows.Count == 0)
        {
            mismatches.Add(
                new JudgeMismatch(
                    displayTable,
                    keyDisplay,
                    "*",
                    missingExpected,
                    "row missing",
                    missingReason
                )
            );
            return null;
        }

        if (rows.Count > 1)
        {
            mismatches.Add(
                new JudgeMismatch(
                    displayTable,
                    keyDisplay,
                    "*",
                    "1 matching row",
                    string.Format(CultureInfo.InvariantCulture, "{0} matching rows", rows.Count),
                    "Key matched multiple rows."
                )
            );
            return null;
        }

        return rows[0];
    }

    private static async Task<long> CountAllRowsAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        CancellationToken cancellationToken
    )
    {
        await using var command = new NpgsqlCommand(
            $"SELECT COUNT(*) FROM {qualifiedTable};",
            connection
        );
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    internal static async Task<long> CountMatchingRowsAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        IReadOnlyDictionary<string, object?> keyValues,
        CancellationToken cancellationToken
    )
    {
        await using var command = new NpgsqlCommand { Connection = connection };
        var whereClause = BuildWhereClause(keyValues, command);
        command.CommandText = $"SELECT COUNT(*) FROM {qualifiedTable} WHERE {whereClause};";

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private static async Task<List<Dictionary<string, object?>>> SelectMatchingRowsAsync(
        NpgsqlConnection connection,
        string qualifiedTable,
        IReadOnlyDictionary<string, object?> keyValues,
        List<string> columns,
        CancellationToken cancellationToken
    )
    {
        await using var command = new NpgsqlCommand { Connection = connection };
        var whereClause = BuildWhereClause(keyValues, command);
        var selectList = string.Join(", ", columns.Select(QuoteIdentifier));
        command.CommandText = $"SELECT {selectList} FROM {qualifiedTable} WHERE {whereClause};";

        var rows = new List<Dictionary<string, object?>>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = new Dictionary<string, object?>(columns.Count, StringComparer.Ordinal);
            for (var i = 0; i < columns.Count; i++)
            {
                row[columns[i]] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            rows.Add(row);
        }

        return rows;
    }

    private static string BuildWhereClause(
        IReadOnlyDictionary<string, object?> keyValues,
        NpgsqlCommand command
    )
    {
        var predicates = new List<string>(keyValues.Count);
        var index = 0;

        foreach (var (column, value) in keyValues)
        {
            var quotedColumn = QuoteIdentifier(column);
            if (value is null)
            {
                predicates.Add($"{quotedColumn} IS NULL");
            }
            else
            {
                var paramName = string.Format(CultureInfo.InvariantCulture, "k{0}", index);
                predicates.Add($"{quotedColumn} = @{paramName}");
                command.Parameters.AddWithValue(paramName, value);
                index++;
            }
        }

        return string.Join(" AND ", predicates);
    }

    internal static string QuoteIdentifier(string identifier)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(identifier);
        return $"\"{identifier.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
    }

    internal static string FormatKey(IReadOnlyDictionary<string, object?> keyValues) =>
        string.Join(
            ", ",
            keyValues
                .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                .Select(kv => $"{kv.Key}={FormatValue(kv.Value)}")
        );

    internal static string FormatValue(object? value) =>
        value switch
        {
            null or DBNull => "null",
            DateTimeOffset dto => dto.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            DateTime dt => ToUtcOffset(dt).ToString("O", CultureInfo.InvariantCulture),
            byte[] bytes => $"0x{Convert.ToHexString(bytes)}",
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? string.Empty,
        };

    internal static bool ValuesEqual(object? expected, object? actual)
    {
        if (expected is DBNull)
        {
            expected = null;
        }

        if (actual is DBNull)
        {
            actual = null;
        }

        if (expected is null && actual is null)
        {
            return true;
        }

        if (expected is null || actual is null)
        {
            return false;
        }

        if (
            TryConvertTimestamp(expected, out var expectedTs)
            && TryConvertTimestamp(actual, out var actualTs)
        )
        {
            // PostgreSQL timestamptz stores microsecond precision (10 ticks per microsecond).
            return Math.Abs((expectedTs.ToUniversalTime() - actualTs.ToUniversalTime()).Ticks) < 10;
        }

        if (expected is byte[] expectedBytes && actual is byte[] actualBytes)
        {
            return expectedBytes.SequenceEqual(actualBytes);
        }

        if (IsIntegral(expected) && IsIntegral(actual))
        {
            return Convert.ToInt64(expected, CultureInfo.InvariantCulture)
                == Convert.ToInt64(actual, CultureInfo.InvariantCulture);
        }

        return Equals(expected, actual);
    }

    internal static bool TryConvertTimestamp(object? value, out DateTimeOffset timestamp)
    {
        switch (value)
        {
            case DateTimeOffset dto:
                timestamp = dto;
                return true;
            case DateTime dt:
                timestamp = ToUtcOffset(dt);
                return true;
            default:
                timestamp = default;
                return false;
        }
    }

    private static DateTimeOffset ToUtcOffset(DateTime dt) =>
        dt.Kind switch
        {
            DateTimeKind.Utc => new DateTimeOffset(dt, TimeSpan.Zero),
            DateTimeKind.Local => new DateTimeOffset(dt).ToUniversalTime(),
            _ => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
        };

    private static bool IsIntegral(object value) =>
        value is sbyte or byte or short or ushort or int or uint or long;
}
