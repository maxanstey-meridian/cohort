using System.Data;
using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Tests.Support.Judge;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Cohort.Tests.Support;

public sealed class StaticRuleProvider : IRetentionRuleProvider
{
    private readonly IReadOnlyDictionary<string, RetentionRule?> _rules;
    private readonly List<RetentionResolutionContext> _receivedContexts = [];

    public StaticRuleProvider(IReadOnlyDictionary<string, RetentionRule?> rules)
    {
        _rules = new Dictionary<string, RetentionRule?>(rules, StringComparer.Ordinal);
    }

    public StaticRuleProvider(params (string Category, RetentionRule? Rule)[] rules)
    {
        var map = new Dictionary<string, RetentionRule?>(StringComparer.Ordinal);
        foreach (var (category, rule) in rules)
        {
            map[category] = rule;
        }

        _rules = map;
    }

    public IReadOnlyList<RetentionResolutionContext> ReceivedContexts => _receivedContexts;

    public RetentionResolutionContext? LastContext =>
        _receivedContexts.Count > 0 ? _receivedContexts[^1] : null;

    public Task<RetentionRule?> ResolveAsync(
        RetentionResolutionContext context,
        CancellationToken cancellationToken = default
    )
    {
        _receivedContexts.Add(context);
        return Task.FromResult(_rules.GetValueOrDefault(context.Category));
    }
}

public sealed class DelegateRuleProvider(
    Func<RetentionResolutionContext, CancellationToken, Task<RetentionRule?>> resolver
) : IRetentionRuleProvider
{
    public DelegateRuleProvider(Func<RetentionResolutionContext, RetentionRule?> resolver)
        : this((context, _) => Task.FromResult(resolver(context))) { }

    public Task<RetentionRule?> ResolveAsync(
        RetentionResolutionContext context,
        CancellationToken cancellationToken = default
    ) => resolver(context, cancellationToken);
}

public static class TestSqlHelpers
{
    public static async Task ExecuteSqlAsync(
        string connectionString,
        string sql,
        CancellationToken cancellationToken = default
    )
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public static async Task ExecuteSqlAsync(
        DbContext context,
        string sql,
        CancellationToken cancellationToken = default
    )
    {
        var connection = (NpgsqlConnection)context.Database.GetDbConnection();
        var openedHere = false;
        if (connection.State != ConnectionState.Open)
        {
            await connection.OpenAsync(cancellationToken);
            openedHere = true;
        }

        try
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        finally
        {
            if (openedHere)
            {
                await connection.CloseAsync();
            }
        }
    }

    public static async Task<long> CountRowsAsync(
        string connectionString,
        string tableSql,
        string? whereSql = null,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default
    )
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        var sql = string.IsNullOrWhiteSpace(whereSql)
            ? $"SELECT COUNT(*) FROM {tableSql};"
            : $"SELECT COUNT(*) FROM {tableSql} WHERE {whereSql};";

        await using var command = new NpgsqlCommand(sql, connection);
        if (parameters is not null)
        {
            foreach (var (name, value) in parameters)
            {
                command.Parameters.AddWithValue(name, value ?? DBNull.Value);
            }
        }

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    public static async Task AssertTableStateAsync(
        TablePostStateJudge judge,
        string table,
        IReadOnlyList<RowExpectation> expectations,
        bool strictRowCount = false,
        CancellationToken cancellationToken = default
    )
    {
        var dotIndex = table.IndexOf('.', StringComparison.Ordinal);
        var schema = dotIndex >= 0 ? table[..dotIndex] : "public";
        var tableName = dotIndex >= 0 ? table[(dotIndex + 1)..] : table;

        var judgement = await judge.VerifyAsync(
            schema,
            tableName,
            expectations,
            strictRowCount,
            cancellationToken
        );
        judgement.IsMatch.Should().BeTrue(judgement.FormatDiagnostics());
    }

    public static Dictionary<string, object?> Row(int id) => new() { ["Id"] = id };

    public static Dictionary<string, object?> Columns(params (string Name, object? Value)[] values)
    {
        var columns = new Dictionary<string, object?>();
        foreach (var (name, value) in values)
        {
            columns[name] = value;
        }

        return columns;
    }

    public static RowExpectation PresentRow(Dictionary<string, object?> keyValues) =>
        RowExpectation.Present(keyValues, Columns());
}
