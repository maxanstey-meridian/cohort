using Cohort.Tests.Support.Judge;
using Npgsql;

namespace Cohort.Tests.LayerB;

public static class LayerBExecutionHelper
{
    public static async Task<LayerBCaseResult> RunCaseAsync(
        string caseId,
        Func<Task> setupAsync,
        Func<Task> actAndJudgeAsync
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(caseId);
        ArgumentNullException.ThrowIfNull(setupAsync);
        ArgumentNullException.ThrowIfNull(actAndJudgeAsync);

        // Setup executes outside any catch block so broken DDL, template cloning, seeding, or
        // EF Core model configuration fails the run immediately instead of hiding as a shortfall.
        await setupAsync().ConfigureAwait(false);

        try
        {
            await actAndJudgeAsync().ConfigureAwait(false);
            return new LayerBCaseResult(caseId, Passed: true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new LayerBCaseResult(caseId, Passed: false, FailureReason: FormatException(ex));
        }
    }

    public static async Task<LayerBCaseResult> RunCaseAsync<TState>(
        string caseId,
        Func<Task<TState>> setupAsync,
        Func<TState, Task> actAndJudgeAsync
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(caseId);
        ArgumentNullException.ThrowIfNull(setupAsync);
        ArgumentNullException.ThrowIfNull(actAndJudgeAsync);

        // Setup executes outside any catch block so broken DDL, template cloning, seeding, or
        // EF Core model configuration fails the run immediately instead of hiding as a shortfall.
        var state = await setupAsync().ConfigureAwait(false);

        try
        {
            await actAndJudgeAsync(state).ConfigureAwait(false);
            return new LayerBCaseResult(caseId, Passed: true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new LayerBCaseResult(caseId, Passed: false, FailureReason: FormatException(ex));
        }
    }

    public static async Task ExecuteSqlAsync(
        string connectionString,
        string sql,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);

        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public static void EnsureJudgeMatch(JudgeResult result, string context)
    {
        ArgumentNullException.ThrowIfNull(result);
        ArgumentException.ThrowIfNullOrWhiteSpace(context);

        if (!result.IsMatch)
        {
            throw new InvalidOperationException($"{context}: {result.FormatDiagnostics()}");
        }
    }

    private static string FormatException(Exception exception) =>
        $"{exception.GetType().Name}: {exception.Message}";
}
