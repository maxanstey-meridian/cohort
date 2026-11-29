using Microsoft.Extensions.Hosting;

namespace Cohort.Cli;

/// <summary>
/// Host extension methods for running Cohort CLI commands against a host's dependency injection
/// container.
/// </summary>
public static class CohortCliExtensions
{
    /// <summary>
    /// Handles a <c>cohort</c> CLI invocation against the configured <see cref="IHost"/> when
    /// <paramref name="args"/> starts with <c>cohort</c>.
    /// </summary>
    /// <param name="host">The configured application host.</param>
    /// <param name="args">The command-line arguments passed to the application.</param>
    /// <param name="stdout">
    /// Optional output writer; defaults to <see cref="Console.Out"/> when omitted.
    /// </param>
    /// <param name="stderr">
    /// Optional error writer; defaults to <see cref="Console.Error"/> when omitted.
    /// </param>
    /// <param name="stdin">
    /// Optional input reader for interactive confirmation; defaults to <see cref="Console.In"/>
    /// when omitted.
    /// </param>
    /// <param name="cancellationToken">A token to cancel the CLI execution.</param>
    /// <returns>
    /// <see langword="true"/> when <paramref name="args"/> targeted the Cohort CLI and was handled;
    /// <see langword="false"/> when <paramref name="args"/> did not start with <c>cohort</c>.
    /// </returns>
    public static Task<bool> TryRunCohortCliAsync(
        this IHost host,
        string[] args,
        TextWriter? stdout = null,
        TextWriter? stderr = null,
        TextReader? stdin = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(host);
        ArgumentNullException.ThrowIfNull(args);

        if (
            args.Length == 0
            || !string.Equals(args[0], "cohort", StringComparison.OrdinalIgnoreCase)
        )
        {
            return Task.FromResult(false);
        }

        return RunHandledAsync(
            host.Services,
            args,
            stdout ?? Console.Out,
            stderr ?? Console.Error,
            stdin ?? Console.In,
            cancellationToken
        );
    }

    private static async Task<bool> RunHandledAsync(
        IServiceProvider services,
        string[] args,
        TextWriter stdout,
        TextWriter stderr,
        TextReader stdin,
        CancellationToken cancellationToken
    )
    {
        var exitCode = await CohortCliRunner
            .RunAsync(services, args, stdout, stderr, stdin, cancellationToken)
            .ConfigureAwait(false);

        if (exitCode is null)
        {
            return false;
        }

        if (exitCode.Value != 0)
        {
            Environment.ExitCode = exitCode.Value;
        }

        return true;
    }
}
