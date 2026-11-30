using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Cronos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Cohort.Hosting;

/// <summary>
/// Thin Cronos-scheduled background service that runs periodic retention sweeps over active
/// tenants (plus a conditional tenantless pass in multi-tenant hosts). Intentionally omits
/// distributed locks, leader election, and catch-up replay: concurrent pods rely on PostgreSQL
/// row locks (<c>FOR UPDATE SKIP LOCKED</c>) and idempotent batch sweeps
/// (<c>ruling-worker-thin</c>).
/// </summary>
internal sealed class CohortRetentionWorker : BackgroundService
{
    // Task.Delay caps timers at uint.MaxValue - 1 milliseconds (~49.7 days); 45-day chunks
    // keep schedules up to 45 days to a single timer while allowing quarterly/yearly crons.
    private static readonly TimeSpan _maxDelayChunk = TimeSpan.FromDays(45);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<CohortRetentionWorker> _logger;
    private readonly TenancyMode _tenancyMode;
    private readonly string _schedule;
    private readonly CronExpression _cron;
    private readonly TimeZoneInfo _timeZone;

    private bool? _hasRetainedTenantlessEntities;

    public CohortRetentionWorker(
        IServiceScopeFactory scopeFactory,
        CohortOptions options,
        TimeProvider timeProvider,
        ILogger<CohortRetentionWorker>? logger = null
    )
    {
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(timeProvider);

        if (options.TenancyMode is not (TenancyMode.SingleTenant or TenancyMode.MultiTenant))
        {
            throw new InvalidOperationException(
                $"CohortRetentionWorker requires TenancyMode.SingleTenant or TenancyMode.MultiTenant, but TenancyMode was '{options.TenancyMode}'."
            );
        }

        if (string.IsNullOrWhiteSpace(options.Schedule))
        {
            throw new InvalidOperationException(
                "CohortRetentionWorker requires a non-empty cron expression in CohortOptions.Schedule."
            );
        }

        if (string.IsNullOrWhiteSpace(options.TimeZone))
        {
            throw new InvalidOperationException(
                "CohortRetentionWorker requires a non-empty time zone identifier in CohortOptions.TimeZone."
            );
        }

        _scopeFactory = scopeFactory;
        _timeProvider = timeProvider;
        _logger = logger ?? NullLogger<CohortRetentionWorker>.Instance;
        _tenancyMode = options.TenancyMode;
        _schedule = options.Schedule;
        _cron = ParseCron(options.Schedule);
        _timeZone = CohortTimeZone.Resolve(options.TimeZone);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var nowUtc = _timeProvider.GetUtcNow();
            var nextUtc = _cron.GetNextOccurrence(nowUtc, _timeZone, inclusive: false);
            if (nextUtc is null)
            {
                _logger.LogWarning(
                    "Scheduled retention sweep cron expression '{Schedule}' in time zone '{TimeZone}' has no future occurrence after {NowUtc}; stopping worker.",
                    _schedule,
                    _timeZone.Id,
                    nowUtc
                );
                return;
            }

            try
            {
                await WaitUntilAsync(nextUtc.Value, stoppingToken).ConfigureAwait(false);
                await RunTickAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
        }
    }

    private async Task WaitUntilAsync(DateTimeOffset targetUtc, CancellationToken stoppingToken)
    {
        while (true)
        {
            var remaining = targetUtc - _timeProvider.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
            {
                return;
            }

            var chunk = remaining > _maxDelayChunk ? _maxDelayChunk : remaining;
            await Task.Delay(chunk, _timeProvider, stoppingToken).ConfigureAwait(false);
        }
    }

    private async Task RunTickAsync(CancellationToken stoppingToken)
    {
        if (_tenancyMode == TenancyMode.SingleTenant)
        {
            await RunSweepInScopeAsync(
                    RetentionSweepRequest.Untenanted(),
                    "untenanted",
                    stoppingToken
                )
                .ConfigureAwait(false);
            return;
        }

        IReadOnlyList<TenantContext> tenants = [];
        try
        {
            await using var tenantScope = _scopeFactory.CreateAsyncScope();
            var tenantSource =
                tenantScope.ServiceProvider.GetRequiredService<IRetentionTenantSource>();
            var executionScope = tenantScope.ServiceProvider.GetService<IRetentionExecutionScope>()
                ?? RetentionExecutionScope.Unisolated;
            await executionScope
                .RunAsync(
                    new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration),
                    async () =>
                    {
                        tenants = await tenantSource
                            .GetTenantsAsync(stoppingToken)
                            .ConfigureAwait(false)
                            ?? [];
                    },
                    stoppingToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to retrieve tenants for scheduled retention sweep.");
        }

        foreach (var tenant in tenants)
        {
            stoppingToken.ThrowIfCancellationRequested();
            if (tenant is null)
            {
                _logger.LogError(
                    "IRetentionTenantSource returned a null TenantContext; skipping entry."
                );
                continue;
            }

            await RunSweepInScopeAsync(
                    RetentionSweepRequest.Tenanted(tenant),
                    $"tenant '{tenant.Id}'",
                    stoppingToken
                )
                .ConfigureAwait(false);
        }

        stoppingToken.ThrowIfCancellationRequested();
        if (await HasRetainedTenantlessEntitiesAsync(stoppingToken).ConfigureAwait(false))
        {
            await RunSweepInScopeAsync(
                    RetentionSweepRequest.Untenanted(),
                    "untenanted",
                    stoppingToken
                )
                .ConfigureAwait(false);
        }
    }

    private async Task RunSweepInScopeAsync(
        RetentionSweepRequest request,
        string scopeLabel,
        CancellationToken stoppingToken
    )
    {
        try
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var result = await sweep.ExecuteAsync(request, stoppingToken).ConfigureAwait(false);
            if (result?.EntityFailures is { Count: > 0 } entityFailures)
            {
                foreach (var failure in entityFailures)
                {
                    _logger.LogError(
                        "Scheduled retention sweep for {Scope} recorded entity failure: {Failure}",
                        scopeLabel,
                        failure
                    );
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Scheduled retention sweep failed for {Scope}.", scopeLabel);
        }
    }

    private async ValueTask<bool> HasRetainedTenantlessEntitiesAsync(
        CancellationToken stoppingToken
    )
    {
        if (_hasRetainedTenantlessEntities is { } cached)
        {
            return cached;
        }

        try
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var accessor = scope.ServiceProvider.GetService<ICohortDbContextAccessor>();
            var dbContext = accessor?.TryGetDbContext();
            if (dbContext is null)
            {
                _hasRetainedTenantlessEntities = false;
                return false;
            }

            var hasTenantless = EfRetentionRegistry.HasRetainedTenantlessEntities(dbContext.Model);
            _hasRetainedTenantlessEntities = hasTenantless;
            return hasTenantless;
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Failed to inspect host DbContext model for retained [RetentionTenantless] entities."
            );
            return false;
        }
    }

    private static CronExpression ParseCron(string schedule)
    {
        var trimmed = schedule.Trim();
        var fieldCount = trimmed.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Length;
        var format = fieldCount == 6 ? CronFormat.IncludeSeconds : CronFormat.Standard;

        try
        {
            return CronExpression.Parse(trimmed, format);
        }
        catch (CronFormatException ex)
        {
            throw new InvalidOperationException(
                $"CohortOptions.Schedule '{schedule}' is not a valid cron expression.",
                ex
            );
        }
    }
}
