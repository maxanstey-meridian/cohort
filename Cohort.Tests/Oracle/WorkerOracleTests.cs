// The SystemTimeout alias holds the timer constants: inside the nested timer double below, the
// simple name System binds to the inherited TimeProvider.System property, not the root namespace.
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NSubstitute;
using Xunit;
using SystemTimeout = System.Threading.Timeout;

namespace Cohort.Tests.Oracle;

// One test per row of __oracle__/cohort/worker.oracle.yaml (Decision D1). Test method names
// normalise (lowercase, alphanumeric only) to their row id (Decision D4). All three worker rows
// are shortfall rows (Decision D3): they assert the locked expect and fail plainly today because
// AddCohortWorker throws NotImplementedException ("Not implemented: slice 'worker'"). The
// scheduled run is driven through a virtual clock instead of wall-clock waits, and the sweep is a
// hand-written port fake that lets the test release each recorded call, so assertions are
// deterministic however the worker schedules its continuations. No database resources are used,
// so the shared Postgres container fixture is not joined. The clock is a test double inside this
// file because adding the Microsoft.Extensions.TimeProvider.Testing package would edit
// Cohort.Tests.csproj, which this piece does not own.
public sealed class WorkerOracleTests
{
    private const string WorkerSchedule = "0 3 * * *";
    private const string WorkerTimeZoneId = "Europe/London";

    // The longest a barrier wait may block before the test fails plainly instead of hanging.
    private static readonly TimeSpan _callTimeout = TimeSpan.FromSeconds(30);

    // June 2026: Europe/London is UTC+1 (BST), so the daily 03:00 occurrence is 02:00 UTC.
    private static readonly DateTimeOffset _startUtc = new(2026, 6, 15, 1, 50, 0, TimeSpan.Zero);

    private static readonly Guid _tenantOneId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid _tenantTwoId = Guid.Parse("22222222-2222-2222-2222-222222222222");

    // Row api_ext_service_collection_extensions_add_cohort_worker: AddCohortWorker returns the
    // same collection and registers the background worker on a container a host can compose.
    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Ext_Service_Collection_Extensions_Add_Cohort_Worker()
    {
        var (services, _, _, _) = BuildServices([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        var before = services.ToList();

        var returned = services.AddCohortWorker();

        returned.Should().BeSameAs(services);
        services
            .Where(descriptor => !before.Contains(descriptor))
            .Should()
            .Contain(
                descriptor => typeof(IHostedService).IsAssignableFrom(descriptor.ServiceType),
                "AddCohortWorker registers the background worker as a hosted service"
            );

        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<CohortOptions>().Schedule.Should().Be(WorkerSchedule);
        provider.GetRequiredService<CohortOptions>().TimeZone.Should().Be(WorkerTimeZoneId);
        provider
            .GetServices<IHostedService>()
            .Should()
            .ContainSingle("the thin worker is the hosted service AddCohortWorker registers");
    }

    // Row api_port_retention_tenant_source_get_tenants_async: the port returns the tenants to
    // sweep, and the scheduled worker resolves it from the container, enumerates it once per run,
    // and sweeps each tenant it returns exactly once.
    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Api_Port_Retention_Tenant_Source_Get_Tenants_Async()
    {
        AssertTenantSourcePortShape();

        var (services, clock, source, sweep) = BuildServices([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        _ = services.AddCohortWorker();
        await using var provider = services.BuildServiceProvider();

        await WithStartedWorkerAsync(provider, sweep, async () =>
        {
            // One scheduled run fires at 03:00 Europe/London (02:00 UTC on this BST date).
            clock.Advance(TimeSpan.FromMinutes(11));

            var first = await sweep.WaitForCallAsync(0, _callTimeout);
            first.Release.TrySetResult(EmptySweepResult());
            var second = await sweep.WaitForCallAsync(1, _callTimeout);
            second.Release.TrySetResult(EmptySweepResult());

            Guid[] swept = [TenantedTenantId(first.Request), TenantedTenantId(second.Request)];
            swept
                .Should()
                .BeEquivalentTo(
                    [_tenantOneId, _tenantTwoId],
                    "each returned tenant is swept exactly once per run"
                );
            sweep.CallsCount.Should().Be(2);
            await source.Received(1).GetTenantsAsync(Arg.Any<CancellationToken>());
        });
    }

    // Row ruling_worker_thin: the cron occurrence is interpreted in CohortOptions.TimeZone,
    // non-occurrence times and windows stay quiet, and a long stall produces one run on the next
    // occurrence — never a catch-up of missed occurrences (no abandoned-run recovery).
    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Worker_Thin()
    {
        var (services, clock, _, sweep) = BuildServices([new TenantContext(_tenantOneId)]);
        _ = services.AddCohortWorker();
        await using var provider = services.BuildServiceProvider();

        await WithStartedWorkerAsync(provider, sweep, async () =>
        {
            // 02:59 Europe/London: one minute before the scheduled occurrence.
            clock.Advance(TimeSpan.FromMinutes(9));
            sweep.CallsCount.Should().Be(0, "no sweep runs before the cron occurrence");

            // Crossing 03:00 Europe/London (02:00 UTC on this BST date) fires one run. A
            // worker reading the schedule in UTC instead of the configured zone would not
            // fire until 03:00 UTC.
            clock.Advance(TimeSpan.FromMinutes(2));
            var first = await sweep.WaitForCallAsync(0, _callTimeout);
            first
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>(
                    "the run sweeps over the tenants the source returned"
                );
            first.Release.TrySetResult(EmptySweepResult());
            sweep.CallsCount.Should().Be(1);

            // 03:59 Europe/London: still within the same daily occurrence window.
            clock.Advance(TimeSpan.FromMinutes(58));
            sweep.CallsCount.Should().Be(1, "the next daily occurrence has not been reached");

            // A long stall crosses three missed daily occurrences; a thin worker runs once
            // on the next scheduled occurrence and never catches up missed occurrences.
            clock.Advance(TimeSpan.FromHours(72));
            var second = await sweep.WaitForCallAsync(1, _callTimeout);
            second.Release.TrySetResult(EmptySweepResult());
            sweep
                .CallsCount.Should()
                .Be(
                    2,
                    "three missed occurrences produced one run on the next occurrence, not a catch-up"
                );
        });
    }

    // --- Shared worker host plumbing. ---

    private static async Task WithStartedWorkerAsync(
        ServiceProvider provider,
        FakeSweep sweep,
        Func<Task> run
    )
    {
        var worker = provider.GetServices<IHostedService>().Single();
        using var lifetime = new CancellationTokenSource();
        await worker.StartAsync(lifetime.Token);
        try
        {
            await run();
        }
        finally
        {
            sweep.ReleasePending(EmptySweepResult());
            await lifetime.CancelAsync();
            await worker.StopAsync(CancellationToken.None);
        }
    }

    private static (
        ServiceCollection Services,
        FakeTimeProvider Clock,
        IRetentionTenantSource Source,
        FakeSweep Sweep
    ) BuildServices(TenantContext[] tenants)
    {
        var clock = new FakeTimeProvider(_startUtc);
        var source = Substitute.For<IRetentionTenantSource>();
        source.GetTenantsAsync(Arg.Any<CancellationToken>()).Returns(tenants);
        var sweep = new FakeSweep();

        var services = new ServiceCollection();
        // The fake clock is registered first so AddCohort's TryAddSingleton(TimeProvider.System)
        // keeps it: the worker must read its schedule from the host's injected clock.
        services.AddSingleton<TimeProvider>(clock);
        services.AddLogging();
        services.AddCohort<WorkerProbeContext>(options =>
            options.MultiTenant("TenantId").Schedule(WorkerSchedule).TimeZone(WorkerTimeZoneId)
        );
        // A host-registered rule provider, in case the worker's constructor resolves it; the
        // sweep fake never calls it.
        services.AddSingleton(Substitute.For<IRetentionRuleProvider>());
        services.AddSingleton(source);
        services.AddSingleton<IRetentionSweep>(sweep);

        return (services, clock, source, sweep);
    }

    private static RetentionSweepResult EmptySweepResult() =>
        new(Guid.NewGuid(), _startUtc, _startUtc, [], []);

    private static Guid TenantedTenantId(RetentionSweepRequest request)
    {
        var tenanted = request
            .Should()
            .BeOfType<RetentionSweepRequest.TenantedRequest>(
                "the worker sweeps the tenants the source returned"
            )
            .Which;
        return tenanted.Tenant.Id;
    }

    private static void AssertTenantSourcePortShape()
    {
        var method = typeof(IRetentionTenantSource).GetMethod(
            nameof(IRetentionTenantSource.GetTenantsAsync)
        );
        method.Should().NotBeNull();
        method!.ReturnType.Should().Be<Task<IReadOnlyList<TenantContext>>>();
        var parameter = method.GetParameters().Should().ContainSingle().Which;
        parameter.ParameterType.Should().Be<CancellationToken>();
        parameter
            .HasDefaultValue.Should()
            .BeTrue(
                "the token is optional: GetTenantsAsync(CancellationToken cancellationToken = default)"
            );
    }

    // --- Test doubles. ---

    // Hand-written sweep fake: records each call and hands the test a release handle, so the
    // run's progress is observed deterministically regardless of how the worker schedules its
    // continuations. Pending calls are released on teardown so a worker stopped mid-run never
    // blocks StopAsync.
    private sealed class FakeSweep : IRetentionSweep
    {
        private readonly object _gate = new();
        private readonly List<RecordedSweep> _calls = [];
        private TaskCompletionSource? _signal;

        public int CallsCount
        {
            get
            {
                lock (_gate)
                {
                    return _calls.Count;
                }
            }
        }

        public async Task<RecordedSweep> WaitForCallAsync(int index, TimeSpan timeout)
        {
            while (true)
            {
                TaskCompletionSource? signal;
                lock (_gate)
                {
                    if (_calls.Count > index)
                    {
                        return _calls[index];
                    }

                    signal = _signal ??= new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                }

                await signal.Task.WaitAsync(timeout);
            }
        }

        public void ReleasePending(RetentionSweepResult result)
        {
            lock (_gate)
            {
                foreach (var call in _calls)
                {
                    call.Release.TrySetResult(result);
                }
            }
        }

        public Task<RetentionSweepResult> ExecuteAsync(
            RetentionSweepRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var release = new TaskCompletionSource<RetentionSweepResult>();
            TaskCompletionSource? signal;
            lock (_gate)
            {
                _calls.Add(new RecordedSweep(request, release));
                signal = _signal;
                _signal = null;
            }

            signal?.TrySetResult();
            return release.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed record RecordedSweep(
        RetentionSweepRequest Request,
        TaskCompletionSource<RetentionSweepResult> Release
    );

    // Virtual clock standing in for the host's TimeProvider: timers created through CreateTimer
    // (the mechanism behind Task.Delay(..., TimeProvider, ...)) fire while the test advances
    // time, so the worker's cron waits resolve deterministically instead of on wall-clock waits.
    private sealed class FakeTimeProvider(DateTimeOffset start) : TimeProvider
    {
        private readonly object _gate = new();
        private readonly List<FakeTimer> _timers = [];
        private DateTimeOffset _now = start;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
            {
                return _now;
            }
        }

        public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;

        public void Advance(TimeSpan delta)
        {
            lock (_gate)
            {
                _now += delta;
                while (true)
                {
                    FakeTimer? due = _timers
                        .Where(timer => timer.NextDueUtc is { } at && at <= _now)
                        .MinBy(timer => timer.NextDueUtc);
                    if (due is null)
                    {
                        break;
                    }

                    due.Fire();
                }
            }
        }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            ArgumentNullException.ThrowIfNull(callback);
            var timer = new FakeTimer(this, callback, state, dueTime, period);
            lock (_gate)
            {
                _timers.Add(timer);
                timer.Reschedule(_now);
            }

            return timer;
        }

        private void Remove(FakeTimer timer)
        {
            lock (_gate)
            {
                _ = _timers.Remove(timer);
            }
        }

        private sealed class FakeTimer : ITimer
        {
            private readonly FakeTimeProvider _owner;
            private readonly TimerCallback _callback;
            private readonly object? _state;
            private TimeSpan _dueTime;
            private TimeSpan _period;
            private DateTimeOffset? _nextDueUtc;
            private bool _disposed;

            public FakeTimer(
                FakeTimeProvider owner,
                TimerCallback callback,
                object? state,
                TimeSpan dueTime,
                TimeSpan period
            )
            {
                _owner = owner;
                _callback = callback;
                _state = state;
                _dueTime = dueTime;
                _period = period;
            }

            public DateTimeOffset? NextDueUtc => _nextDueUtc;

            public TimeSpan DueTime => _dueTime;

            public TimeSpan Period => _period;

            public TimeSpan Timeout
            {
                get
                {
                    if (_nextDueUtc is not { } due)
                    {
                        return SystemTimeout.InfiniteTimeSpan;
                    }

                    var remaining = due - _owner._now;
                    return remaining < TimeSpan.Zero ? TimeSpan.Zero : remaining;
                }
            }

            public bool IsActive => !_disposed && _nextDueUtc is not null;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (_owner._gate)
                {
                    if (_disposed)
                    {
                        return false;
                    }

                    _dueTime = dueTime;
                    _period = period;
                    Reschedule(_owner._now);
                    return true;
                }
            }

            public void Dispose()
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _nextDueUtc = null;
                _owner.Remove(this);
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }

            internal void Reschedule(DateTimeOffset now)
            {
                _nextDueUtc =
                    _dueTime == SystemTimeout.InfiniteTimeSpan
                        ? null
                        : now + (_dueTime < TimeSpan.Zero ? TimeSpan.Zero : _dueTime);
            }

            internal void Fire()
            {
                if (_disposed)
                {
                    return;
                }

                _nextDueUtc =
                    _period == SystemTimeout.InfiniteTimeSpan || _period <= TimeSpan.Zero
                        ? null
                        : _nextDueUtc + _period;
                _callback(_state);
            }
        }
    }

    // --- Scenario entities and contexts. ---

    private sealed class WorkerProbeContext : DbContext;
}
