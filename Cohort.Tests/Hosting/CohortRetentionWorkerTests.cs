using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Tests.Support;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Cohort.Tests.Hosting;

public sealed class CohortRetentionWorkerTests
{
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(15);
    private static readonly Guid _tenantOneId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid _tenantTwoId = Guid.Parse("22222222-2222-2222-2222-222222222222");

    [Fact]
    public void AddCohortWorker_throws_ArgumentNullException_when_services_is_null()
    {
        IServiceCollection? services = null;

        var act = () => services!.AddCohortWorker();

        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public async Task AddCohortWorker_is_idempotent_when_called_twice()
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(
            new ObservableFakeTimeProvider(new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero))
        );
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );

        var first = services.AddCohortWorker();
        var second = services.AddCohortWorker();

        first.Should().BeSameAs(services);
        second.Should().BeSameAs(services);

        await using var provider = services.BuildServiceProvider();
        provider
            .GetServices<IHostedService>()
            .Should()
            .ContainSingle()
            .Which.Should()
            .BeOfType<CohortRetentionWorker>();
    }

    [Fact]
    public async Task SingleTenant_runs_untenanted_sweep_in_fresh_scope_without_tenant_source()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));
            var first = await recorder.WaitForCallAsync(0, _timeout);
            first.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();

            var timersBeforeRelease = clock.TimerRegistrations;
            first.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            clock.Advance(TimeSpan.FromHours(24));
            var second = await recorder.WaitForCallAsync(1, _timeout);
            second.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            second.ScopeId.Should().NotBe(first.ScopeId, "each tick runs in a fresh DI scope");

            second.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    [Fact]
    public async Task SingleTenant_tick_does_not_invoke_tenant_source_or_log_errors()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new FakeTenantSource([new TenantContext(_tenantOneId)])
        {
            FailNextCall = true,
        };

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));
            var first = await recorder.WaitForCallAsync(0, _timeout);
            first.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();

            var timersBeforeRelease = clock.TimerRegistrations;
            first.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            recorder.CallsCount.Should().Be(1);
            tenantSource.CallCount.Should().Be(0);
            logger.Entries.Should().BeEmpty();
        });
    }

    [Fact]
    public async Task MultiTenant_with_retained_tenantless_entity_sweeps_each_tenant_and_untenanted_in_distinct_scopes()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddDbContext<WithTenantlessContext>(options =>
            options.UseNpgsql("Host=localhost;Database=cohort_unused")
        );
        services.AddCohort<WithTenantlessContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));

            var call0 = await recorder.WaitForCallAsync(0, _timeout);
            call0.Release.TrySetResult(EmptyResult(startUtc));
            var call1 = await recorder.WaitForCallAsync(1, _timeout);
            call1.Release.TrySetResult(EmptyResult(startUtc));
            var call2 = await recorder.WaitForCallAsync(2, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            call2.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            call0
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            call1
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantTwoId);
            call2.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();

            Guid[] scopeIds = [call0.ScopeId, call1.ScopeId, call2.ScopeId];
            scopeIds
                .Should()
                .OnlyHaveUniqueItems(
                    "every tenant sweep and the tenantless sweep use distinct scopes"
                );
            recorder.CallsCount.Should().Be(3);
            tenantSource.CallCount.Should().Be(1);
        });
    }

    [Fact]
    public async Task MultiTenant_without_retained_tenantless_entity_runs_only_tenant_sweeps()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new FakeTenantSource([new TenantContext(_tenantOneId)]);
        var dbContextResolutions = 0;

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddScoped<TenantedOnlyContext>(_ =>
        {
            Interlocked.Increment(ref dbContextResolutions);
            var options = new DbContextOptionsBuilder<TenantedOnlyContext>()
                .UseNpgsql("Host=localhost;Database=cohort_unused")
                .Options;
            return new TenantedOnlyContext(options);
        });
        services.AddCohort<TenantedOnlyContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));

            var call0 = await recorder.WaitForCallAsync(0, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            call0.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            call0
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            recorder.CallsCount.Should().Be(1);

            // Second tick reuses cached false result and still skips Untenanted().
            clock.Advance(TimeSpan.FromHours(24));
            var call1 = await recorder.WaitForCallAsync(1, _timeout);
            timersBeforeRelease = clock.TimerRegistrations;
            call1.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            call1
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            recorder.CallsCount.Should().Be(2);
            dbContextResolutions.Should().Be(1);
            logger.Entries.Should().BeEmpty();
        });
    }

    [Fact]
    public async Task MultiTenant_isolates_per_tenant_sweep_failure_and_continues_to_remaining_tenants_tenantless_and_next_tick()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddDbContext<WithTenantlessContext>(options =>
            options.UseNpgsql("Host=localhost;Database=cohort_unused")
        );
        services.AddCohort<WithTenantlessContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));

            var tenant1Call = await recorder.WaitForCallAsync(0, _timeout);
            tenant1Call.Release.TrySetException(new InvalidOperationException("tenant 1 boom"));

            var tenant2Call = await recorder.WaitForCallAsync(1, _timeout);
            tenant2Call
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantTwoId);
            tenant2Call.Release.TrySetResult(EmptyResult(startUtc));

            var tenantlessCall = await recorder.WaitForCallAsync(2, _timeout);
            tenantlessCall.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            var timersBeforeRelease = clock.TimerRegistrations;
            tenantlessCall.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            logger
                .Entries.Should()
                .ContainSingle(e =>
                    e.Level == LogLevel.Error && e.Exception!.Message == "tenant 1 boom"
                );

            // Next scheduled tick still runs after the isolated error.
            clock.Advance(TimeSpan.FromHours(24));
            var nextTickFirst = await recorder.WaitForCallAsync(3, _timeout);
            nextTickFirst
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            nextTickFirst.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    [Fact]
    public async Task MultiTenant_isolates_tenant_source_failure_and_still_runs_tenantless_and_next_tick()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new FakeTenantSource([new TenantContext(_tenantOneId)])
        {
            FailNextCall = true,
        };

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddDbContext<WithTenantlessContext>(options =>
            options.UseNpgsql("Host=localhost;Database=cohort_unused")
        );
        services.AddCohort<WithTenantlessContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));

            // Tenant source failed on tick 1, so only the tenantless pass runs on tick 1.
            var tenantlessCall = await recorder.WaitForCallAsync(0, _timeout);
            tenantlessCall.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            var timersBeforeRelease = clock.TimerRegistrations;
            tenantlessCall.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            logger
                .Entries.Should()
                .ContainSingle(e =>
                    e.Level == LogLevel.Error && e.Exception!.Message == "tenant source down"
                );

            // Tick 2 recovers and sweeps tenant 1.
            clock.Advance(TimeSpan.FromHours(24));
            var tick2Tenant = await recorder.WaitForCallAsync(1, _timeout);
            tick2Tenant
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            tick2Tenant.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    [Fact]
    public async Task MultiTenant_isolates_dbcontext_resolution_failure_during_tenantless_detection_and_retries_next_tick()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new FakeTenantSource([new TenantContext(_tenantOneId)]);
        var dbContextAttempts = 0;

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddScoped<WithTenantlessContext>(_ =>
        {
            if (Interlocked.Increment(ref dbContextAttempts) == 1)
            {
                throw new InvalidOperationException("dbcontext unavailable");
            }

            var options = new DbContextOptionsBuilder<WithTenantlessContext>()
                .UseNpgsql("Host=localhost;Database=cohort_unused")
                .Options;
            return new WithTenantlessContext(options);
        });
        services.AddCohort<WithTenantlessContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            // Tick 1: tenant sweep succeeds, DbContext lookup throws during tenantless detection,
            // error is logged, untenanted sweep is skipped, and the worker parks on the next timer.
            clock.Advance(TimeSpan.FromMinutes(6));
            var tick1Tenant = await recorder.WaitForCallAsync(0, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            tick1Tenant.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            recorder.CallsCount.Should().Be(1);
            logger
                .Entries.Should()
                .ContainSingle(e =>
                    e.Level == LogLevel.Error && e.Exception!.Message == "dbcontext unavailable"
                );

            // Tick 2: DbContext lookup is retried (failure was not cached), succeeds, and runs
            // both the tenant sweep and the untenanted sweep.
            clock.Advance(TimeSpan.FromHours(24));
            var tick2Tenant = await recorder.WaitForCallAsync(1, _timeout);
            tick2Tenant
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            tick2Tenant.Release.TrySetResult(EmptyResult(startUtc));

            var tick2Tenantless = await recorder.WaitForCallAsync(2, _timeout);
            tick2Tenantless.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            tick2Tenantless.Release.TrySetResult(EmptyResult(startUtc));
            dbContextAttempts.Should().Be(2);
        });
    }

    [Fact]
    public async Task MultiTenant_handles_null_tenant_list_and_null_tenant_entries_without_crashing()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new SequenceTenantSource([
            null!,
            [null!, new TenantContext(_tenantOneId)],
        ]);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddDbContext<WithTenantlessContext>(options =>
            options.UseNpgsql("Host=localhost;Database=cohort_unused")
        );
        services.AddCohort<WithTenantlessContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            // Tick 1: null tenant list coalesces to empty; tenantless sweep still runs.
            clock.Advance(TimeSpan.FromMinutes(6));
            var tick1Tenantless = await recorder.WaitForCallAsync(0, _timeout);
            tick1Tenantless.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            var timersBeforeRelease = clock.TimerRegistrations;
            tick1Tenantless.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            // Tick 2: null entry is logged and skipped; valid tenant and tenantless sweep run.
            clock.Advance(TimeSpan.FromHours(24));
            var tick2Tenant = await recorder.WaitForCallAsync(1, _timeout);
            tick2Tenant
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            tick2Tenant.Release.TrySetResult(EmptyResult(startUtc));

            var tick2Tenantless = await recorder.WaitForCallAsync(2, _timeout);
            tick2Tenantless.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            tick2Tenantless.Release.TrySetResult(EmptyResult(startUtc));

            logger.Entries.Should().ContainSingle(e => e.Level == LogLevel.Error);
        });
    }

    [Fact]
    public async Task SingleTenant_isolates_sweep_failure_and_runs_next_tick()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));
            var first = await recorder.WaitForCallAsync(0, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            first.Release.TrySetException(new InvalidOperationException("single tenant boom"));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            logger
                .Entries.Should()
                .ContainSingle(e =>
                    e.Level == LogLevel.Error && e.Exception!.Message == "single tenant boom"
                );

            clock.Advance(TimeSpan.FromHours(24));
            var second = await recorder.WaitForCallAsync(1, _timeout);
            second.Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
            second.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("not a cron")]
    [InlineData("* * * * * * *")]
    public void Constructor_throws_InvalidOperationException_on_missing_or_malformed_schedule(
        string? schedule
    )
    {
        var options = BuildOptions(TenancyMode.SingleTenant, schedule, "UTC");
        using var provider = new ServiceCollection().BuildServiceProvider();

        var act = () =>
            new CohortRetentionWorker(
                provider.GetRequiredService<IServiceScopeFactory>(),
                options,
                new FakeTimeProvider()
            );

        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Constructor_throws_InvalidOperationException_on_empty_or_whitespace_timezone(
        string? timeZone
    )
    {
        var options = BuildOptions(TenancyMode.SingleTenant, "0 3 * * *", timeZone!);
        using var provider = new ServiceCollection().BuildServiceProvider();

        var act = () =>
            new CohortRetentionWorker(
                provider.GetRequiredService<IServiceScopeFactory>(),
                options,
                new FakeTimeProvider()
            );

        act.Should().Throw<InvalidOperationException>().WithMessage("*non-empty time zone*");
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("Mars/Olympus_Mons")]
    public void Constructor_throws_InvalidOperationException_on_invalid_timezone(string timeZone)
    {
        var options = BuildOptions(TenancyMode.SingleTenant, "0 3 * * *", timeZone);
        using var provider = new ServiceCollection().BuildServiceProvider();

        var act = () =>
            new CohortRetentionWorker(
                provider.GetRequiredService<IServiceScopeFactory>(),
                options,
                new FakeTimeProvider()
            );

        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(TenancyMode.Unconfigured)]
    [InlineData((TenancyMode)99)]
    public void Constructor_throws_InvalidOperationException_on_unconfigured_or_unknown_tenancy_mode(
        TenancyMode mode
    )
    {
        var options = BuildOptions(mode, "0 3 * * *", "UTC");
        using var provider = new ServiceCollection().BuildServiceProvider();

        var act = () =>
            new CohortRetentionWorker(
                provider.GetRequiredService<IServiceScopeFactory>(),
                options,
                new FakeTimeProvider()
            );

        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Constructor_throws_ArgumentNullException_on_null_required_dependencies()
    {
        var options = BuildOptions(TenancyMode.SingleTenant, "0 3 * * *", "UTC");
        using var provider = new ServiceCollection().BuildServiceProvider();
        var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
        var clock = new FakeTimeProvider();

        var nullScope = () => new CohortRetentionWorker(null!, options, clock);
        var nullOptions = () => new CohortRetentionWorker(scopeFactory, null!, clock);
        var nullClock = () => new CohortRetentionWorker(scopeFactory, options, null!);

        nullScope.Should().Throw<ArgumentNullException>().WithParameterName("scopeFactory");
        nullOptions.Should().Throw<ArgumentNullException>().WithParameterName("options");
        nullClock.Should().Throw<ArgumentNullException>().WithParameterName("timeProvider");
    }

    [Fact]
    public async Task Six_field_cron_schedule_fires_at_second_precision()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 0, 0, 5, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("*/15 * * * * *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromSeconds(9));
            recorder.CallsCount.Should().Be(0, "00:00:14 is one second before the :15 occurrence");

            clock.Advance(TimeSpan.FromSeconds(1));
            var first = await recorder.WaitForCallAsync(0, _timeout);
            clock.GetUtcNow().Should().Be(new DateTimeOffset(2026, 6, 15, 0, 0, 15, TimeSpan.Zero));
            var timersBeforeRelease = clock.TimerRegistrations;
            first.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            clock.Advance(TimeSpan.FromSeconds(15));
            var second = await recorder.WaitForCallAsync(1, _timeout);
            clock.GetUtcNow().Should().Be(new DateTimeOffset(2026, 6, 15, 0, 0, 30, TimeSpan.Zero));
            second.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    [Fact]
    public async Task Yearly_schedule_exceeding_45_days_chunks_delay_and_fires_at_exact_instant()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero);
        var targetUtc = new DateTimeOffset(2027, 1, 1, 3, 0, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 1 1 *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            // Advance across four 45-day chunks (180 days total); still before 2027-01-01.
            for (var i = 0; i < 4; i++)
            {
                var before = clock.TimerRegistrations;
                clock.Advance(TimeSpan.FromDays(45));
                await clock.WaitForTimerRegistrationAsync(before + 1, _timeout);
                recorder.CallsCount.Should().Be(0);
            }

            // Advance to 1 minute before target.
            var remainingMinusOne = targetUtc - clock.GetUtcNow() - TimeSpan.FromMinutes(1);
            clock.Advance(remainingMinusOne);
            recorder.CallsCount.Should().Be(0);

            // Crossing 2027-01-01 03:00 UTC fires the yearly sweep.
            clock.Advance(TimeSpan.FromMinutes(1));
            var call = await recorder.WaitForCallAsync(0, _timeout);
            clock.GetUtcNow().Should().Be(targetUtc);
            call.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    [Fact]
    public async Task Europe_London_DST_spring_forward_and_fall_back_fire_at_exact_local_UTC_instants()
    {
        // Spring forward in Europe/London: 2026-03-29 01:00 UTC -> 02:00 BST.
        // 03:00 local is 03:00 UTC on 2026-03-28 (GMT) and 02:00 UTC on 2026-03-29 (BST),
        // 23 hours apart.
        var springStart = new DateTimeOffset(2026, 3, 28, 2, 59, 0, TimeSpan.Zero);
        await AssertDstPairAsync(
            springStart,
            firstExpectedUtc: new DateTimeOffset(2026, 3, 28, 3, 0, 0, TimeSpan.Zero),
            secondExpectedUtc: new DateTimeOffset(2026, 3, 29, 2, 0, 0, TimeSpan.Zero)
        );

        // Fall back in Europe/London: 2026-10-25 01:00 UTC (02:00 BST -> 01:00 GMT).
        // 03:00 local is 02:00 UTC on 2026-10-24 (BST) and 03:00 UTC on 2026-10-25 (GMT),
        // 25 hours apart.
        var fallStart = new DateTimeOffset(2026, 10, 24, 1, 59, 0, TimeSpan.Zero);
        await AssertDstPairAsync(
            fallStart,
            firstExpectedUtc: new DateTimeOffset(2026, 10, 24, 2, 0, 0, TimeSpan.Zero),
            secondExpectedUtc: new DateTimeOffset(2026, 10, 25, 3, 0, 0, TimeSpan.Zero)
        );
    }

    [Fact]
    public async Task StopAsync_cancels_cleanly_while_parked_on_timer_and_while_mid_sweep()
    {
        // Case 1: parked on timer.
        var startUtc = new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero);
        var parkedClock = new ObservableFakeTimeProvider(startUtc);
        var parkedRecorder = new FakeSweepRecorder();
        var parkedServices = new ServiceCollection();
        parkedServices.AddSingleton<TimeProvider>(parkedClock);
        parkedServices.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );
        parkedServices.AddScoped<ScopeToken>();
        parkedServices.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            parkedRecorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        parkedServices.AddCohortWorker();

        await using (var provider = parkedServices.BuildServiceProvider())
        {
            var worker = provider.GetServices<IHostedService>().Single();
            await worker.StartAsync(CancellationToken.None);
            await parkedClock.WaitForTimerRegistrationAsync(1, _timeout);

            await worker.StopAsync(CancellationToken.None).WaitAsync(_timeout);
            parkedRecorder.CallsCount.Should().Be(0);
        }

        // Case 2: mid-sweep cancellation propagates stoppingToken and exits cleanly.
        var midClock = new ObservableFakeTimeProvider(
            new DateTimeOffset(2026, 6, 15, 2, 59, 0, TimeSpan.Zero)
        );
        var midRecorder = new FakeSweepRecorder();
        var midLogger = new CapturingLogger<CohortRetentionWorker>();
        var midServices = new ServiceCollection();
        midServices.AddSingleton<TimeProvider>(midClock);
        midServices.AddSingleton<ILogger<CohortRetentionWorker>>(midLogger);
        midServices.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );
        midServices.AddScoped<ScopeToken>();
        midServices.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            midRecorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        midServices.AddCohortWorker();

        await using (var provider = midServices.BuildServiceProvider())
        {
            var worker = provider.GetServices<IHostedService>().Single();
            await worker.StartAsync(CancellationToken.None);
            await midClock.WaitForTimerRegistrationAsync(1, _timeout);

            midClock.Advance(TimeSpan.FromMinutes(1));
            var inFlight = await midRecorder.WaitForCallAsync(0, _timeout);

            await worker.StopAsync(CancellationToken.None).WaitAsync(_timeout);
            inFlight.CancellationToken.IsCancellationRequested.Should().BeTrue();
            midLogger
                .Entries.Should()
                .BeEmpty("clean shutdown cancellation must not be logged as a sweep error");
        }
    }

    [Fact]
    public async Task Impossible_cron_date_with_no_next_occurrence_exits_cleanly()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 0 31 2 *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        var worker = (CohortRetentionWorker)provider.GetServices<IHostedService>().Single();
        await worker.StartAsync(CancellationToken.None);
        await worker.ExecuteTask!.WaitAsync(_timeout);
        await worker.StopAsync(CancellationToken.None);

        clock.TimerRegistrations.Should().Be(0);
        recorder.CallsCount.Should().Be(0);
        logger
            .Entries.Should()
            .ContainSingle(e =>
                e.Level == LogLevel.Warning
                && e.Message.Contains("0 0 31 2 *", StringComparison.Ordinal)
            );
    }

    [Fact]
    public async Task Logs_error_for_each_entity_failure_returned_by_sweep()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));
            var first = await recorder.WaitForCallAsync(0, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            first.Release.TrySetResult(
                new RetentionSweepResult(
                    Guid.NewGuid(),
                    startUtc,
                    startUtc,
                    [],
                    [
                        "No retention rule resolved for category 'audit' (entity 'AuditLog').",
                        "SoftDelete writer returned no column assignments for entity 'Note'.",
                    ]
                )
            );
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            var errors = logger.Entries.Where(e => e.Level == LogLevel.Error).ToList();
            errors.Should().HaveCount(2);
            errors[0].Message.Should().Contain("untenanted");
            errors[0]
                .Message.Should()
                .Contain("No retention rule resolved for category 'audit' (entity 'AuditLog').");
            errors[1].Message.Should().Contain("untenanted");
            errors[1]
                .Message.Should()
                .Contain("SoftDelete writer returned no column assignments for entity 'Note'.");
        });
    }

    [Fact]
    public async Task MultiTenant_enumerates_tenants_inside_TenantEnumeration_execution_scope()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var recordingScope = new RecordingExecutionScope();
        var ambientScope = new AmbientExecutionScope(recordingScope);
        var observedContexts = new List<RetentionExecutionContext?>();
        var tenantSource = new ScopeObservingTenantSource([new TenantContext(_tenantOneId)], () =>
            observedContexts.Add(ambientScope.Current)
        );

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<ILogger<CohortRetentionWorker>>(logger);
        services.AddSingleton<IRetentionExecutionScope>(ambientScope);
        services.AddDbContext<TenantedOnlyContext>(options =>
            options.UseNpgsql("Host=localhost;Database=cohort_unused")
        );
        services.AddCohort<TenantedOnlyContext>(options =>
            options.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(TimeSpan.FromMinutes(6));

            var call0 = await recorder.WaitForCallAsync(0, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            call0.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            var expectedContext = new RetentionExecutionContext.System(
                RetentionSystemWork.TenantEnumeration
            );
            observedContexts.Should().Equal(expectedContext);
            recordingScope.Contexts.Should().Equal(expectedContext);
            ambientScope.Current.Should().BeNull();
            call0
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            logger.Entries.Should().BeEmpty();
        });
    }

    [Fact]
    public async Task MultiTenant_enumerates_tenants_when_no_execution_scope_is_registered()
    {
        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();
        var logger = new CapturingLogger<CohortRetentionWorker>();
        var tenantSource = new FakeTenantSource([new TenantContext(_tenantOneId)]);

        var services = new ServiceCollection();
        services.AddSingleton<IRetentionTenantSource>(tenantSource);
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));

        await using var provider = services.BuildServiceProvider();
        provider.GetService<IRetentionExecutionScope>().Should().BeNull();

        var worker = new CohortRetentionWorker(
            provider.GetRequiredService<IServiceScopeFactory>(),
            BuildOptions(TenancyMode.MultiTenant, "0 3 * * *", "UTC"),
            clock,
            logger
        );
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await clock.WaitForTimerRegistrationAsync(1, _timeout);
            clock.Advance(TimeSpan.FromMinutes(6));

            var call0 = await recorder.WaitForCallAsync(0, _timeout);
            var timersBeforeRelease = clock.TimerRegistrations;
            call0.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            call0
                .Request.Should()
                .BeOfType<RetentionSweepRequest.TenantedRequest>()
                .Which.Tenant.Id.Should()
                .Be(_tenantOneId);
            tenantSource.CallCount.Should().Be(1);
            logger.Entries.Should().BeEmpty();
        }
        finally
        {
            recorder.ReleasePending(EmptyResult(clock.GetUtcNow()));
            await worker.StopAsync(CancellationToken.None);
        }
    }

    private static async Task AssertDstPairAsync(
        DateTimeOffset startUtc,
        DateTimeOffset firstExpectedUtc,
        DateTimeOffset secondExpectedUtc
    )
    {
        var clock = new ObservableFakeTimeProvider(startUtc);
        var recorder = new FakeSweepRecorder();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddCohort<TenantedOnlyContext>(options =>
            options.SingleTenant().Schedule("0 3 * * *").TimeZone("Europe/London")
        );
        services.AddScoped<ScopeToken>();
        services.AddScoped<IRetentionSweep>(sp => new ScopedFakeSweep(
            recorder,
            sp.GetRequiredService<ScopeToken>().Id
        ));
        services.AddCohortWorker();

        await using var provider = services.BuildServiceProvider();
        await WithStartedWorkerAsync(provider, clock, recorder, async () =>
        {
            clock.Advance(firstExpectedUtc - startUtc - TimeSpan.FromSeconds(1));
            recorder.CallsCount.Should().Be(0);

            clock.Advance(TimeSpan.FromSeconds(1));
            var first = await recorder.WaitForCallAsync(0, _timeout);
            clock.GetUtcNow().Should().Be(firstExpectedUtc);
            var timersBeforeRelease = clock.TimerRegistrations;
            first.Release.TrySetResult(EmptyResult(startUtc));
            await clock.WaitForTimerRegistrationAsync(timersBeforeRelease + 1, _timeout);

            clock.Advance(secondExpectedUtc - firstExpectedUtc - TimeSpan.FromSeconds(1));
            recorder.CallsCount.Should().Be(1);

            clock.Advance(TimeSpan.FromSeconds(1));
            var second = await recorder.WaitForCallAsync(1, _timeout);
            clock.GetUtcNow().Should().Be(secondExpectedUtc);
            second.Release.TrySetResult(EmptyResult(startUtc));
        });
    }

    private static async Task WithStartedWorkerAsync(
        ServiceProvider provider,
        ObservableFakeTimeProvider clock,
        FakeSweepRecorder recorder,
        Func<Task> run
    )
    {
        var worker = provider.GetServices<IHostedService>().Single();
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await clock.WaitForTimerRegistrationAsync(1, _timeout);
            await run();
        }
        finally
        {
            recorder.ReleasePending(EmptyResult(clock.GetUtcNow()));
            await worker.StopAsync(CancellationToken.None);
        }
    }

    private static CohortOptions BuildOptions(
        TenancyMode tenancyMode,
        string? schedule,
        string timeZone
    ) =>
        new(
            tenancyMode,
            tenancyMode == TenancyMode.MultiTenant ? "TenantId" : null,
            softDeleteWriter: null,
            anonymisedAtPropertyName: null,
            anonymiseUpdateHook: null,
            batchSize: 500,
            lockTimeout: TimeSpan.FromSeconds(5),
            schedule: schedule,
            timeZone: timeZone
        );

    private static RetentionSweepResult EmptyResult(DateTimeOffset at) =>
        new(Guid.NewGuid(), at, at, [], []);

    private sealed class ScopeToken
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    private sealed record RecordedSweep(
        RetentionSweepRequest Request,
        Guid ScopeId,
        TaskCompletionSource<RetentionSweepResult> Release,
        CancellationToken CancellationToken
    );

    private sealed class FakeSweepRecorder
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

        public Task<RetentionSweepResult> RecordAsync(
            RetentionSweepRequest request,
            Guid scopeId,
            CancellationToken cancellationToken
        )
        {
            var release = new TaskCompletionSource<RetentionSweepResult>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            TaskCompletionSource? signal;
            lock (_gate)
            {
                _calls.Add(new RecordedSweep(request, scopeId, release, cancellationToken));
                signal = _signal;
                _signal = null;
            }

            signal?.TrySetResult();
            return release.Task.WaitAsync(cancellationToken);
        }

        public async Task<RecordedSweep> WaitForCallAsync(int index, TimeSpan timeout)
        {
            while (true)
            {
                TaskCompletionSource signal;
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
    }

    private sealed class ScopedFakeSweep(FakeSweepRecorder recorder, Guid scopeId) : IRetentionSweep
    {
        public Task<RetentionSweepResult> ExecuteAsync(
            RetentionSweepRequest request,
            CancellationToken cancellationToken = default
        ) => recorder.RecordAsync(request, scopeId, cancellationToken);
    }

    private sealed class FakeTenantSource(IReadOnlyList<TenantContext> tenants)
        : IRetentionTenantSource
    {
        public int CallCount { get; private set; }

        public bool FailNextCall { get; set; }

        public Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
            CancellationToken cancellationToken = default
        )
        {
            CallCount++;
            if (FailNextCall)
            {
                FailNextCall = false;
                throw new InvalidOperationException("tenant source down");
            }

            return Task.FromResult(tenants);
        }
    }

    private sealed record LogEntry(LogLevel Level, Exception? Exception, string Message);

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        private readonly object _gate = new();
        private readonly List<LogEntry> _entries = [];

        public IReadOnlyList<LogEntry> Entries
        {
            get
            {
                lock (_gate)
                {
                    return [.. _entries];
                }
            }
        }

        public IDisposable BeginScope<TState>(TState state)
            where TState : notnull => NullDisposable.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            lock (_gate)
            {
                _entries.Add(new LogEntry(logLevel, exception, formatter(state, exception)));
            }
        }

        private sealed class NullDisposable : IDisposable
        {
            public static readonly NullDisposable Instance = new();

            public void Dispose() { }
        }
    }

    private sealed class SequenceTenantSource(IReadOnlyList<IReadOnlyList<TenantContext>> responses)
        : IRetentionTenantSource
    {
        private int _index;

        public Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
            CancellationToken cancellationToken = default
        )
        {
            var current = _index < responses.Count ? responses[_index++] : [];
            return Task.FromResult(current);
        }
    }

    private sealed class AmbientExecutionScope(RecordingExecutionScope recorder)
        : IRetentionExecutionScope
    {
        private readonly AsyncLocal<RetentionExecutionContext?> _current = new();

        public RetentionExecutionContext? Current => _current.Value;

        public Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        ) =>
            recorder.RunAsync(
                context,
                async () =>
                {
                    var previous = _current.Value;
                    _current.Value = context;
                    try
                    {
                        await work().ConfigureAwait(false);
                    }
                    finally
                    {
                        _current.Value = previous;
                    }
                },
                cancellationToken
            );
    }

    private sealed class ScopeObservingTenantSource(
        IReadOnlyList<TenantContext> tenants,
        Action onGetTenants
    ) : IRetentionTenantSource
    {
        public Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
            CancellationToken cancellationToken = default
        )
        {
            onGetTenants();
            return Task.FromResult(tenants);
        }
    }

    [Retain("11111111-1111-1111-1111-111111111111", nameof(CreatedAt))]
    private sealed class TenantedItem
    {
        public Guid Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("22222222-2222-2222-2222-222222222222", nameof(CreatedAt))]
    [RetentionTenantless]
    private sealed class GlobalAuditItem
    {
        public Guid Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [RetentionTenantless]
    private sealed class UnretainedTenantlessItem
    {
        public Guid Id { get; set; }
    }

    private sealed class TenantedOnlyContext(DbContextOptions<TenantedOnlyContext> options)
        : DbContext(options)
    {
        public DbSet<TenantedItem> Items => Set<TenantedItem>();

        public DbSet<UnretainedTenantlessItem> Unretained => Set<UnretainedTenantlessItem>();
    }

    private sealed class WithTenantlessContext(DbContextOptions<WithTenantlessContext> options)
        : DbContext(options)
    {
        public DbSet<TenantedItem> Items => Set<TenantedItem>();

        public DbSet<GlobalAuditItem> GlobalAudits => Set<GlobalAuditItem>();
    }
}
