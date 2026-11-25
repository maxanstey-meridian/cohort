using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Cohort.Tests;

public sealed class ShortfallPlumbingCalibrationTests
{
    [Fact]
    public void NormalTest_PassesUnderDefaultFilter()
    {
        HoldGuard.SqlState.Should().Be("CH001");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task ShortfallCalibration_FailsUntilSliceIsImplemented()
    {
        var services = new ServiceCollection();
        services.AddCohort<TestDbContext>(options => options.SingleTenant());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        var request = new PlaceHoldRequest(
            Guid.NewGuid(),
            RetainedRow.ForKey(Guid.NewGuid(), null, 1),
            "shortfall calibration"
        );

        var outcome = await holds.PlaceAsync(request);
        outcome.Should().Be(PlaceHoldOutcome.Placed);
    }

    private sealed class TestDbContext : DbContext;
}
