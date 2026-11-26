using Cohort.Application;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Retention;

internal static class RetentionModule
{
    internal static IServiceCollection AddRetentionModule(this IServiceCollection services)
    {
        services.AddScoped<IRetentionRunLedger, PostgresRetentionRunLedger>();
        services.AddScoped<IPurgeBatchStore, PostgresPurgeBatchStore>();
        services.AddScoped<IRetentionSweep, RetentionSweepService>();
        services.AddScoped<IHostDeleteGuard, StubHostDeleteGuard>();
        return services;
    }
}
