using Cohort.Application;
using Cohort.Modules.Retention.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Retention;

internal static class RetentionModule
{
    internal static IServiceCollection AddRetentionModule(this IServiceCollection services)
    {
        services.AddScoped<IRetentionSweep, StubRetentionSweep>();
        services.AddScoped<IHostDeleteGuard, StubHostDeleteGuard>();
        return services;
    }
}
