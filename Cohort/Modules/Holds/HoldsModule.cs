using Cohort.Application;
using Cohort.Modules.Holds.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Holds;

internal static class HoldsModule
{
    internal static IServiceCollection AddHoldsModule(this IServiceCollection services)
    {
        services.AddScoped<IRetentionHolds, StubRetentionHolds>();
        return services;
    }
}
