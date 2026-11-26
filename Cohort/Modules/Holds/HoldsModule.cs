using Cohort.Application;
using Cohort.Modules.Holds.Application;
using Cohort.Modules.Holds.Application.Ports;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Holds.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Holds;

internal static class HoldsModule
{
    internal static IServiceCollection AddHoldsModule(this IServiceCollection services)
    {
        services.AddSingleton<IHoldSqlContract, HoldSqlContract>();
        services.AddScoped<IHoldStore, PostgresHoldStore>();
        services.AddScoped<IRetentionHolds, RetentionHoldsService>();
        return services;
    }
}
