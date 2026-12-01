using Cohort.Application;
using Cohort.Modules.Registry.Application;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Registry;

internal static class RegistryModule
{
    internal static IServiceCollection AddRegistryModule(this IServiceCollection services)
    {
        services.AddSingleton<CohortReadinessCache>();
        services.AddSingleton<CohortInventoryCache>();
        services.AddScoped<ICohortReadiness, PostgresCohortReadiness>();
        services.AddScoped<IRetentionReadiness, RetentionReadinessService>();
        services.AddScoped<IRetentionInventory, EfRetentionInventory>();
        services.AddScoped<IForeignKeyGraphReader, PostgresForeignKeyGraphReader>();
        return services;
    }
}
