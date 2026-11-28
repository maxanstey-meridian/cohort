using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Registry;

internal static class RegistryModule
{
    internal static IServiceCollection AddRegistryModule(this IServiceCollection services)
    {
        services.AddSingleton<CohortReadinessCache>();
        services.AddScoped<ICohortReadiness, PostgresCohortReadiness>();
        services.AddScoped<IForeignKeyGraphReader, PostgresForeignKeyGraphReader>();
        return services;
    }
}
