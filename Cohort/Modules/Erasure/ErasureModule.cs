using Cohort.Application;
using Cohort.Modules.Erasure.Application;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Erasure;

internal static class ErasureModule
{
    internal static IServiceCollection AddErasureModule(this IServiceCollection services)
    {
        services.AddScoped<IRetentionErasure, RetentionErasureService>();
        return services;
    }
}
