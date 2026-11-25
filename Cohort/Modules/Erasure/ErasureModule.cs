using Cohort.Application;
using Cohort.Modules.Erasure.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Modules.Erasure;

internal static class ErasureModule
{
    internal static IServiceCollection AddErasureModule(this IServiceCollection services)
    {
        services.AddScoped<IRetentionErasure, StubRetentionErasure>();
        return services;
    }
}
