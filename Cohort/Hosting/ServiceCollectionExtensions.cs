using Cohort.Application;
using Cohort.Modules.Erasure;
using Cohort.Modules.Holds;
using Cohort.Modules.Registry;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Cohort.Hosting;

/// <summary>Dependency injection registration extensions for Cohort.</summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers Cohort services and options for the specified EF Core
    /// <typeparamref name="TContext"/>.
    /// </summary>
    /// <typeparam name="TContext">The host EF Core <see cref="DbContext"/> type.</typeparam>
    public static IServiceCollection AddCohort<TContext>(
        this IServiceCollection services,
        Action<CohortOptionsBuilder> configure
    )
        where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var builder = new CohortOptionsBuilder();
        configure(builder);
        var options = builder.Build();

        services.AddSingleton(options);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(RetentionExecutionScope.Unisolated);
        services.AddScoped<ICohortDbContextAccessor, CohortDbContextAccessor<TContext>>();
        services.AddScoped<
            IAnonymiseValueFactoryResolver,
            ServiceProviderAnonymiseValueFactoryResolver
        >();
        services.AddRegistryModule();
        services.AddHoldsModule();
        services.AddRetentionModule();
        services.AddErasureModule();

        return services;
    }

    /// <summary>Registers the scheduled background retention worker.</summary>
    public static IServiceCollection AddCohortWorker(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, CohortRetentionWorker>()
        );
        return services;
    }

    /// <summary>
    /// Registers an in-transaction retirement step for the specified retained entity type.
    /// </summary>
    /// <typeparam name="TEntity">The retained entity type.</typeparam>
    /// <typeparam name="TStep">The retirement step implementation type.</typeparam>
    public static IServiceCollection AddRetirementStep<TEntity, TStep>(
        this IServiceCollection services
    )
        where TStep : class, IRetentionStep<TEntity>
    {
        ArgumentNullException.ThrowIfNull(services);
        return services.AddRetentionStep<TEntity, TStep>();
    }
}
