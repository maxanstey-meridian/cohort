using Cohort.Application;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Cohort.Modules.Retention;

internal static class RetentionModule
{
    internal static IServiceCollection AddRetentionModule(this IServiceCollection services)
    {
        services.AddScoped<IRetentionRunLedger, PostgresRetentionRunLedger>();
        services.AddScoped<RetentionStepBatchExecutor>();
        services.AddScoped<IPurgeBatchStore, PostgresPurgeBatchStore>();
        services.AddScoped<ISoftDeleteBatchStore, PostgresSoftDeleteBatchStore>();
        services.AddScoped<IAnonymiseBatchStore, PostgresAnonymiseBatchStore>();
        services.AddScoped<ICallerTransactionCheck, PostgresCallerTransactionCheck>();
        services.AddScoped<RetentionRunPipeline>();
        services.AddScoped<IRetentionSweep, RetentionSweepService>();
        services.AddScoped<IRetentionErasure, RetentionErasureService>();
        services.AddScoped<IRetentionPreviewStore, PostgresRetentionPreviewStore>();
        services.AddScoped<IRetentionPreview, RetentionPreviewService>();
        services.AddScoped<IHostDeleteGuardStore, PostgresHostDeleteGuardStore>();
        services.AddScoped<IHostDeleteGuard, HostDeleteGuardService>();
        return services;
    }

    internal static IServiceCollection AddRetentionStep<TEntity, TStep>(
        this IServiceCollection services
    )
        where TStep : class, IRetentionStep<TEntity>
    {
        services.TryAddScoped<TStep>();
        services.AddScoped<IRetentionStepExecutor, TypedRetentionStepExecutor<TEntity, TStep>>();
        return services;
    }
}
