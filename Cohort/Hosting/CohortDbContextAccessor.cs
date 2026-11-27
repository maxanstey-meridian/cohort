using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Hosting;

internal sealed class CohortDbContextAccessor<TContext>(IServiceProvider serviceProvider)
    : ICohortDbContextAccessor
    where TContext : DbContext
{
    public DbContext GetRequiredDbContext() => serviceProvider.GetRequiredService<TContext>();

    public IDbContextOptions? GetDbContextOptions() =>
        serviceProvider.GetService<DbContextOptions<TContext>>()
        ?? (IDbContextOptions?)serviceProvider.GetService<DbContextOptions>();

    public DbContext? TryGetDbContext() => serviceProvider.GetService<TContext>();
}
