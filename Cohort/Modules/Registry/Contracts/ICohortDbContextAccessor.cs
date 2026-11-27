using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace Cohort.Modules.Registry.Contracts;

internal interface ICohortDbContextAccessor
{
    public DbContext GetRequiredDbContext();

    public IDbContextOptions? GetDbContextOptions() => null;

    public DbContext? TryGetDbContext() => null;
}
