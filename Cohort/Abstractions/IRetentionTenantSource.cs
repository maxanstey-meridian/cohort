using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Enumerates active tenants for the scheduled retention worker.</summary>
public interface IRetentionTenantSource
{
    /// <summary>Returns the tenants to sweep on a scheduled run.</summary>
    public Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
        CancellationToken cancellationToken = default
    );
}
