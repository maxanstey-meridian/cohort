using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Describes a request to run a retention sweep.</summary>
public abstract record RetentionSweepRequest
{
    private RetentionSweepRequest(DateTimeOffset? at)
    {
        At = at;
    }

    /// <summary>Gets the optional UTC evaluation timestamp overriding the injected clock.</summary>
    public DateTimeOffset? At { get; }

    /// <summary>Creates a sweep request scoped to a single tenant.</summary>
    public static TenantedRequest Tenanted(TenantContext tenant, DateTimeOffset? at = null)
    {
        ArgumentNullException.ThrowIfNull(tenant);
        return new TenantedRequest(tenant, at);
    }

    /// <summary>Creates a sweep request for single-tenant hosts or tenantless entities.</summary>
    public static UntenantedRequest Untenanted(DateTimeOffset? at = null) => new(at);

    /// <summary>A retention sweep request scoped to a single tenant.</summary>
    public sealed record TenantedRequest : RetentionSweepRequest
    {
        internal TenantedRequest(TenantContext tenant, DateTimeOffset? at)
            : base(at)
        {
            Tenant = tenant;
        }

        /// <summary>Gets the tenant context for the sweep.</summary>
        public TenantContext Tenant { get; }
    }

    /// <summary>A retention sweep request without a tenant scope.</summary>
    public sealed record UntenantedRequest : RetentionSweepRequest
    {
        internal UntenantedRequest(DateTimeOffset? at)
            : base(at) { }
    }
}
