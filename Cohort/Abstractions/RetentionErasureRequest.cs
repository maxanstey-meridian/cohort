using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Describes a request to erase a data subject's rows across retained entities.</summary>
public abstract record RetentionErasureRequest
{
    private RetentionErasureRequest(
        ErasureScope scope,
        DateTimeOffset? at,
        ErasureTransaction transaction
    )
    {
        Scope = scope;
        At = at;
        Transaction = transaction;
    }

    /// <summary>Gets the data-subject scope to erase.</summary>
    public ErasureScope Scope { get; }

    /// <summary>Gets the optional UTC timestamp overriding the injected clock.</summary>
    public DateTimeOffset? At { get; }

    /// <summary>Gets the transaction ownership mode for the erasure run.</summary>
    public ErasureTransaction Transaction { get; }

    /// <summary>Creates an erasure request scoped to a single tenant.</summary>
    public static TenantedRequest Tenanted(
        TenantContext tenant,
        ErasureScope scope,
        DateTimeOffset? at = null,
        ErasureTransaction transaction = ErasureTransaction.Owned
    )
    {
        ArgumentNullException.ThrowIfNull(tenant);
        ArgumentNullException.ThrowIfNull(scope);
        return new TenantedRequest(tenant, scope, at, transaction);
    }

    /// <summary>
    /// Creates an erasure request for single-tenant hosts or tenantless entities.
    /// </summary>
    public static UntenantedRequest Untenanted(
        ErasureScope scope,
        DateTimeOffset? at = null,
        ErasureTransaction transaction = ErasureTransaction.Owned
    )
    {
        ArgumentNullException.ThrowIfNull(scope);
        return new UntenantedRequest(scope, at, transaction);
    }

    /// <summary>An erasure request scoped to a single tenant.</summary>
    public sealed record TenantedRequest : RetentionErasureRequest
    {
        internal TenantedRequest(
            TenantContext tenant,
            ErasureScope scope,
            DateTimeOffset? at,
            ErasureTransaction transaction
        )
            : base(scope, at, transaction)
        {
            Tenant = tenant;
        }

        /// <summary>Gets the tenant context for the erasure.</summary>
        public TenantContext Tenant { get; }
    }

    /// <summary>An erasure request without a tenant scope.</summary>
    public sealed record UntenantedRequest : RetentionErasureRequest
    {
        internal UntenantedRequest(
            ErasureScope scope,
            DateTimeOffset? at,
            ErasureTransaction transaction
        )
            : base(scope, at, transaction) { }
    }
}
