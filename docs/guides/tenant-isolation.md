# Tenant Isolation

Cohort requires explicit tenancy configuration at the composition root and provides first-class support for multi-tenant schemas, shared tenantless tables, and PostgreSQL Row-Level Security (RLS).

## `SingleTenant()` vs `MultiTenant(...)`

Configure tenancy on `CohortOptionsBuilder`:

```csharp
// Single-tenant host
services.AddCohort<AppDbContext>(options => options.SingleTenant());

// Multi-tenant host with a default Guid tenant property name
services.AddCohort<AppDbContext>(options => options.MultiTenant("TenantId"));
```

Cohort never guesses a tenant column name. Leaving tenancy unconfigured (`TenancyMode.Unconfigured`) fails readiness with `CohortReadinessException`.

### `[RetentionTenant]` and `[RetentionTenantless]`

In `MultiTenant` mode, every retained entity must belong to one of three shapes:

1. **Convention property:** Has a mapped property matching the name passed to `MultiTenant(tenantPropertyName)` whose CLR or `ValueConverter` provider type is `Guid` (or `Guid?`).
2. **Explicit `[RetentionTenant]`:** Decorates a specific `Guid` / `Guid?` (or `Guid`-converted) property with `[RetentionTenant]` when a table uses a different property name. At most one `[RetentionTenant]` property is allowed per entity.
3. **Explicit `[RetentionTenantless]`:** Decorates the class with `[RetentionTenantless]` when the table stores shared, cross-tenant data.

Mixing `[RetentionTenant]` and `[RetentionTenantless]` on the same entity—or omitting both when the entity lacks the default tenant property—causes `CohortReadinessException`.

## Enumerating Tenants (`IRetentionTenantSource`)

For scheduled background sweeps (`AddCohortWorker`) and multi-tenant `cohort dry-run` CLI commands, implement `IRetentionTenantSource`:

```csharp
using Cohort.Application;
using Cohort.Domain;

public sealed class AppRetentionTenantSource(AppDbContext dbContext) : IRetentionTenantSource
{
    public async Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
        CancellationToken cancellationToken = default
    )
    {
        return await dbContext.Tenants
            .Select(t => new TenantContext(t.Id, t.Jurisdiction, null))
            .ToListAsync(cancellationToken);
    }
}
```

Each `TenantContext` carries `Id`, optional `Jurisdiction`, and optional `Tags` (`IReadOnlyDictionary<string, string>`), which are forwarded to `IRetentionRuleProvider.ResolveAsync`.

## `IRetentionExecutionScope` and PostgreSQL RLS

Every database operation and tenant enumeration performed by Cohort runs inside `IRetentionExecutionScope.RunAsync(context, work, cancellationToken)`. When you register no custom implementation, Cohort defaults to `RetentionExecutionScope.Unisolated`.

If your PostgreSQL database enforces Row-Level Security policies using a session setting such as `app.tenant_id` (and perhaps `app.bypass_rls` for system work), implement `IRetentionExecutionScope`:

```csharp
using Cohort.Application;
using Microsoft.EntityFrameworkCore;

public sealed class PostgresRlsExecutionScope(AppDbContext dbContext) : IRetentionExecutionScope
{
    public async Task RunAsync(
        RetentionExecutionContext context,
        Func<Task> work,
        CancellationToken cancellationToken = default
    )
    {
        await using var tx = await dbContext.Database.BeginTransactionAsync(cancellationToken);

        switch (context)
        {
            case RetentionExecutionContext.Tenant tenanted:
                await dbContext.Database.ExecuteSqlAsync(
                    $"SELECT set_config('app.tenant_id', {tenanted.TenantId.ToString()}, true), set_config('app.bypass_rls', 'off', true)",
                    cancellationToken
                );
                break;

            case RetentionExecutionContext.System system:
                // system.Work is Readiness, TenantlessPass, or TenantEnumeration
                await dbContext.Database.ExecuteSqlAsync(
                    $"SELECT set_config('app.tenant_id', '', true), set_config('app.bypass_rls', 'on', true)",
                    cancellationToken
                );
                break;
        }

        await work();
        await tx.CommitAsync(cancellationToken);
    }
}
```

Register your implementation in DI before calling `AddCohort<AppDbContext>(...)` (or replace it after; `AddCohort` uses `TryAddSingleton` for `RetentionExecutionScope.Unisolated`, so scoped or singleton host registrations take precedence).

::: info `RetentionExecutionContext` variants
- `RetentionExecutionContext.Tenant(Guid TenantId)` wraps tenant-scoped sweeps, previews, erasures, hold operations on tenanted rows, and tenanted `IHostDeleteGuard` calls.
- `RetentionExecutionContext.System(RetentionSystemWork Work)` wraps `RetentionSystemWork.Readiness`, `RetentionSystemWork.TenantlessPass` (single-tenant operations and `[RetentionTenantless]` entities), and `RetentionSystemWork.TenantEnumeration` (`IRetentionTenantSource.GetTenantsAsync`).
:::

## Least-Privilege Deployments and RLS

Runtime application roles often lack PostgreSQL DDL privileges (`CREATE FUNCTION`, `CREATE TRIGGER`, or ownership of retained tables). Cohort supports zero-DDL runtime roles in two ways:

1. **Install in EF Core migrations:** Call `migrationBuilder.CreateCohortHoldGuard()` and `migrationBuilder.GuardHeldRows(table, entityId, schema, cohortSchema)` inside your migrations.
2. **Dedicated migration-job readiness pass:** Run `IRetentionReadiness.EnsureReadyAsync` during deployment using a table-owner connection. `IRetentionReadiness` does **not** require `IRetentionRuleProvider` to be registered, so a minimal migration/ops host can verify the schema and install triggers before the least-privilege application starts.

When hold-guard functions and triggers are already installed, `IRetentionReadiness.EnsureReadyAsync` detects them in `pg_catalog` and skips all runtime DDL.

Because `cohort_guard_delete` and `cohort_guard_truncate` are created with `SECURITY DEFINER`, direct `DELETE` and `TRUNCATE` triggers can query `retention_holds` reliably even when RLS policies restrict the caller's role.
