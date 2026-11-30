# Host Delete Guard

`IHostDeleteGuard` protects user-initiated application deletes against active legal holds and positive `LegalMin` floors across the target rows and every cascade-reachable retained descendant.

## Wrapping Application Deletes

Inject `IHostDeleteGuard` and wrap your delete logic inside `ExecuteAsync`:

```csharp
using Cohort.Application;
using Cohort.Domain;

var target = RetainedRow.ForKey(
    RetentionEntityIds.Of<Invoice>(),
    tenantId,
    invoice.Id
);

var outcome = await hostDeleteGuard.ExecuteAsync(
    [target],
    async ct =>
    {
        dbContext.Invoices.Remove(invoice);
        await dbContext.SaveChangesAsync(ct);
    },
    tenant: new TenantContext(tenantId),
    cancellationToken: cancellationToken
);

if (outcome == HostDeleteOutcome.Protected)
{
    // Abort or inform the caller: a hold or positive LegalMin protects this row or a descendant.
}
```

In single-tenant mode (or when deleting `[RetentionTenantless]` entities), pass `tenant: null` and `tenantId: null` on `RetainedRow.ForKey`. In multi-tenant mode, all tenanted rows in a single `ExecuteAsync` call must share the same `TenantId` (and match `tenant.Id` when `tenant` is supplied).

## How Protection Works

When `ExecuteAsync` runs:

1. **Readiness and rule resolution:** Cohort ensures readiness and resolves `LegalMin` via `IRetentionRuleProvider` for the target entities and any cascade-reachable retained descendants.
2. **Cascade-reachable locking to fixpoint:** Using live `pg_catalog.pg_constraint` edges, Cohort locks the target rows `FOR UPDATE` and walks `ON DELETE CASCADE` edges recursively to fixpoint—including through unmarked intermediate tables, TPH/TPT/TPC inheritance hierarchies, and self-referencing cascades.
3. **Hold and `LegalMin` checks:** Once all reachable rows are locked, Cohort checks `retention_holds` and evaluates every positive `LegalMin` (`LegalMin` that is neither `null` nor `RetentionPeriod.Zero`) against each affected row's anchor column.
4. **Execute or protect:**
   - If any target row or cascade-reachable retained descendant is held or still within `LegalMin`, Cohort skips `deleteAction`, rolls back any internal savepoint, and returns `HostDeleteOutcome.Protected`.
   - Otherwise, Cohort invokes `deleteAction` inside the active transaction and returns `HostDeleteOutcome.Executed`.

## Transaction Enlistment

`IHostDeleteGuard` checks for an active transaction on your `DbContext` or `NpgsqlConnection`:

- **Inside a caller transaction** (such as `await dbContext.Database.BeginTransactionAsync()` or `TransactionScope`): Cohort enlists via a PostgreSQL savepoint, restores `lock_timeout` on exit, and leaves commit or rollback to your caller transaction.
- **Without a caller transaction:** Cohort opens an owned `READ COMMITTED` transaction around the lock check and `deleteAction`, committing if `deleteAction` succeeds and rolling back if it throws or returns `Protected`.

::: tip Direct SQL deletes still hit triggers
Even if application code skips `IHostDeleteGuard` and executes `DELETE` or `TRUNCATE` directly, PostgreSQL hold-guard triggers still reject held rows with SQLSTATE `CH001`. `IHostDeleteGuard` adds `LegalMin` protection and cascade-reachable pre-checks before running your EF Core or SQL delete action.
:::
