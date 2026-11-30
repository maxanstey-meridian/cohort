# Legal Holds

Legal holds freeze individual retained rows against sweeps, data-subject erasure, host deletes through `IHostDeleteGuard`, and direct SQL `DELETE` or `TRUNCATE` statements.

## Placing, Listing, and Removing Holds

Inject `IRetentionHolds` to manage holds by `RetainedRow.ForKey(...)`:

```csharp
using Cohort.Application;
using Cohort.Domain;

var row = RetainedRow.ForKey(
    RetentionEntityIds.Of<Invoice>(),
    tenantId: null, // or the tenant Guid in MultiTenant mode
    invoice.Id      // pass multiple values in PK order for composite keys
);

var outcome = await retentionHolds.PlaceAsync(
    new PlaceHoldRequest(
        HoldId: Guid.NewGuid(),
        Row: row,
        Reason: "Litigation hold #2026-041",
        ExpiresAt: null // or a DateTimeOffset when the hold expires automatically
    ),
    cancellationToken
);
```

### `PlaceHoldOutcome`

| Value | Meaning |
|---|---|
| `Placed` | The target row exists (and belongs to the specified tenant), was locked `FOR SHARE`, and the hold was written to `retention_holds`. |
| `RowNotFound` | No matching row exists in the target table (or tenant). |
| `HoldIdInUse` | A hold with the same `HoldId` already exists in `retention_holds`. |

Because `PlaceAsync` locks the target row before inserting into `retention_holds`, and Cohort's sweep engine separates locking (`FOR UPDATE SKIP LOCKED`) from hold classification across statements in `READ COMMITTED`, concurrent `PlaceAsync` commits are never missed by an in-flight sweep.

### Inspecting and Removing Holds

```csharp
// List active (unremoved and unexpired) holds on a row
IReadOnlyList<RetentionHold> activeHolds =
    await retentionHolds.ListActiveAsync(row, cancellationToken);

// Remove a hold (soft-closes removed_at on retention_holds)
await retentionHolds.RemoveAsync(holdId, tenant: null, cancellationToken);
```

In `MultiTenant` mode, `RemoveAsync` requires the matching `TenantContext` for tenanted holds and enforces `tenant_id = @tenantId` (or `tenant_id IS NULL` when `tenant` is `null`).

## PostgreSQL `CH001` Trigger Enforcement

Cohort protects held rows even when code bypasses `IRetentionSweep` and `IHostDeleteGuard` by issuing raw SQL `DELETE` or `TRUNCATE` statements.

Hold-guard triggers are installed on every retained table (and recursively on every partitioned table and its leaf partitions):

- `AFTER DELETE ... FOR EACH STATEMENT` (`cohort_guard_delete_<entityId>`) inspects `OLD TABLE` transition rows, computes each row's canonical key via `cohort_key_text`, and raises an exception with SQLSTATE **`CH001`** (`HoldGuard.SqlState`) if any deleted row has an active hold.
- `BEFORE TRUNCATE ... FOR EACH STATEMENT` (`cohort_guard_truncate_<entityId>`) raises SQLSTATE **`CH001`** if any active hold exists for that `entity_id`.

Catching a direct hold violation in application code:

```csharp
using Cohort.Domain;
using Npgsql;

try
{
    await dbContext.Database.ExecuteSqlInterpolatedAsync(
        $"DELETE FROM invoices WHERE id = {invoiceId}",
        cancellationToken
    );
}
catch (PostgresException ex) when (ex.SqlState == HoldGuard.SqlState) // "CH001"
{
    // Blocked by an active legal hold at the PostgreSQL boundary
}
```

### When Triggers Are Installed

Hold-guard functions and triggers are installed in either of two ways:

1. **Automatically on first readiness check** (`EnsureReadyAsync`), including when new leaf partitions are attached to a partitioned table.
2. **Explicitly in EF Core migrations** using `migrationBuilder.CreateCohortHoldGuard(cohortSchema)` and `migrationBuilder.GuardHeldRows(table, entityId, schema, cohortSchema)`, or by running `IRetentionReadiness.EnsureReadyAsync` from a privileged migration job. See [Tenant Isolation](/guides/tenant-isolation#least-privilege-deployments-and-rls) for least-privilege setups.
