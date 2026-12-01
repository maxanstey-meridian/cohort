# Running Retention

You can execute retention on demand through `IRetentionSweep`, schedule it automatically with `AddCohortWorker`, or enlist Cohort inside your own PostgreSQL transactions.

## Manual Sweeps (`IRetentionSweep`)

Inject `IRetentionSweep` and invoke `ExecuteAsync`:

```csharp
using Cohort.Application;
using Cohort.Domain;

// Single-tenant host or [RetentionTenantless] entities in a multi-tenant host:
RetentionSweepResult result = await retentionSweep.ExecuteAsync(
    RetentionSweepRequest.Untenanted(),
    cancellationToken
);

// Multi-tenant host for a specific tenant:
RetentionSweepResult tenantResult = await retentionSweep.ExecuteAsync(
    RetentionSweepRequest.Tenanted(tenantContext, at: null),
    cancellationToken
);
```

Each `EntitySweepCount` in `RetentionSweepResult.Counts` reports:

- `Affected` — Rows retired by `Purge`, `SoftDelete`, or `Anonymise`.
- `HeldCount` — Due rows protected by an active hold.
- `BlockedCount` — Due rows blocked by foreign-key constraints or cascade-reachable retained rows.
- `SkippedCount` — Due rows already soft-deleted or anonymised.
- `NullAnchorCount` — Rows where a nullable anchor column was `NULL`.
- `RetainedCount` — Rows not yet due (within `Period` or `LegalMin`).
- `DeferredCount` — Due rows that could not be locked (e.g., locked concurrently under `FOR UPDATE SKIP LOCKED`) or were deferred by a batch boundary/trigger.

## Background Worker (`AddCohortWorker`)

Configure `Schedule(...)` and `TimeZone(...)` on `CohortOptionsBuilder`, then call `AddCohortWorker()`:

```csharp
services.AddCohort<AppDbContext>(options =>
    options
        .MultiTenant("TenantId")
        .Schedule("0 2 * * *") // Daily at 02:00 Europe/London
        .TimeZone("Europe/London")
);
services.AddCohortWorker();
```

`AddCohortWorker` registers a `BackgroundService` powered by `Cronos` and `TimeProvider`:

- Supports both standard 5-field cron expressions (`0 2 * * *`) and 6-field expressions with seconds (`0 0 2 * * *`).
- Evaluates the next occurrence in `CohortOptions.TimeZone` via `TimeProvider`.
- In `SingleTenant` mode, runs `RetentionSweepRequest.Untenanted()` on each tick.
- In `MultiTenant` mode, enumerates tenants via `IRetentionTenantSource` (inside `RetentionSystemWork.TenantEnumeration`), runs `RetentionSweepRequest.Tenanted(tenant)` for each tenant, and finishes with an untenanted pass if any retained entity carries `[RetentionTenantless]`.
- Intentionally omits distributed run locks, leader election, and catch-up replay: concurrent worker pods rely on `FOR UPDATE SKIP LOCKED` row locking and idempotent batch sweeps.

## Caller Transactions and Concurrency

Cohort detects and enlists in active caller transactions automatically across:

- EF Core `await dbContext.Database.BeginTransactionAsync()` and `UseTransaction(...)`
- Ambient `System.Transactions.TransactionScope`
- Raw `NpgsqlTransaction` or raw SQL `BEGIN` on the `DbContext` connection

When a caller transaction is active, Cohort wraps each internal unit of work in a `SAVEPOINT`, applies `SET LOCAL lock_timeout` for the batch (`CohortOptions.LockTimeout`, default `5` seconds), restores the caller's previous `lock_timeout` on commit, and releases or rolls back the savepoint without aborting your outer transaction (except when PostgreSQL has already entered `25P02` aborted state under `SERIALIZABLE` or `REPEATABLE READ` conflicts).

When no caller transaction is active, Cohort opens an owned `READ COMMITTED` transaction per batch of up to `CohortOptions.BatchSize` rows (`5000` by default).

### PgBouncer Transaction Pooling

Cohort is safe under PgBouncer in `transaction` pooling mode:

- Connections are leased per operation and closed on disposal whenever Cohort opened them.
- `lock_timeout` is scoped with `SET LOCAL` inside each transaction and restored before savepoint release, leaving no sticky session settings between pooled transactions.

## Audit Ledger

Every live `IRetentionSweep` and `IRetentionErasure` run writes an audit trail to Cohort's ledger tables:

1. **`retention_runs`** — Records `run_id`, `tenant_id`, `run_kind` (`"sweep"` or `"erasure"`), `status` (`"running"`, `"completed"`, or `"failed"`), `started_at`, and `completed_at`.
2. **`retention_run_entity_summaries`** — Records per-entity `affected`, `held`, `blocked`, `deferred`, and `null_anchor` counts.
3. **`retention_run_rows`** — Records `(run_id, entity_id, record_key)` for every row retired during a **sweep** (`Purge`, `SoftDelete`, or `Anonymise`), and stays **empty** during **erasure** so erased subject keys are never retained in the ledger.

## Operational Notes

- **Per-`DELETE` hold-guard trigger cost:** Every guarded table runs a statement-level `AFTER DELETE` transition-table trigger (`cohort_guard_delete`) that checks deleted primary keys against active holds in `retention_holds`. The partial index `ix_retention_holds_active_entity_record_key` on `(entity_id, record_key) WHERE removed_at IS NULL` keeps those lookups indexed and excludes soft-removed holds, while bulk deletes amortise the check once per statement rather than once per row.
- **Zero runtime DDL when pre-installed:** When hold-guard functions and triggers are pre-installed—either by running `IRetentionReadiness.EnsureReadyAsync` in a table-owner migration job or by calling `CreateCohortHoldGuard` and `GuardHeldRows` in EF Core migrations—readiness detects the existing objects and skips all runtime DDL automatically.
