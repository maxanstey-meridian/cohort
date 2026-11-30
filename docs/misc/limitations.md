# Limitations and Design Boundaries

Cohort makes deliberate trade-offs to stay predictable, PostgreSQL-native, and free of hidden runtime machinery.

## Platform Requirements

- **PostgreSQL 15 or newer is required.** Cohort relies on statement-level `AFTER DELETE` transition tables (`REFERENCING OLD TABLE AS old_rows`), PostgreSQL 15+ `ON DELETE SET NULL (column_list)` catalog semantics, and `pg_catalog.pg_inherits` partition traversal. Older PostgreSQL versions fail readiness with `CohortReadinessException`.
- **EF Core 10 and Npgsql only.** Non-PostgreSQL EF Core providers (such as SQLite, SQL Server, or EF Core InMemory) are rejected during pre-SQL readiness checks.

## Preview Caveats

`IRetentionPreview` executes lock-free `SELECT COUNT(*) FILTER (...)` queries and never mutates data. Keep two inherent snapshot limitations in mind:

1. **Triggers and factories are skipped:** Host `BEFORE DELETE` / `BEFORE UPDATE` triggers and runtime `IAnonymiseValueFactory` implementations are not executed during preview.
2. **Parent counts under `Purge`:** Parent tables with foreign-key children may report a higher `CurrentlyBlockedCount` and lower `WouldAffect` during preview than during a live sweep, because child rows are not actually deleted during preview.

Cohort surfaces these directly in `RetentionPreviewResult.Caveats` and prints them in `cohort dry-run` output.

## Transaction Boundaries for `IRetentionStep<TEntity>`

`IRetentionStep<TEntity>` executes inside the batch database transaction so local database side effects (such as outbox writes) commit or roll back atomically with row retirement. Do **not** perform synchronous HTTP calls, message-broker network round trips, or object-storage deletions inside `ExecuteAsync`—holding PostgreSQL row locks across network I/O degrades concurrency and risks `lock_timeout` failures.

## Thin Background Worker

`AddCohortWorker` runs a `Cronos`-backed scheduling loop without distributed leader election, cluster-wide run locks, or abandoned-run catch-up replay. Multiple worker replicas rely on PostgreSQL `FOR UPDATE SKIP LOCKED` row locks and idempotent batch sweeps; if you need strict single-runner scheduling across pods, invoke `IRetentionSweep` from your own job scheduler.
