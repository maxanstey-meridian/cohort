# Database Schema Reference

Cohort stores legal holds and audit ledgers inside four PostgreSQL tables configured via `Cohort.Migrations`.

## `ConfigureCohortTables`

Call `ConfigureCohortTables(schema?)` inside `DbContext.OnModelCreating`:

```csharp
protected override void OnModelCreating(ModelBuilder modelBuilder)
{
    modelBuilder.ConfigureCohortTables(); // defaults to "public"
    // Or place Cohort tables in a dedicated schema:
    // modelBuilder.ConfigureCohortTables("cohort");
}
```

When `schema` is `null`, Cohort defaults to `"public"`. Empty or whitespace schema names throw `ArgumentException`.

## Tables and Columns

### `retention_holds`

Stores active, expired, and soft-removed per-row legal holds.

| Column | PostgreSQL Type | Nullable | Key | Description |
|---|---|---|---|---|
| `hold_id` | `uuid` | No | PK | Caller-supplied hold identifier (`ValueGeneratedNever`). |
| `entity_id` | `uuid` | No | — | Entity GUID from `[RetentionEntityId]`. |
| `record_key` | `text` | No | — | Canonical key encoded by `cohort_key_text`. |
| `tenant_id` | `uuid` | Yes | — | Owning tenant ID in `MultiTenant` mode (`NULL` in single-tenant or tenantless rows). |
| `reason` | `text` | No | — | Reason supplied in `PlaceHoldRequest.Reason`. |
| `created_at` | `timestamptz` | No | — | UTC timestamp when the hold was placed. |
| `expires_at` | `timestamptz` | Yes | — | Optional automatic expiry timestamp. |
| `removed_at` | `timestamptz` | Yes | — | Set when `IRetentionHolds.RemoveAsync` removes the hold. |

A hold is active when `removed_at IS NULL` and (`expires_at IS NULL` or `expires_at > clock_timestamp()`—or `LEAST(@asOf, clock_timestamp())` during timestamped sweep/erasure evaluation).

**Indexes:**

- `ix_retention_holds_active_entity_record_key` — Partial B-tree index on `(entity_id, record_key) WHERE removed_at IS NULL`. Serves `cohort_guard_delete`, `cohort_guard_truncate`, `IRetentionHolds.ListActiveAsync`, and sweep/erasure active-hold lookups while excluding soft-removed rows.

### `retention_runs`

Records one row per `IRetentionSweep.ExecuteAsync` or `IRetentionErasure.ExecuteAsync` invocation.

| Column | PostgreSQL Type | Nullable | Key | Description |
|---|---|---|---|---|
| `run_id` | `uuid` | No | PK | Unique run identifier (`ValueGeneratedNever`). |
| `tenant_id` | `uuid` | Yes | — | Target tenant ID, or `NULL` for single-tenant and tenantless passes. |
| `run_kind` | `text` | No | — | `"sweep"` or `"erasure"`. |
| `status` | `text` | No | — | `"running"`, `"completed"`, or `"failed"`. |
| `started_at` | `timestamptz` | No | — | UTC timestamp when the run began. |
| `completed_at` | `timestamptz` | Yes | — | UTC timestamp when the run completed or failed. |

### `retention_run_entity_summaries`

Records per-entity outcome totals for each run.

| Column | PostgreSQL Type | Nullable | Key | Description |
|---|---|---|---|---|
| `run_id` | `uuid` | No | PK, FK | References `retention_runs.run_id`. |
| `entity_id` | `uuid` | No | PK | Entity GUID from `[RetentionEntityId]`. |
| `category` | `text` | No | — | Entity's `[Retain]` category. |
| `strategy` | `text` | No | — | `"purge"`, `"soft_delete"`, or `"anonymise"`. |
| `affected` | `bigint` | No | — | Number of rows retired. |
| `held` | `bigint` | No | — | Number of due rows skipped due to active holds. |
| `blocked` | `bigint` | No | — | Number of due rows skipped due to FK constraints. |
| `deferred` | `bigint` | No | — | Number of due rows deferred due to contention or triggers. |
| `null_anchor` | `bigint` | No | — | Number of rows skipped because the anchor column was `NULL`. |

### `retention_run_rows`

Records individual row keys retired by sweeps (`Purge`, `SoftDelete`, and `Anonymise`). Erasure runs write **zero** rows to this table.

| Column | PostgreSQL Type | Nullable | Key | Description |
|---|---|---|---|---|
| `run_id` | `uuid` | No | PK, FK | References `retention_runs.run_id`. |
| `entity_id` | `uuid` | No | PK | Entity GUID from `[RetentionEntityId]`. |
| `record_key` | `text` | No | PK | Canonical key encoded by `cohort_key_text`. |

## Hold-Guard Migration Extensions

Install hold-guard functions and triggers explicitly in EF Core migrations via `CohortMigrationBuilderExtensions`:

```csharp
migrationBuilder.CreateCohortHoldGuard(cohortSchema: "public");

migrationBuilder.GuardHeldRows(
    table: "invoices",
    entityId: RetentionEntityIds.Of<Invoice>(),
    schema: "public",
    cohortSchema: "public"
);
```

### PostgreSQL Objects Created

`CreateCohortHoldGuard(cohortSchema)` creates four functions in `cohortSchema`:

- `cohort_key_value(val anyelement) RETURNS text` — Deterministic `IMMUTABLE STRICT` scalar conversion via `to_jsonb(val) #>> '{}'` with fixed `DateStyle`, `TimeZone = 'UTC'`, `IntervalStyle`, `extra_float_digits`, `bytea_output`, and `lc_monetary`.
- `cohort_key_text(VARIADIC vals text[]) RETURNS text` — Returns `vals[1]` directly for single-column keys and `to_jsonb(vals)::text` for composite keys.
- `cohort_guard_delete()` — `SECURITY DEFINER` statement-level trigger function reading transition table `old_rows` and raising SQLSTATE `CH001` (`HoldGuard.SqlState`) if any deleted primary key has an active hold.
- `cohort_guard_truncate()` — `SECURITY DEFINER` statement-level trigger function raising SQLSTATE `CH001` if any active hold exists for `entity_id`.

`GuardHeldRows(...)` attaches two statement-level triggers (recursing across `relkind = 'p'` partitions and `relkind = 'r'` leaf partitions):

- `cohort_guard_delete_<entityId:N>` (`AFTER DELETE ... REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT`)
- `cohort_guard_truncate_<entityId:N>` (`BEFORE TRUNCATE FOR EACH STATEMENT` on non-partitioned tables and `'r'` leaf partitions)
