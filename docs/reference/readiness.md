# Readiness Reference

Cohort validates your configuration, EF Core model, and PostgreSQL database schema fail-closed before executing any retention, hold, preview, erasure, or host-delete operation. All configuration and model errors are aggregated into a single `CohortReadinessException`.

## `IRetentionReadiness` and `CohortReadinessException`

```csharp
public interface IRetentionReadiness
{
    Task EnsureReadyAsync(CancellationToken cancellationToken = default);
}

public sealed class CohortReadinessException : Exception
{
    public CohortReadinessException(IEnumerable<string> errors);
    public IReadOnlyList<string> Errors { get; }
}
```

You can invoke `IRetentionReadiness.EnsureReadyAsync` explicitly at startup or from a migration job. Every Cohort runtime service (`IRetentionSweep`, `IRetentionPreview`, `IRetentionHolds`, `IRetentionErasure`, and `IHostDeleteGuard`) also runs readiness automatically before touching data.

`IRetentionReadiness` does **not** require `IRetentionRuleProvider` to be registered, so privileged migration jobs can validate the model and install triggers without wiring business-rule dependencies.

## What Readiness Validates

### 1. Provider and Options (Pre-SQL)

- **EF Core provider:** Must be `Npgsql.EntityFrameworkCore.PostgreSQL`. Non-PostgreSQL providers fail immediately before opening any connection.
- **Tenancy mode:** `CohortOptions.TenancyMode` must be `SingleTenant` or `MultiTenant` (not `Unconfigured`), and `MultiTenant` requires a non-empty `TenantPropertyName`.
- **Execution options:** `BatchSize > 0`, `LockTimeout >= TimeSpan.Zero`, `Schedule` (when non-null) is non-empty/non-whitespace, `TimeZone` resolves to a valid system time zone, and `AnonymisedAtPropertyName` (when non-null) is non-empty/non-whitespace.

### 2. EF Core Model and Attributes (Pre-SQL)

- **Cohort tables mapped:** `modelBuilder.ConfigureCohortTables()` must be present on the model, with all four internal tables and expected columns mapped.
- **Attribute conflicts:** No entity may carry both `[Retain]` and `[ExemptFromRetention]`.
- **Property attributes:**
  - `[ErasureSubject]` must appear only on `[Retain]` hierarchies and must have a non-empty, non-whitespace `Kind`.
  - `[Anonymise(AnonymiseMethod.FixedLiteral, ...)]` must provide a non-null `Literal`.
  - `[AnonymiseWith(factoryType)]` must reference a concrete, non-abstract class implementing `IAnonymiseValueFactory`.
- **Retained entity contracts:**
  - `[Retain]` category and anchor member name must be non-empty/non-whitespace.
  - Anchor member must exist on the entity and map to `DateTime`, `DateTimeOffset`, or `DateOnly` (or their nullable variants).
  - `[RetentionEntityId]` must be present, parse to a non-empty `Guid`, and be unique across all retained entities.
  - Entity must have a primary key (keyless entities are refused) and, if non-abstract, must map to a database table (tableless or view-mapped entities are refused).
  - In `MultiTenant` mode, each non-`[RetentionTenantless]` retained entity must have either one mapped `[RetentionTenant]` property or the configured `TenantPropertyName`, typed as `Guid`, `Guid?`, or a `ValueConverter` with provider type `Guid`. `[RetentionTenant]` and `[RetentionTenantless]` cannot appear together.
  - Multiple retained entities mapped to the same `(schema, table)` without a TPH discriminator are refused as ambiguous.

### 3. PostgreSQL Catalog and Triggers (SQL)

Inside `IRetentionExecutionScope` (`RetentionExecutionContext.System(RetentionSystemWork.Readiness)`):

- **Server version:** Connected PostgreSQL server must be **version 15 or later**.
- **Tables and columns:** All four Cohort tables (`retention_holds`, `retention_runs`, `retention_run_entity_summaries`, `retention_run_rows`) and every retained entity's physical tables must exist in PostgreSQL.
- **Hold-guard functions and triggers:** Checks `pg_catalog.pg_proc` and `pg_catalog.pg_trigger` (including recursive `pg_catalog.pg_inherits` partition descendants). If any function or trigger is missing or disabled, readiness acquires a transaction advisory lock (`pg_advisory_xact_lock(hashtextextended('cohort:readiness:<schema>', 0))`) and installs them automatically. Insufficient privileges (`42501`) or lock timeouts (`55P03`) surface as `CohortReadinessException`.

## Caching Behaviour

Once readiness succeeds, Cohort caches the verified `IRetentionRegistry` keyed by `(model, dataSource, database, cohortSchema, options)`. Caching is intentionally skipped when:

- Readiness ran inside an active caller transaction (so a later rollback cannot leave unverified objects cached), **or**
- Any retained entity maps to a declaratively partitioned table (`relkind = 'p'`), ensuring newly attached leaf partitions (`ATTACH PARTITION`) are discovered and guarded automatically on future calls.
