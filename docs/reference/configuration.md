# Configuration Reference

Cohort is wired at application startup through `Cohort.Hosting`.

## Service Registration

```csharp
using Cohort.Hosting;

services.AddCohort<AppDbContext>(options =>
    options
        .MultiTenant("TenantId")
        .SoftDeleteTimestampOnly("DeletedAt")
        .Anonymise("AnonymisedAt")
        .BatchSize(5000)
        .LockTimeout(TimeSpan.FromSeconds(5))
        .Schedule("0 2 * * *")
        .TimeZone("Europe/London")
);

services.AddCohortWorker();
services.AddRetirementStep<Invoice, InvoiceOutboxStep>();
```

| Extension Method | Description |
|---|---|
| `AddCohort<TContext>(Action<CohortOptionsBuilder>)` | Registers `CohortOptions`, `TimeProvider.System` (`TryAddSingleton`), `RetentionExecutionScope.Unisolated` (`TryAddSingleton`), and all Registry, Holds, and Retention services for `TContext : DbContext`. |
| `AddCohortWorker()` | Registers `CohortRetentionWorker` as an `IHostedService` running `CohortOptions.Schedule` via `Cronos`. |
| `AddRetirementStep<TEntity, TStep>()` | Registers `TStep : class, IRetentionStep<TEntity>` to execute inside the batch transaction for retired rows of `TEntity`. |

## `CohortOptionsBuilder`

All builder methods return `CohortOptionsBuilder` for fluent chaining.

| Method | Sets | Notes |
|---|---|---|
| `SingleTenant()` | `TenancyMode = SingleTenant` | Clears `TenantPropertyName`. Rejects tenanted requests and `TenantId` values. |
| `MultiTenant(string tenantPropertyName)` | `TenancyMode = MultiTenant` | Requires non-empty `tenantPropertyName` pointing to a `Guid`-backed property unless overridden per entity by `[RetentionTenant]` or `[RetentionTenantless]`. |
| `SoftDelete(ISoftDeleteWriter writer)` | `SoftDeleteWriter` | Configures a custom `ISoftDeleteWriter`. |
| `SoftDeleteFlagAndTimestamp(string flagPropertyName, string deletedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null)` | `SoftDeleteWriter` | Uses `SoftDeleteWriters.FlagAndTimestamp(...)`. |
| `SoftDeleteTimestampOnly(string deletedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null)` | `SoftDeleteWriter` | Uses `SoftDeleteWriters.TimestampOnly(...)`. |
| `Anonymise(string anonymisedAtPropertyName)` | `AnonymisedAtPropertyName` | Sets the default anonymisation timestamp property name without a hook. |
| `Anonymise(string anonymisedAtPropertyName, IAnonymiseUpdateHook? updateHook)` | `AnonymisedAtPropertyName`, `AnonymiseUpdateHook` | Sets the default timestamp property and an optional `IAnonymiseUpdateHook`. |
| `Anonymise(string anonymisedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> extraAssignments)` | `AnonymisedAtPropertyName`, `AnonymiseUpdateHook` | Sets the default timestamp property and wraps `extraAssignments` as an `IAnonymiseUpdateHook`. |
| `BatchSize(int batchSize)` | `BatchSize` | Maximum rows retired per batch transaction. Must be `> 0`. Default: `5000`. |
| `LockTimeout(TimeSpan lockTimeout)` | `LockTimeout` | PostgreSQL `SET LOCAL lock_timeout` applied to Cohort units of work. Must be `>= TimeSpan.Zero`. Default: `5` seconds. |
| `Schedule(string schedule)` | `Schedule` | Standard 5-field or 6-field (with seconds) cron expression for `AddCohortWorker`. Default: `null`. |
| `TimeZone(string timeZone)` | `TimeZone` | System time zone identifier (IANA or Windows) used for calendar cutoff math and worker scheduling. Default: `"UTC"`. |

## `CohortOptions`

`CohortOptions` is an immutable singleton registered in DI with get-only properties:

| Property | Type | Default |
|---|---|---|
| `TenancyMode` | `TenancyMode` | `TenancyMode.Unconfigured` (must be changed via `SingleTenant()` or `MultiTenant(...)`) |
| `TenantPropertyName` | `string?` | `null` |
| `SoftDeleteWriter` | `ISoftDeleteWriter?` | `null` |
| `AnonymisedAtPropertyName` | `string?` | `null` |
| `AnonymiseUpdateHook` | `IAnonymiseUpdateHook?` | `null` |
| `BatchSize` | `int` | `5000` |
| `LockTimeout` | `TimeSpan` | `00:00:05` (5 seconds) |
| `Schedule` | `string?` | `null` |
| `TimeZone` | `string` | `"UTC"` |

## `ColumnAssignment` and `SoftDeleteWriters`

Extra assignments passed to `SoftDeleteWriters` or `IAnonymiseUpdateHook` use the closed `ColumnAssignment` record hierarchy:

- `new ColumnAssignment.Set(string propertyName, object? value)` — Assigns a column value in SQL `SET`.
- `new ColumnAssignment.Increment(string propertyName, int delta = 1)` — Increments a numeric column in place (`col = col + @delta`), useful for optimistic concurrency version counters.

`SoftDeleteWriters` provides three static factories:

- `SoftDeleteWriters.FlagAndTimestamp(flagPropertyName, deletedAtPropertyName, extraAssignments?)`
- `SoftDeleteWriters.TimestampOnly(deletedAtPropertyName, extraAssignments?)`
- `SoftDeleteWriters.Custom(markerPropertyName, assignments)`
