# Strategies and Anonymisation

Cohort supports three retirement strategies—`Purge`, `SoftDelete`, and `Anonymise`—all executed in locked PostgreSQL batches with `FOR UPDATE SKIP LOCKED`.

## `Purge`

`RetentionStrategy.Purge` executes `DELETE FROM ... RETURNING` in child-first foreign-key order.

Before deleting any row, Cohort checks:

1. Whether an active hold exists on the row in `retention_holds`.
2. Whether any foreign-key child or `ON DELETE CASCADE` descendant chain reaches a retained row or hits an `ON DELETE RESTRICT` / `ON DELETE NO ACTION` constraint.

Held rows increment `HeldCount`, and foreign-key-blocked rows increment `BlockedCount`. Direct SQL `DELETE` triggers (`cohort_guard_delete_*`) also fire inside PostgreSQL to protect held rows at the database layer.

## `SoftDelete`

`RetentionStrategy.SoftDelete` updates due rows that are not yet soft-deleted using an explicit `ISoftDeleteWriter`. Cohort makes no built-in assumptions about soft-delete column names; if a `SoftDelete` rule resolves without a configured writer (or if the marker/assigned properties do not exist on the entity), Cohort records an entry in `EntityFailures` and touches zero rows.

### Built-In Writers

Configure soft delete on `CohortOptionsBuilder`:

```csharp
services.AddCohort<AppDbContext>(options =>
    options
        .SingleTenant()
        .SoftDeleteFlagAndTimestamp(
            flagPropertyName: nameof(Order.IsDeleted),
            deletedAtPropertyName: nameof(Order.DeletedAt),
            extraAssignments: ctx =>
            [
                new ColumnAssignment.Set(nameof(Order.DeletedBy), "cohort-retention"),
            ]
        )
);
```

Three factory methods are available on `CohortOptionsBuilder` and `SoftDeleteWriters`:

| Method | Marker checked for eligibility | Columns written |
|---|---|---|
| `SoftDeleteFlagAndTimestamp(flag, deletedAt, extra?)` | `flag == false` (or `IS NULL` if nullable) | Sets `flag = true`, `deletedAt = context.Now`, plus extras. |
| `SoftDeleteTimestampOnly(deletedAt, extra?)` | `deletedAt IS NULL` | Sets `deletedAt = context.Now`, plus extras. |
| `SoftDelete(ISoftDeleteWriter)` / `SoftDeleteWriters.Custom(marker, fn)` | Custom marker property | Applies every `ColumnAssignment.Set` and `ColumnAssignment.Increment` returned by `GetAssignments`. |

Already-soft-deleted rows are skipped without re-stamping, and they remain eligible for `Purge` or `Anonymise` if their retention rule later changes or is superseded.

## `Anonymise`

`RetentionStrategy.Anonymise` redacts sensitive columns, stamps an anonymised-at marker, and applies any configured update hook in a single `UPDATE` statement. Rows whose anonymised-at marker is already non-null are skipped without re-running redactions.

### Marking Columns

Use `[Anonymise]` for built-in replacement modes or `[AnonymiseWith]` for custom value factories:

```csharp
using Cohort.Domain;

[Retain("customers", nameof(ClosedAt))]
[RetentionEntityId("a2f0c11b-7c21-4a3a-9d61-2f5a87e03110")]
public sealed class Customer
{
    public Guid Id { get; set; }

    [Anonymise(AnonymiseMethod.FixedLiteral, "Redacted")]
    public string FullName { get; set; } = string.Empty;

    [Anonymise(AnonymiseMethod.EmptyString)]
    public string Notes { get; set; } = string.Empty;

    [Anonymise(AnonymiseMethod.Null)]
    public string? PhoneNumber { get; set; }

    [AnonymiseWith(typeof(PseudonymisedEmailFactory))]
    public string Email { get; set; } = string.Empty;

    [RetentionAnonymisedAt]
    public DateTimeOffset? AnonymisedAt { get; set; }

    public DateTimeOffset? ClosedAt { get; set; }
}
```

### `AnonymiseMethod` Options

- `AnonymiseMethod.Null` — Sets the column to SQL `NULL`.
- `AnonymiseMethod.EmptyString` — Sets the column to `''`.
- `AnonymiseMethod.FixedLiteral` — Sets the column to the non-null string passed as `literal` (validated by readiness).

### Custom Factories (`IAnonymiseValueFactory`)

Implement `IAnonymiseValueFactory` for computed or format-preserving redactions:

```csharp
using Cohort.Application;
using Cohort.Domain;

public sealed class PseudonymisedEmailFactory : IAnonymiseValueFactory
{
    public AnonymiseFactoryExecutionMode ExecutionMode =>
        AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

    public object? Create(AnonymiseValueContext context)
    {
        var suffix = context.OriginalValue?.ToString()?.Split('@').LastOrDefault() ?? "example.invalid";
        return $"redacted-{Guid.NewGuid():N}@{suffix}";
    }
}
```

Cohort resolves factories from `IServiceProvider` first and falls back to `ActivatorUtilities.CreateInstance`, so constructor injection works automatically.

Choose the lowest-cost `AnonymiseFactoryExecutionMode`:

| Mode | Behaviour |
|---|---|
| `Static` | Calls `Create` once per entity batch without row values (`OriginalValue` is `null`), using a single SQL parameter for all rows. |
| `PerRow` | Calls `Create` once per eligible row (`OriginalValue` is `null`) and binds values via `VALUES (...)`. |
| `PerRowWithOriginalValue` | Reads each row's current column value from PostgreSQL and passes it in `AnonymiseValueContext.OriginalValue`. |

### Anonymisation Marker and `IAnonymiseUpdateHook`

Every entity retired by `Anonymise` needs a nullable timestamp marker so Cohort knows which rows are already anonymised:

- Mark a property on the entity with `[RetentionAnonymisedAt]`, **or**
- Set a default property name via `options.Anonymise("AnonymisedAt")` (per-entity `[RetentionAnonymisedAt]` overrides the global default).

To update additional columns (such as incrementing a row version or clearing an index flag) in the same `UPDATE`, pass an `IAnonymiseUpdateHook` or delegate to `CohortOptionsBuilder.Anonymise`:

```csharp
services.AddCohort<AppDbContext>(options =>
    options
        .SingleTenant()
        .Anonymise(
            "AnonymisedAt",
            ctx =>
            [
                new ColumnAssignment.Increment(nameof(Customer.Version), 1),
                new ColumnAssignment.Set(nameof(Customer.IsRedacted), true),
            ]
        )
);
```

If an `Anonymise` rule or erasure hits a table with no `[RetentionAnonymisedAt]` property and no matching `AnonymisedAtPropertyName`, Cohort records a failure in `EntityFailures` and leaves all rows untouched.
