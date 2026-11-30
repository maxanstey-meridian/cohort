# Data-Subject Erasure

`IRetentionErasure` removes or redacts all records belonging to a specific data subject—such as a customer, user, or patient—across every retained entity annotated with a matching `[ErasureSubject]`.

## Marking Subject Columns

Decorate one or more properties on retained entities with `[ErasureSubject("kind")]`:

```csharp
using Cohort.Domain;

[Retain("invoices", nameof(CreatedAt))]
[RetentionEntityId("7d9a6c8e-3c1b-4c72-9f4e-8b2c1a0d5f11")]
public sealed class Invoice
{
    public Guid Id { get; set; }

    [ErasureSubject("customer")]
    public Guid CustomerId { get; set; }

    [Anonymise(AnonymiseMethod.FixedLiteral, "redacted")]
    public string CustomerName { get; set; } = string.Empty;

    [RetentionAnonymisedAt]
    public DateTimeOffset? AnonymisedAt { get; set; }

    public DateTimeOffset CreatedAt { get; set; }
}
```

Readiness refuses any `[ErasureSubject]` placed on a non-retained entity or declared with an empty or whitespace subject kind. In TPH, TPT, and TPC inheritance hierarchies, `[ErasureSubject]` columns on derived subtypes are discovered automatically when constructing erasure queries.

## Running an Erasure

Build an `ErasureScope` and pass a `RetentionErasureRequest` to `IRetentionErasure.ExecuteAsync`:

```csharp
using Cohort.Application;
using Cohort.Domain;

var scope = ErasureScope.For("customer", customerId);

// Single-tenant mode or [RetentionTenantless] entities:
var request = RetentionErasureRequest.Untenanted(scope);

// Multi-tenant mode:
var tenantedRequest = RetentionErasureRequest.Tenanted(
    new TenantContext(tenantId),
    scope,
    at: null,
    transaction: ErasureTransaction.Owned
);

ErasureResult result = await retentionErasure.ExecuteAsync(tenantedRequest, cancellationToken);
```

### `ErasureTransaction.Owned` vs `ErasureTransaction.Caller`

`RetentionErasureRequest` enforces explicit transaction ownership via `ErasureTransaction`:

- **`ErasureTransaction.Owned` (default):** Cohort manages its own batch transactions (`READ COMMITTED`). Throws `InvalidOperationException` if a caller transaction is already active on the `DbContext` or connection.
- **`ErasureTransaction.Caller`:** Enlists inside an active PostgreSQL transaction started by the caller (via savepoints), allowing you to combine Cohort erasure with your own EF Core updates in a single atomic transaction. Throws `InvalidOperationException` if no caller transaction is active.

## Erasure Semantics

Erasure enforces strict compliance rules:

1. **Anonymise or purge—never soft-delete:** Entities with one or more `[Anonymise]` or `[AnonymiseWith]` properties are anonymised (requiring `[RetentionAnonymisedAt]` or `CohortOptions.AnonymisedAtPropertyName`). Entities without anonymise properties are hard-deleted (`Purge`). Even when `IRetentionRuleProvider` specifies `RetentionStrategy.SoftDelete` for a category, erasure still anonymises or purges.
2. **Positive `LegalMin` is honoured:** Cohort resolves the `RetentionRule` for each matching entity. If `LegalMin` is set and non-zero, rows whose anchor timestamp is newer than `asOf - LegalMin` are protected and counted in `RetainedCount`. If `IRetentionRuleProvider` returns `null`, Cohort records an entry in `EntityFailures` and leaves the entity untouched.
3. **Active holds and unsafe FKs are honoured:** Held rows increment `HeldCount`, and rows blocked by foreign-key children increment `BlockedCount`.
4. **Child-first ordering:** Matching entities are ordered child-first using live `pg_catalog.pg_constraint` edges so child rows purge before parent rows.
5. **Count-only ledger logging:** Erasure writes a run record (`run_kind = 'erasure'`) to `retention_runs` and per-table aggregate counts to `retention_run_entity_summaries`, and writes **zero** rows to `retention_run_rows` so erased subject keys are never persisted in the audit ledger.

## Checking Completion (`ErasureResult.Complete`)

`ErasureResult.Complete` is `true` only when `EntityFailures` is empty and every entity in `Counts` has zero protected or deferred rows (`HeldCount`, `BlockedCount`, `SkippedCount`, `DeferredCount`, and `RetainedCount` are all `0`). If `Complete` is `false`, inspect `Counts` and `EntityFailures` to see whether a statutory `LegalMin`, an active hold, a foreign-key constraint, or lock contention prevented full erasure.
