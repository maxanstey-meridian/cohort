# Retirement Steps

Retirement steps let you run custom in-transaction logic—such as writing domain outbox messages or queuing blob deletions—for every row retired by `Purge`, `SoftDelete`, `Anonymise`, or `IRetentionErasure`.

## Implementing `IRetentionStep<TEntity>`

Implement `IRetentionStep<TEntity>` and register it with `AddRetirementStep<TEntity, TStep>()`:

```csharp
using Cohort.Application;
using Cohort.Domain;

public sealed class InvoiceBlobCleanupStep(AppDbContext dbContext)
    : IRetentionStep<Invoice>
{
    public async Task ExecuteAsync(
        Invoice row,
        RetirementStepContext context,
        CancellationToken cancellationToken = default
    )
    {
        dbContext.OutboxMessages.Add(
            new OutboxMessage
            {
                Id = Guid.NewGuid(),
                Kind = "delete-invoice-pdf",
                Payload = row.StorageBlobKey,
                OccurredAt = context.At,
            }
        );

        await dbContext.SaveChangesAsync(cancellationToken);
    }
}
```

Register the step at startup:

```csharp
services.AddCohort<AppDbContext>(options => options.SingleTenant());
services.AddRetirementStep<Invoice, InvoiceBlobCleanupStep>();
```

### `RetirementStepContext`

Each invocation receives:

| Property | Type | Description |
|---|---|---|
| `SweepId` | `Guid` | The `run_id` recorded in `retention_runs`. |
| `Category` | `string` | The entity's `[Retain]` category. |
| `Strategy` | `RetentionStrategy` | The strategy executed for this entity (`Purge`, `SoftDelete`, or `Anonymise`). |
| `TenantId` | `Guid?` | Tenant identifier, or `null` in single-tenant / tenantless passes. |
| `At` | `DateTimeOffset` | Evaluation timestamp (`asOf`) for the run. |

## Execution Guarantees

- **Pre-mutation snapshot loading:** When an entity has registered retirement steps, Cohort loads the tracked EF Core `TEntity` instances *before* executing the `DELETE` or `UPDATE` statement in that batch. That way, steps on `Purge` and `Anonymise` batches still see original column values (such as blob keys or external identifiers).
- **Confirmed rows only:** Cohort runs steps only for rows whose keys were confirmed retired by `RETURNING`—rows suppressed by a PostgreSQL `BEFORE` trigger or rolled back in a TPT savepoint retry do not trigger steps.
- **Same batch transaction:** Steps execute inside the same database transaction as the retiring batch, so if a step fails, the batch mutation and ledger row inserts roll back together.

::: warning Keep steps inside the database transaction
Never make synchronous external HTTP or object-storage calls inside `IRetentionStep<TEntity>.ExecuteAsync`. Stretching a PostgreSQL transaction across network I/O holds row locks and exhausts connection pools. Instead, write an outbox row to the same database and dispatch external side effects asynchronously after commit.
:::
