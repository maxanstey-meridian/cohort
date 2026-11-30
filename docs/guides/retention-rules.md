# Retention Rules

Cohort decouples entity annotations from policy durations. Entities declare a retention category via `[Retain(category, anchorMember)]`, and your application supplies rules at runtime through `IRetentionRuleProvider`.

## `IRetentionRuleProvider`

Implement `IRetentionRuleProvider` and register it in dependency injection (typically scoped, so it can read tenant configuration from a database or configuration service):

```csharp
using Cohort.Application;
using Cohort.Domain;

public sealed class AppRetentionRuleProvider : IRetentionRuleProvider
{
    public Task<RetentionRule?> ResolveAsync(
        RetentionResolutionContext context,
        CancellationToken cancellationToken = default
    )
    {
        var isUk = string.Equals(
            context.Tenant?.Jurisdiction,
            "GB",
            StringComparison.OrdinalIgnoreCase
        );

        RetentionRule? rule = context.Category switch
        {
            "invoices" => new RetentionRule(
                Period: isUk ? RetentionPeriod.FromYears(6) : RetentionPeriod.FromYears(7),
                Strategy: RetentionStrategy.Purge,
                LegalMin: RetentionPeriod.FromYears(6)
            ),
            "audit-logs" => new RetentionRule(
                Period: RetentionPeriod.FromDays(90),
                Strategy: RetentionStrategy.Anonymise
            ),
            _ => null,
        };

        return Task.FromResult(rule);
    }
}
```

### `RetentionResolutionContext`

Each resolution call receives a `RetentionResolutionContext`:

| Property | Type | Description |
|---|---|---|
| `Category` | `string` | Category string from `[Retain(category, anchorMember)]`. |
| `Tenant` | `TenantContext?` | Active tenant (`Id`, `Jurisdiction`, and `Tags`), or `null` in single-tenant mode and tenantless passes. |
| `Now` | `DateTimeOffset` | Evaluation instant (`asOf`) for the current sweep, preview, erasure, or host-delete guard call. |

### Missing Rules (`null`)

If `ResolveAsync` returns `null` for an entity's category:

- Cohort records an error message in `EntityFailures` (on `RetentionSweepResult`, `RetentionPreviewResult`, or `ErasureResult`).
- Zero rows are touched for that entity.
- Other entities in the same run continue normally.

## `RetentionRule` and `RetentionStrategy`

`RetentionRule` binds a retention period, a retirement strategy, and an optional statutory minimum:

```csharp
public sealed record RetentionRule(
    RetentionPeriod Period,
    RetentionStrategy Strategy,
    RetentionPeriod? LegalMin = null
);
```

`RetentionStrategy` has three values:

- `RetentionStrategy.Purge` — Permanently deletes due rows.
- `RetentionStrategy.SoftDelete` — Marks due rows with your configured `ISoftDeleteWriter` without removing them.
- `RetentionStrategy.Anonymise` — Redacts marked columns, stamps the anonymised-at marker, and runs any configured `IAnonymiseUpdateHook`.

## `RetentionPeriod` and Calendar Math

`RetentionPeriod` models calendar durations in years, months, and days:

```csharp
RetentionPeriod.Zero                 // new RetentionPeriod(0, 0, 0)
RetentionPeriod.FromDays(30)         // new RetentionPeriod(0, 0, 30)
RetentionPeriod.FromMonths(18)       // new RetentionPeriod(0, 18, 0)
RetentionPeriod.FromYears(7)         // new RetentionPeriod(7, 0, 0)
new RetentionPeriod(1, 6, 15)        // 1 year, 6 months, and 15 days
```

### How Cutoffs Are Computed

Cohort evaluates cutoffs in the time zone configured by `CohortOptions.TimeZone` (default `"UTC"`, accepting any valid IANA or Windows time zone identifier):

1. Convert `asOf` (`Now`) to local time in `CohortOptions.TimeZone`.
2. Subtract `Years`, then `Months`, then `Days` using calendar arithmetic.
3. Month-end clamping applies automatically: `2025-03-31` minus `1` month yields `2025-02-28`, and `2024-03-31` minus `1` month yields `2024-02-29`.
4. Across daylight-saving transitions, invalid spring-forward times advance past the gap, and ambiguous fall-back times pick the later UTC instant (standard time) so rows are never retired an hour early.
5. Eligibility is inclusive: a row is due when `anchor <= cutoff`. When `Period` is `RetentionPeriod.Zero`, `cutoff` equals `asOf`.

If an entity's anchor column is nullable and holds `NULL` on a row, Cohort treats that row as not due, leaves it untouched, and increments `NullAnchorCount`.

## `LegalMin` Protection

`LegalMin` defines a statutory minimum retention floor that cannot be bypassed by retention policies, user-initiated deletes via `IHostDeleteGuard`, or data-subject erasure:

- **During sweeps:** Cohort computes both `asOf - Period` and `asOf - LegalMin` and uses the earlier (older) instant as the effective cutoff. Even if `Period` is shorter than `LegalMin`, a row younger than `LegalMin` is never retired.
- **During host deletes:** `IHostDeleteGuard.ExecuteAsync` checks `LegalMin` on the target rows and every cascade-reachable retained descendant. Any positive `LegalMin` (anything other than `null` or `RetentionPeriod.Zero`) protecting an affected row returns `HostDeleteOutcome.Protected`.
- **During erasure:** `IRetentionErasure.ExecuteAsync` honours positive `LegalMin`. Rows whose anchor is newer than `asOf - LegalMin` remain protected and prevent `ErasureResult.Complete` from becoming `true`.
