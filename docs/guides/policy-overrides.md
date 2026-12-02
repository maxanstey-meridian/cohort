# Policy Overrides and Admin Configuration

Cohort intentionally does not ship a settings table or an admin UI. Cohort owns structural retention facts derived from your EF Core model (`[Retain]`, `[ExemptFromRetention]`, holds, retirement steps, and sweeps); your application owns policy defaults, safety bounds, administrator overrides, and user-facing copy.

This guide walks through the standard host architecture for exposing editable retention periods to administrators safely without letting your settings screen drift from your entity annotations.

## 1. Define a Host Policy Catalog

Keep a static catalog in your application's retention module describing every policy an administrator can view or edit:

- **Category key:** matches the string in `[Retain("...", ...)]` (plus any host-managed non-Cohort categories, if applicable).
- **Presentation copy:** plain-English display name, description, anchor explanation, and included-data bullets. Do not render raw CLR type names or SQL table names in the admin UI.
- **Strategy, defaults, statutory floor, and safety bounds:** the fixed strategy (`Purge`, `SoftDelete`, or `Anonymise`), default period, optional `LegalMin`, allowed override range, and whether administrators may edit the period.

Model periods and strategies in your own domain types (or plain integer days for day-only hosts) and map to `Cohort.Domain.RetentionPeriod` and `Cohort.Domain.RetentionStrategy` inside your `IRetentionRuleProvider` adapter. Keeping `Cohort.*` types at the adapter boundary avoids leaking library types into your domain and avoids compound multi-component values (such as `1 year, 3 months, 5 days`) in single-unit UI inputs:

```csharp
public enum PolicyPeriodUnit
{
    Days,
    Weeks,
    Months,
    Years,
}

public sealed record PolicyPeriod(int Amount, PolicyPeriodUnit Unit);

public enum PolicyStrategy
{
    Purge,
    SoftDelete,
    Anonymise,
}

public sealed record RetentionPolicyDefinition(
    string Category,
    string DisplayName,
    string Description,
    IReadOnlyList<string> IncludedData,
    PolicyStrategy Strategy,
    PolicyPeriod DefaultPeriod,
    PolicyPeriod MinAllowedPeriod,
    PolicyPeriod MaxAllowedPeriod,
    PolicyPeriod? LegalMin = null,
    bool IsEditable = true,
    bool IsTenantScoped = true
);
```

Prefer calendar-aware months and years for multi-year policies (for example, 6-year or 7-year statutory windows) so leap years are handled accurately; days work well for short operational windows.

Because calendar units have no fixed conversion (`1 month` is 28–31 days; `1 year` is 365 or 366 days), multi-unit hosts still need a deterministic comparison rule for bounds checking and clamping—for example, adding each `PolicyPeriod` to a fixed non-leap reference `DateOnly` (such as `2001-01-01`) and comparing the resulting dates. Day-only hosts that store plain integer days avoid cross-unit comparison altogether.

Enforce safety bounds in **three** places:

1. **In catalog tests:** verify that categories are unique, `MinAllowedPeriod <= DefaultPeriod <= MaxAllowedPeriod`, and—when `LegalMin` is set—`MinAllowedPeriod >= LegalMin` and `DefaultPeriod >= LegalMin`.
2. **On write:** reject any update to a non-editable policy or any period outside `[MinAllowedPeriod, MaxAllowedPeriod]` (or shorter than `LegalMin`) with `422`.
3. **On read:** ignore overrides on non-editable policies and clamp any persisted override against `LegalMin` and `[MinAllowedPeriod, MaxAllowedPeriod]` when resolving the effective period, so a legacy or manually edited row can never trigger accidental mass deletion or indefinite retention. If an override is clamped, surface the resolved `effectivePeriod` (and optionally provenance) so the UI never displays an inactive override as the active rule.

## 2. Store Overrides in Your Own Table

Store active administrator overrides in a host table (for example, `retention_policy_overrides`) keyed by `category` in single-tenant apps or `(tenant_id, category)` in multi-tenant apps, and mark the entity with `[ExemptFromRetention]` so Cohort's readiness check accepts it:

```csharp
using Cohort.Domain;

[ExemptFromRetention("Retention policy configuration")]
internal sealed class RetentionPolicyOverrideRecord
{
    // Multi-tenant hosts: non-nullable Guid. Single-tenant hosts: omit this property.
    public Guid TenantId { get; set; }
    public string Category { get; set; } = string.Empty;
    public int PeriodAmount { get; set; }
    public PolicyPeriodUnit PeriodUnit { get; set; }
    public string UpdatedBy { get; set; } = string.Empty;
    public DateTimeOffset UpdatedAt { get; set; }
}
```

Back the table with database constraints rather than relying on application checks alone:

- `PRIMARY KEY (tenant_id, category)` in multi-tenant hosts, or `PRIMARY KEY (category)` in single-tenant hosts (or a surrogate primary key plus `UNIQUE (tenant_id, category)` if your host conventions require surrogate keys).
- `CHECK (period_amount > 0)` so invalid zero or negative durations cannot be persisted.
- `CHECK (period_unit IN ('Days', 'Weeks', 'Months', 'Years'))` (with EF `.HasConversion<string>()`) for multi-unit hosts, or a single `period_days` integer column for day-only hosts.

For mutations and access control:

- **Endpoint authorisation:** apply your named authorisation policy unconditionally at the endpoint (for example, `[Authorize(Policy = "RetentionAdmin")]`, or separate read and write policies if read-only roles may view settings) on every read, update, and reset route—never only in the UI or as an ad-hoc check inside a use case.
- **Updating a policy:** validate editability and safety bounds in the use case, then persist the override with an atomic upsert (`INSERT ... ON CONFLICT DO UPDATE`) rather than a check-then-write (`Find` + `Add`), so concurrent updates cannot race on the primary key.
- **Resetting to platform default:** delete the override row. Because rows exist only when overridden, the period columns stay non-nullable. If you need a compliance history of who changed or reset policies, write an append-only policy audit event in the same transaction so deleting an override row does not discard audit history.

## 3. Resolve Catalog + Override in `IRetentionRuleProvider`

Put the effective-period resolution rule (defaulting, ignoring overrides on non-editable policies, and clamping against `LegalMin` and `[MinAllowedPeriod, MaxAllowedPeriod]`) in one pure domain or application function—for example, `RetentionPolicyResolution.Resolve(definition, policyOverride)`—and call it from **both** your admin read model and `IRetentionRuleProvider` so the UI and sweeps can never disagree.

Implement `IRetentionRuleProvider` in your infrastructure adapter to load any saved override, call that shared resolver, map to Cohort's `RetentionPeriod` and `RetentionStrategy`, and forward `LegalMin` so Cohort enforces the statutory floor across sweeps, erasure, and host deletes.

In a `MultiTenant` host, require `context.Tenant` for tenant-scoped categories and fail loudly if it is missing, while still allowing `[RetentionTenantless]` categories to resolve when `context.Tenant` is `null`:

```csharp
using Cohort.Application;
using Cohort.Domain;

public sealed class ConfiguredRetentionRuleProvider(IRetentionPolicyStore store)
    : IRetentionRuleProvider
{
    public async Task<RetentionRule?> ResolveAsync(
        RetentionResolutionContext context,
        CancellationToken cancellationToken
    )
    {
        var definition = RetentionPolicyCatalog.Get(context.Category);
        if (definition is null)
        {
            return null;
        }

        RetentionPolicyOverride? policyOverride = null;
        if (definition.IsTenantScoped)
        {
            // In MultiTenant mode, fail loudly if a tenant-scoped category is resolved without a
            // tenant. SingleTenant hosts omit this branch and look up overrides by category alone.
            if (context.Tenant is not { } tenant)
            {
                throw new InvalidOperationException(
                    $"Retention category '{context.Category}' requires a tenant context."
                );
            }

            if (definition.IsEditable)
            {
                policyOverride = await store.FindAsync(
                    tenant.Id,
                    definition.Category,
                    cancellationToken
                );
            }
        }

        var resolution = RetentionPolicyResolution.Resolve(definition, policyOverride);

        return new RetentionRule(
            ToCohortPeriod(resolution.EffectivePeriod),
            ToCohortStrategy(definition.Strategy),
            definition.LegalMin is { } legalMin ? ToCohortPeriod(legalMin) : null
        );
    }

    private static RetentionPeriod ToCohortPeriod(PolicyPeriod period) =>
        period.Unit switch
        {
            PolicyPeriodUnit.Days => RetentionPeriod.FromDays(period.Amount),
            PolicyPeriodUnit.Weeks => RetentionPeriod.FromDays(7 * period.Amount),
            PolicyPeriodUnit.Months => RetentionPeriod.FromMonths(period.Amount),
            PolicyPeriodUnit.Years => RetentionPeriod.FromYears(period.Amount),
            _ => throw new ArgumentOutOfRangeException(nameof(period), period.Unit, null),
        };

    private static RetentionStrategy ToCohortStrategy(PolicyStrategy strategy) =>
        strategy switch
        {
            PolicyStrategy.Purge => RetentionStrategy.Purge,
            PolicyStrategy.SoftDelete => RetentionStrategy.SoftDelete,
            PolicyStrategy.Anonymise => RetentionStrategy.Anonymise,
            _ => throw new ArgumentOutOfRangeException(nameof(strategy), strategy, null),
        };
}
```

### Optional: Per-record stored retention dates (`RetentionPeriod.Zero`)

Most hosts anchor `[Retain]` on a creation or closure timestamp (`CreatedAt`, `ClosedAt`) and let `IRetentionRuleProvider` return the effective period so policy changes take effect automatically on the next sweep.

If a category instead supports per-record custom retention dates (for example, a `retention_at` column stamped when each record is created or extended by an owner), anchor `[Retain]` on `RetentionAt` and return `RetentionPeriod.Zero` from `IRetentionRuleProvider`:

- Cohort evaluates `retention_at <= now` directly against each row's stored date.
- **Pass `LegalMin: null` to Cohort** for categories anchored on an expiry date. Cohort evaluates `LegalMin` against the anchor column (`anchor > asOf - LegalMin`), so combining a positive `LegalMin` with a future `RetentionAt` would delay retirement by an extra `LegalMin` past `RetentionAt`. Enforce any statutory minimum when computing and validating `retention_at` in your host instead.
- If policy changes apply **only to new records** (for example, records backed by immutable storage locks), simply stamp `retention_at` at insert time and leave existing rows untouched—no row locking is needed.
- If policy changes must also **recalculate existing default-following rows** (while leaving custom per-record dates untouched), recalculate `retention_at` in the same database transaction and serialize concurrent inserts against policy updates so an insert cannot persist a stale `retention_at`. That requires a persistent row to lock—seed a permanent policy row for that category, make its period column nullable (setting it to `NULL` on reset rather than deleting the row; in multi-unit hosts, add `CHECK ((period_amount IS NULL) = (period_unit IS NULL))` so half-null rows cannot be stored), lock it `FOR SHARE` on record insert, and update it inside the policy-change transaction (via `INSERT ... ON CONFLICT DO UPDATE` or `UPDATE`, which already acquires a row lock conflicting with `FOR SHARE` and self-heals a missing row) before recalculating existing rows.

## 4. Prevent Drift with `IRetentionInventory`

Because your policy catalog is maintained separately from `[Retain]` attributes, adding a new `[Retain("invoices", ...)]` entity without adding `"invoices"` to `RetentionPolicyCatalog` would cause `IRetentionRuleProvider` to return `null` at sweep time.

Close that gap in your unit test suite with `IRetentionInventory.GetSnapshot()` and `ValidateHostCategories(...)`. Wire the test through your application's own persistence and retention registration methods with an unreachable placeholder Npgsql connection string—rather than hand-rolling a separate `AddCohort` call—so `GetSnapshot()` validates your real production `CohortOptions` (such as `.Anonymise(...)` and `.SoftDelete(...)`) and compiled EF Core model with zero database I/O, catching unmarked entities, duplicate `[RetentionEntityId]` values, and invalid anchors at unit-test time:

```csharp
[Fact]
public void RetentionPolicyCatalogMatchesCohortRegisteredCategories()
{
    var configuration = new ConfigurationBuilder()
        .AddInMemoryCollection(
            new Dictionary<string, string?>
            {
                ["ConnectionStrings:Default"] =
                    "Host=127.0.0.1;Port=1;Database=unused;Username=unused;Password=unused",
            }
        )
        .Build();

    var services = new ServiceCollection();
    services.AddAppPersistence(configuration);
    services.AddRetentionModule(configuration);

    using var provider = services.BuildServiceProvider();
    using var scope = provider.CreateScope();
    var retentionInventory = scope.ServiceProvider.GetRequiredService<IRetentionInventory>();

    var snapshot = retentionInventory.GetSnapshot();
    var report = snapshot.ValidateHostCategories(
        RetentionPolicyCatalog.GetAll().Select(policy => policy.Category)
    );

    Assert.True(
        report.IsComplete,
        $"Uncovered Cohort categories: [{string.Join(", ", report.UncoveredRegisteredCategories)}]; "
            + $"Unknown host categories: [{string.Join(", ", report.UnknownHostCategories)}]."
    );
}
```

If your settings screen also displays host-managed or inventory-only categories that Cohort does not sweep directly, filter those categories out before calling `ValidateHostCategories(...)` (for example, by marking them on `RetentionPolicyDefinition` or excluding an explicit allowlist in the test) so every catalog entry is accounted for—and ensure every category passed to `ValidateHostCategories(...)` actually resolves to a non-null `RetentionRule` in `IRetentionRuleProvider`.

## 5. Surface Worker Status and Consequences in the UI

Cohort does not have a `DryRun` or `KillSwitch` flag. Automatic sweeps run **only** when `services.AddCohortWorker()` is registered (which requires a non-empty `CohortOptions.Schedule` and `CohortOptions.TimeZone`). Setting `options.Schedule(...)` alone without calling `AddCohortWorker()` does not start the background worker.

Register the worker and a host-owned execution status from the same startup condition so the UI never drifts from runtime behaviour (if your API and Cohort worker run in separate processes, both hosts should derive status from the same shared configuration):

```csharp
var schedule = configuration.GetValue<string>("Cohort:Schedule");
var automaticSweepsEnabled = !string.IsNullOrWhiteSpace(schedule);

services.AddCohort<AppDbContext>(options =>
{
    options.MultiTenant("TenantId").TimeZone("Europe/London");
    if (automaticSweepsEnabled)
    {
        options.Schedule(schedule!);
    }
});

if (automaticSweepsEnabled)
{
    services.AddCohortWorker();
}

services.AddSingleton(
    new RetentionExecutionStatus(
        Schedule: automaticSweepsEnabled ? schedule : null,
        IsAutomaticDeletionEnabled: automaticSweepsEnabled
    )
);
```

In your admin UI:

- **When `isAutomaticDeletionEnabled` is `false`:** display a clear banner stating that automatic deletion is currently switched off, so administrators know periods can be configured safely without anything being purged yet.
- **Warn about shortening consequences before saving:** tell the administrator that shortening a policy (or resetting a longer override to a shorter platform default) means older records will be retired on the next scheduled run (or once automatic deletion is switched on), and that saving does not delete anything immediately. For day-only hosts, toggling a conditional warning from integer days is straightforward; for multi-unit hosts, prefer a plain-English consequence note in the editor rather than reimplementing calendar-period comparison on the client.
- **Never duplicate policy rules on the client:** compute `effectivePeriod`, `canEdit` (combining policy editability and caller authorisation), `canReset`, bounds (`minAllowedPeriod`, `maxAllowedPeriod`, `legalMin`), and `isAutomaticDeletionEnabled` on the server and drive form bounds, button availability, and warnings directly from the read model.
