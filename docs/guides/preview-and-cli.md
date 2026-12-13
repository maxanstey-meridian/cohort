# Preview and CLI

Cohort provides an application preview service (`IRetentionPreview`), a zero-I/O model inventory service (`IRetentionInventory`), and an optional host-embedded CLI (`Cohort.Cli`) to inspect your registered retention schema and what a sweep or erasure would do before mutating any data.

## `IRetentionInventory`

Inject `IRetentionInventory` and call `GetSnapshot()` to inspect every `[Retain]` category, retained entity, relational table, tenancy scope, anchor column, anonymised column, erasure subject kind, and `[ExemptFromRetention]` exemption from Cohort's compiled EF Core model:

```csharp
using Cohort.Application;
using Cohort.Domain;

RetentionInventorySnapshot snapshot = retentionInventory.GetSnapshot();

foreach (RetentionCategoryInventory category in snapshot.Categories)
{
    Console.WriteLine(
        $"{category.Category} (requires tenant: {category.RequiresTenant}, entities: {category.Entities.Count})"
    );
}
```

`GetSnapshot()` is synchronous and performs **zero database I/O**. On first call for a given `(IModel, CohortOptions)` pair, it validates the Npgsql provider, `CohortOptions`, and EF Core model (throwing `CohortReadinessException` on misconfiguration), builds the deterministic snapshot, and caches it for subsequent scopes. It does not require `IRetentionRuleProvider` to be registered, so it works in migration, readiness-only, and CI hosts.

### Validating host category coverage

Call `ValidateHostCategories` on the snapshot to compare Cohort's registered categories against your host's settings catalog or ROPA (Record of Processing Activities) using ordinal comparison:

```csharp
RetentionCategoryCoverageReport report = snapshot.ValidateHostCategories(
    hostRetentionCatalog.Keys
);

if (!report.IsComplete)
{
    // report.UncoveredRegisteredCategories: registered in Cohort, missing from host catalog
    // report.UnknownHostCategories: present in host catalog, not registered in Cohort
}
```

### Layering host UI and policy metadata

Cohort owns structural retention facts derived from your EF Core model (`Category`, `EntityId`, `ClrType`, `Tables`, `Tenancy`, `RequiresTenant`, `AnchorMember`, `AnchorColumn`, `AnonymisedColumns`, `ErasureSubjectKinds`, and `SupportsErasure`). Your host application owns presentation copy, grouping, authorisation, and tenant policy override storage: join `snapshot.Categories` by `Category` to your own display labels, descriptions, and editable bounds when rendering a retention settings screen or compliance export.

## `IRetentionPreview`

Inject `IRetentionPreview` and call `PreviewSweepAsync`, `PreviewErasureAsync`, or `CheckErasureAsync`:

```csharp
using Cohort.Application;
using Cohort.Domain;

RetentionPreviewResult sweepPreview = await retentionPreview.PreviewSweepAsync(
    RetentionSweepRequest.Untenanted(),
    cancellationToken
);

RetentionPreviewResult erasurePreview = await retentionPreview.PreviewErasureAsync(
    RetentionErasureRequest.Untenanted(ErasureScope.For("customer", customerId)),
    cancellationToken
);

ErasureCheckResult erasureCheck = await retentionPreview.CheckErasureAsync(
    RetentionErasureRequest.Untenanted(ErasureScope.For("customer", customerId)),
    cancellationToken
);
```

Preview executes read-only queries (`SELECT COUNT(*) FILTER (...)` per entity for full previews, or `LIMIT 1` per entity for `CheckErasureAsync`) with **zero row locks**, **zero table writes**, **zero `retention_runs` rows**, and without invoking `IRetentionStep<TEntity>` or `IAnonymiseValueFactory`.

### `EntityPreviewCount`, derived erasure readiness, and `Caveats`

Each item in `RetentionPreviewResult.Counts` is an `EntityPreviewCount`:

| Property | Meaning |
|---|---|
| `WouldAffect` | Rows currently eligible to be retired. |
| `HeldCount` | Due rows currently protected by an active hold. |
| `CurrentlyBlockedCount` | Due rows currently blocked by foreign-key constraints or cascade-reachable retained rows. |
| `SkippedCount` | Due rows already soft-deleted or anonymised. |
| `NullAnchorCount` | Rows with a `NULL` anchor value. |
| `RetainedCount` | Rows not yet due (within `Period` or `LegalMin`). |

When calling `PreviewErasureAsync`, read the derived readiness helpers on `RetentionPreviewResult` instead of hand-checking per-entity counters:

- `RetentionPreviewResult.ErasureBlockReasons` returns the bitwise OR of every `ErasureBlockReason` observed across `Counts` (`HeldCount > 0`, `CurrentlyBlockedCount > 0`, `RetainedCount > 0`) and `EntityFailures` (`EntityFailures.Count > 0`). `SkippedCount` (already anonymised) and `NullAnchorCount` are not blockers.
- `RetentionPreviewResult.WouldCompleteErasure` is `true` when `ErasureBlockReasons == ErasureBlockReason.None`.

Both properties are named specifically for erasure so sweep callers are not misled by normal `RetainedCount > 0` rows that are simply not yet due.

Every `RetentionPreviewResult` includes Cohort-owned `Caveats`:

- **Snapshot caveat (always included):** Preview is a read-only snapshot; host `BEFORE DELETE` / `BEFORE UPDATE` triggers and runtime `IAnonymiseValueFactory` implementations are not executed during preview.
- **Foreign-key chain caveat (included when any `Purge` entity has blocking FK graphs):** Parent tables with foreign-key children may report a higher `CurrentlyBlockedCount` (and lower `WouldAffect`) than a live run because child rows are not actually deleted during preview.

### Short-circuiting erasure check (`CheckErasureAsync`)

When a host page or API only needs to know whether a data subject can be erased right now (for example, to populate `availableActions` on a detail view) without scanning every subject table for full counts, call `CheckErasureAsync`:

```csharp
ErasureCheckResult check = await retentionPreview.CheckErasureAsync(
    RetentionErasureRequest.Tenanted(tenant, ErasureScope.For("customer", customerId)),
    cancellationToken
);

if (!check.CanErase)
{
    // check.BlockReason: LegalMinRetained, Held, ForeignKeyBlocked, or EntityFailure
    // check.BlockingEntityType / check.BlockingCategory: first entity that blocked erasure
    // check.FailureMessage: populated when BlockReason == ErasureBlockReason.EntityFailure
}
```

`CheckErasureAsync` uses the same rule resolution, eligibility, `LegalMin` (including `NULL`-anchor protection), hold, and foreign-key-blocking predicates as `PreviewErasureAsync`, but short-circuits:

1. **Planning failures stop first:** If an in-scope entity cannot be planned (for example, `IRetentionRuleProvider.ResolveAsync` returns `null` or anonymisation metadata is invalid), `CheckErasureAsync` returns `ErasureBlockReason.EntityFailure` immediately without reading foreign-key graphs or querying any table.
2. **Child-first `LIMIT 1` queries:** Remaining entities are checked in child-first order with `LIMIT 1` SQL (and early exit across TPC concrete tables), returning as soon as the first blocking entity or row is found so a child hold is reported as the root cause before a parent foreign-key block.

#### `ErasureCheckResult`

| Property | Meaning |
|---|---|
| `CheckedAt` | UTC timestamp when the check was taken. |
| `CanErase` | `true` when no blocker was found; otherwise `false`. |
| `BlockReason` | `ErasureBlockReason.None` when `CanErase` is `true`, or the single first blocking reason found. |
| `BlockingEntityType` | CLR entity type that first blocked erasure, or `null` when `CanErase` is `true`. |
| `BlockingCategory` | Retention category of the blocking entity, or `null` when `CanErase` is `true`. |
| `FailureMessage` | Planning failure message when `BlockReason` is `ErasureBlockReason.EntityFailure`; otherwise `null`. |
| `Caveats` | Cohort-owned snapshot caveat, plus the foreign-key-chain caveat whenever any checked `Purge` entity has blocking FK graphs. |

#### `ErasureBlockReason` (`[Flags]`)

`ErasureCheckResult.BlockReason` carries `None` or the single first blocker encountered; `RetentionPreviewResult.ErasureBlockReasons` carries the bitwise combination across all previewed entities.

| Value | Meaning |
|---|---|
| `None` (`0`) | No erasure blockers were found. |
| `Held` (`1 << 0`) | At least one eligible, due row is protected by an active legal hold. |
| `ForeignKeyBlocked` (`1 << 1`) | At least one eligible, due purge row is blocked by a referencing foreign-key constraint or a protected cascade-reachable child row. |
| `LegalMinRetained` (`1 << 2`) | At least one eligible row is still within a positive `LegalMin` period (or has a `NULL` anchor under a positive `LegalMin`). |
| `EntityFailure` (`1 << 3`) | At least one in-scope entity could not be planned or evaluated. |

::: info Foreign-key chain caveat on `RESTRICT` / `NO ACTION` / `SET DEFAULT`
Read-only checks never delete child rows. Under `ON DELETE CASCADE`, unprotected children do not block the parent; under `ON DELETE RESTRICT`, `NO ACTION`, or `SET DEFAULT`, a child `[ErasureSubject]` table that would be purged earlier in a live erasure can still cause the parent to report `ForeignKeyBlocked` during `CheckErasureAsync` or `PreviewErasureAsync`. Inspect `Caveats` when presenting the result to operators.
:::

## Host-Embedded CLI (`Cohort.Cli`)

Install `Cohort.Cli` and wire `TryRunCohortCliAsync` into `Program.cs` before `await app.RunAsync()`:

```csharp
using Cohort.Cli;

var app = builder.Build();

if (await app.TryRunCohortCliAsync(args))
{
    return;
}

await app.RunAsync();
```

When `args` starts with `cohort`, `TryRunCohortCliAsync` runs the command against your configured host DI container, sets `Environment.ExitCode` on failure, and returns `true`. All other invocations return `false` so your web or worker host starts normally.

### `cohort dry-run`

Previews (and optionally applies) a retention sweep:

```sh
# Single-tenant or multi-tenant (all tenants + tenantless pass by default)
dotnet run -- cohort dry-run

# Target one tenant with optional context overrides
dotnet run -- cohort dry-run --tenant <guid> --jurisdiction GB --tag tier=enterprise

# Target an unlisted tenant not returned by IRetentionTenantSource
dotnet run -- cohort dry-run --tenant <guid> --allow-unlisted-tenant

# Evaluate at a specific UTC or offset timestamp (explicit Z or +/-HH:MM required)
dotnet run -- cohort dry-run --at 2026-06-01T00:00:00Z

# Preview, prompt for confirmation, and run live
dotnet run -- cohort dry-run --apply

# Skip interactive confirmation (for automation / CI)
dotnet run -- cohort dry-run --apply --yes
```

#### Sweep Flags

| Flag | Applies to | Description |
|---|---|---|
| `--tenant <guid>` | `MultiTenant` | Target a single tenant by GUID. |
| `--all-tenants` | `MultiTenant` | Preview all tenants from `IRetentionTenantSource` (default in `MultiTenant` mode; mutually exclusive with `--tenant`). |
| `--at <timestamp>` | Both | Override evaluation instant (`asOf`). Must be ISO-8601 with explicit `Z` or numeric offset (for example, `2026-01-01T00:00:00Z` or `2026-01-01T02:00:00+02:00`). |
| `--apply` | Both | Run preview first, print caveats, abort if preview reports errors, confirm `[y/N]`, then execute live. |
| `--yes` | Both | Skip the interactive confirmation prompt when used with `--apply`. |
| `--allow-unlisted-tenant` | `MultiTenant` | Allow `--tenant` even when not returned by `IRetentionTenantSource` (requires `--tenant`). |
| `--jurisdiction <string>` | `MultiTenant` | Override `TenantContext.Jurisdiction` for `--tenant` (requires `--tenant`). |
| `--tag <key=value>` | `MultiTenant` | Override or add a `TenantContext.Tags` entry (repeatable; requires `--tenant`). |

### `cohort dry-run erasure`

Previews (and optionally applies) a data-subject erasure:

```sh
# Single-tenant
dotnet run -- cohort dry-run erasure --kind customer --subject <id>

# Multi-tenant (requires either --tenant <guid> or --untenanted)
dotnet run -- cohort dry-run erasure --kind customer --subject <id> --tenant <guid>
dotnet run -- cohort dry-run erasure --kind customer --subject <id> --untenanted

# Preview and execute live non-interactively
dotnet run -- cohort dry-run erasure --kind customer --subject <id> --tenant <guid> --apply --yes
```

#### Erasure Flags

| Flag | Required | Description |
|---|---|---|
| `--kind <kind>` | Yes | Non-empty erasure subject kind matching `[ErasureSubject]`. |
| `--subject <value>` | Yes | Non-empty subject identifier value. |
| `--tenant <guid>` | In `MultiTenant` (unless `--untenanted`) | Target a single tenant by GUID. |
| `--untenanted` | In `MultiTenant` (unless `--tenant`) | Target `[RetentionTenantless]` entities without a tenant scope (mutually exclusive with `--tenant`). |
| `--at <timestamp>` | No | Override evaluation instant (ISO-8601 with explicit `Z` or numeric offset). |
| `--apply` | No | Preview, confirm, and run `IRetentionErasure.ExecuteAsync`. |
| `--yes` | No | Skip interactive confirmation when used with `--apply`. |
| `--allow-unlisted-tenant` | No | Allow `--tenant` when not returned by `IRetentionTenantSource` (cannot be combined with `--untenanted`). |
| `--jurisdiction <string>` | No | Override `TenantContext.Jurisdiction` for `--tenant`. |
| `--tag <key=value>` | No | Override a `TenantContext` tag as `key=value` (repeatable). |

::: info Non-interactive confirmation
When `--apply` runs without `--yes` on a non-interactive stdin (EOF), Cohort prints an abort message and exits without modifying any rows.
:::

### `cohort inventory`

Prints the structural retention inventory from `IRetentionInventory.GetSnapshot()` without opening a database connection:

```sh
# Human-readable aligned tables (Retained Entities and Exempt Entities)
dotnet run -- cohort inventory

# Formatted camelCase JSON (categories, entities, and exemptEntities)
dotnet run -- cohort inventory --json
```

In plain-text mode, `cohort inventory` prints a `Retained Entities` table (`Entity`, `Category`, `EntityId`, `Tenancy`, `Anchor`, `Tables`, `Erasure`) — or `(no retained entities registered)` when none exist — followed by an `Exempt Entities` table (`Entity`, `Tables`, `Reason`) whenever `[ExemptFromRetention]` entities are present. In `--json` mode, `ClrType` is serialised as its full type name and `Tenancy` as `"TenantScoped"` or `"Tenantless"`. If model or option validation fails, Cohort writes the `CohortReadinessException` errors to `stderr` and exits with code `1`.

#### Inventory Flags

| Flag | Required | Description |
|---|---|---|
| `--json` | No | Output the retention inventory as formatted JSON. |
