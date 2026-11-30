# Preview and CLI

Cohort provides both an application service (`IRetentionPreview`) and an optional host-embedded CLI (`Cohort.Cli`) to inspect what a sweep or erasure would do before mutating any data.

## `IRetentionPreview`

Inject `IRetentionPreview` and call `PreviewSweepAsync` or `PreviewErasureAsync`:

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
```

Preview executes a read-only `SELECT COUNT(*) FILTER (...)` per entity with **zero row locks**, **zero table writes**, **zero `retention_runs` rows**, and without invoking `IRetentionStep<TEntity>` or `IAnonymiseValueFactory`.

### `EntityPreviewCount` and `Caveats`

Each item in `RetentionPreviewResult.Counts` is an `EntityPreviewCount`:

| Property | Meaning |
|---|---|
| `WouldAffect` | Rows currently eligible to be retired. |
| `HeldCount` | Due rows currently protected by an active hold. |
| `CurrentlyBlockedCount` | Due rows currently blocked by foreign-key constraints or cascade-reachable retained rows. |
| `SkippedCount` | Due rows already soft-deleted or anonymised. |
| `NullAnchorCount` | Rows with a `NULL` anchor value. |
| `RetainedCount` | Rows not yet due (within `Period` or `LegalMin`). |

Every `RetentionPreviewResult` includes Cohort-owned `Caveats`:

- **Snapshot caveat (always included):** Preview is a read-only snapshot; host `BEFORE DELETE` / `BEFORE UPDATE` triggers and runtime `IAnonymiseValueFactory` implementations are not executed during preview.
- **Foreign-key chain caveat (included when any `Purge` entity has blocking FK graphs):** Parent tables with foreign-key children may report a higher `CurrentlyBlockedCount` (and lower `WouldAffect`) than a live run because child rows are not actually deleted during preview.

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
