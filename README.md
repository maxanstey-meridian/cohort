<h1 align="center">Cohort</h1>

<p align="center">
  <a href="https://www.nuget.org/packages/Cohort"><img src="https://img.shields.io/nuget/vpre/Cohort.svg" alt="NuGet"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License"></a>
</p>

**Your schema is the retention contract.** Cohort enforces data retention, legal holds, and data-subject erasure directly inside your PostgreSQL database from attributes on your EF Core entities. You mark each entity with a retention category, a stable GUID identity, and a timestamp anchor; Cohort reads your live foreign-key graph, installs PostgreSQL hold-guard triggers, and retires due rows in locked batches across plain tables, table splitting, TPH (table-per-hierarchy), TPT (table-per-type), TPC (table-per-concrete-type), and declaratively partitioned tables.

It gives you the same outcome as a folder of nightly SQL cleanup jobs, except the rules sit next to the entities they govern, holds are enforced in PostgreSQL itself (blocking even direct `DELETE` and `TRUNCATE` statements with SQLSTATE `CH001`), and `Purge` sweeps never cascade-delete a retained descendant without its own retirement decision. On first use, readiness validates your EF Core model, options, and PostgreSQL version before issuing any DDL (Data Definition Language) and throws `CohortReadinessException` with every misconfiguration rather than running half-configured. PostgreSQL 15+ only.

## Prerequisites

- **.NET 10** (`net10.0`, SDK `10.0.100` or later)
- **EF Core 10** (`10.0.0` or later) with `Npgsql.EntityFrameworkCore.PostgreSQL` `10.0.0` or later
- **PostgreSQL 15 or later** (required for statement-level transition-table triggers and `pg_catalog.pg_inherits` partition traversal)

## Install

```sh
dotnet add package Cohort --prerelease
# Optional: host-embedded dry-run and live sweep CLI
dotnet add package Cohort.Cli --prerelease
```

## Three steps in

### 1. Mark the entities you keep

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

    public DateTimeOffset CreatedAt { get; set; }
}

[ExemptFromRetention("Static currency lookup table")]
public sealed class Currency
{
    public string Code { get; set; } = string.Empty;
}
```

Every mapped entity in your `DbContext` must carry `[Retain]` and `[RetentionEntityId]`, or `[ExemptFromRetention]` — readiness refuses unmarked tables so new tables never silently escape retention. Never change a `[RetentionEntityId]` GUID once rows or holds exist: Cohort keys holds and audit logs by that GUID, not by the CLR type name.

### 2. Add Cohort's tables and wire your host

Add Cohort's ledger and hold tables (`retention_holds`, `retention_runs`, `retention_run_entity_summaries`, and `retention_run_rows`) to your `DbContext` model and create an EF Core migration:

```csharp
using Cohort.Migrations;
using Microsoft.EntityFrameworkCore;

public sealed class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Invoice> Invoices => Set<Invoice>();
    public DbSet<Currency> Currencies => Set<Currency>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Currency>().HasKey(c => c.Code);
        modelBuilder.ConfigureCohortTables();
    }
}
```

Register Cohort and your `IRetentionRuleProvider` in dependency injection:

```csharp
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;

services.AddCohort<AppDbContext>(options =>
    options.SingleTenant().TimeZone("Europe/London")
);
services.AddScoped<IRetentionRuleProvider, AppRetentionRuleProvider>();

public sealed class AppRetentionRuleProvider : IRetentionRuleProvider
{
    public Task<RetentionRule?> ResolveAsync(
        RetentionResolutionContext context,
        CancellationToken cancellationToken = default
    )
    {
        RetentionRule? rule = context.Category switch
        {
            "invoices" => new RetentionRule(
                RetentionPeriod.FromYears(7),
                RetentionStrategy.Purge,
                LegalMin: RetentionPeriod.FromYears(6)
            ),
            _ => null,
        };
        return Task.FromResult(rule);
    }
}
```

`LegalMin` sets a statutory floor that neither sweeps, host deletes, nor erasure may cross. For multi-tenant apps, call `options.MultiTenant("TenantId")` (or mark properties with `[RetentionTenant]` and shared tables with `[RetentionTenantless]`) and register an `IRetentionExecutionScope` if your database uses PostgreSQL Row-Level Security (RLS). Hold-guard triggers install automatically on first readiness check, explicitly in migrations with `CreateCohortHoldGuard` and `GuardHeldRows`, or from an owner-role migration job via `IRetentionReadiness.EnsureReadyAsync` (without registering `IRetentionRuleProvider`) so least-privilege runtime roles need zero DDL privileges.

### 3. Run a sweep

```csharp
using Cohort.Application;

var result = await retentionSweep.ExecuteAsync(
    RetentionSweepRequest.Untenanted(),
    cancellationToken
);
```

Invoices older than seven calendar years (and past the six-year legal minimum, evaluated in `Europe/London`) are deleted in child-first foreign-key order in locked batches of 5,000 rows (`BatchSize` default). Held, lock-contended, and foreign-key-blocked rows are skipped and reported on `EntitySweepCount` (`HeldCount`, `SkippedCount`, and `BlockedCount`), and the run summary and retired keys are written to `retention_runs`, `retention_run_entity_summaries`, and `retention_run_rows`.

## Also in the box

- **Read-only preview (`IRetentionPreview`):** Call `PreviewSweepAsync` or `PreviewErasureAsync` to inspect `WouldAffect`, `HeldCount`, `CurrentlyBlockedCount`, `SkippedCount`, `NullAnchorCount`, and `RetainedCount` without modifying data, taking row locks, or writing to `retention_runs`. Each `RetentionPreviewResult` includes Cohort-owned `Caveats` explaining snapshot drift and foreign-key chains.
- **Model inventory and category coverage (`IRetentionInventory`):** Call `GetSnapshot()` to inspect every `[Retain]` category, entity, relational table, tenancy scope, anchor column, anonymised column, erasure subject kind, and `[ExemptFromRetention]` exemption with zero database connections, check host category catalogs in both directions with `ValidateHostCategories`, or run `dotnet run -- cohort inventory [--json]` from `Cohort.Cli`.
- **Host-embedded CLI (`Cohort.Cli`):** Call `if (await app.TryRunCohortCliAsync(args)) return;` before `app.RunAsync()` to run `dotnet run -- cohort dry-run` (or `cohort dry-run erasure --kind <kind> --subject <id>`). Preview runs are read-only by default and show Cohort's caveats; pass `--apply` to preview, confirm interactively (or `--yes`), and execute live.
- **Legal holds (`IRetentionHolds`):** Place, inspect (`ListActiveAsync`), and remove holds by `RetainedRow.ForKey(RetentionEntityIds.Of<Invoice>(), tenantId, invoiceId)`. Active holds block sweeps and are enforced at the database boundary by PostgreSQL triggers that abort `DELETE` and `TRUNCATE` with SQLSTATE `CH001` (`HoldGuard.SqlState`).
- **Host delete guard (`IHostDeleteGuard`):** Wrap user-initiated deletes in `ExecuteAsync(rows, deleteAction)` to lock the target rows and every cascade-reachable descendant to fixpoint, return `HostDeleteOutcome.Protected` if any target or descendant is held or within `LegalMin`, and enlist in your `DbContext` transaction.
- **Data-subject erasure (`IRetentionErasure`):** Erase all rows matching an `[ErasureSubject("customer")]` key via `RetentionErasureRequest.Untenanted` or `Tenanted` under `ErasureTransaction.Owned` or `Caller`. Always anonymises entities with anonymise members and purges the rest (never soft-deletes), honours positive `LegalMin` and holds, and writes count-only summaries with zero rows in `retention_run_rows`.
- **Soft delete, anonymisation, and retirement steps:** Configure `SoftDeleteTimestampOnly`, `SoftDeleteFlagAndTimestamp`, or a custom `ISoftDeleteWriter`; redact columns with `[Anonymise]`, `[AnonymiseWith(typeof(TFactory))]`, `[RetentionAnonymisedAt]`, and `IAnonymiseUpdateHook`; and run in-transaction side effects (such as outbox writes) via `AddRetirementStep<TEntity, TStep>()`.
- **Foreign-key graph safety:** Reads `pg_catalog.pg_constraint` live per run, orders entities child-first (breaking cycles deterministically), and blocks `Purge` across `RESTRICT`, `NO ACTION`, `CASCADE` onto retained rows, self-references, and cyclic unretained or partial-TPH intermediates.
- **Scheduled background worker (`AddCohortWorker`):** Runs a Cronos-backed cron loop on `CohortOptions.Schedule` and `CohortOptions.TimeZone`, iterating tenants from `IRetentionTenantSource` in multi-tenant mode plus a tenantless pass.
- **Transactions and connection pooling:** Works inside caller-owned EF Core, `TransactionScope`, or raw `NpgsqlTransaction` transactions via savepoints, runs under PgBouncer transaction pooling, and enters `IRetentionExecutionScope` around every database call and tenant enumeration.

## Documentation

[Public API](docs/public-api.md) · [Roadmap](docs/roadmap.md) · [Capabilities](docs/capabilities.json) · [Rulings](docs/rulings.json) (architectural decisions and deliberate omissions)

## License

[MIT](LICENSE)
