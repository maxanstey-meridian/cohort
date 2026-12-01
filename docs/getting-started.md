# Getting Started

Cohort enforces data retention, legal holds, and data-subject erasure directly inside PostgreSQL from attributes on your EF Core entities. Instead of maintaining ad-hoc SQL cleanup scripts out of band, your domain model declares what each table stores, which timestamp governs its age, and which columns identify data subjects.

## Prerequisites

- **.NET 10** (`net10.0`, SDK `10.0.100` or later)
- **EF Core 10** (`10.0.0` or later) with `Npgsql.EntityFrameworkCore.PostgreSQL` `10.0.0` or later
- **PostgreSQL 15 or later** (required for statement-level transition-table triggers, `ON DELETE SET NULL (column_list)`, and `pg_catalog.pg_inherits` partition traversal)

## Installation

Install the core library, and optionally add the host-embedded CLI package:

```sh
dotnet add package Cohort --prerelease
# Optional: host-embedded dry-run and live sweep CLI
dotnet add package Cohort.Cli --prerelease
```

## Three-Step Setup

### 1. Decorate your entities

Every retained entity carries `[Retain(category, anchorMember)]` and a permanent `[RetentionEntityId(guid)]`. Non-retained tables that you want to document as intentionally outside retention carry `[ExemptFromRetention(reason)]`:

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

::: warning Never change a `[RetentionEntityId]` GUID
Cohort stores holds, run summaries, and retired row keys against the GUID in `[RetentionEntityId]`, not the CLR class name. Changing or reusing a GUID breaks existing holds and historical audit records.
:::

Readiness validation verifies that `[Retain]` and `[ExemptFromRetention]` are never applied to the same entity, that every `[RetentionEntityId]` is a unique non-empty GUID, and that every anchor property exists and maps to `DateTime`, `DateTimeOffset`, or `DateOnly`.

### 2. Configure tables, services, and rules

Add Cohort's internal tables (`retention_holds`, `retention_runs`, `retention_run_entity_summaries`, and `retention_run_rows`) to your `DbContext` model via `ConfigureCohortTables()`, then generate and apply an EF Core migration:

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

Tenancy configuration is mandatory: call either `SingleTenant()` or `MultiTenant("TenantId")` on `CohortOptionsBuilder`. Leaving tenancy unconfigured throws `CohortReadinessException` on first use.

### 3. Execute a sweep

Inject `IRetentionSweep` and run a sweep:

```csharp
using Cohort.Application;

var result = await retentionSweep.ExecuteAsync(
    RetentionSweepRequest.Untenanted(),
    cancellationToken
);
```

On first execution, Cohort runs [readiness checks](/reference/readiness), validates your EF Core model and PostgreSQL 15+ server version, and installs hold-guard functions and triggers (unless already installed via migrations or a migration-job readiness pass). Due rows are retired in child-first foreign-key order in locked batches of `5000` rows (`CohortOptions.BatchSize` default), while held, lock-contended, and foreign-key-blocked rows are skipped and reported in `RetentionSweepResult.Counts`.

## Next Steps

- Define tenant-aware rules and `LegalMin` floors in [Retention Rules](/guides/retention-rules).
- Configure `SoftDelete` and `Anonymise` in [Strategies and Anonymisation](/guides/strategies-and-anonymisation).
- Enforce database-level holds in [Legal Holds](/guides/legal-holds).
- Preview sweeps without taking locks in [Preview and CLI](/guides/preview-and-cli).
