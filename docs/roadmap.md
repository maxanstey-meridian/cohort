# Cohort Roadmap

Cohort was built clean-room on `.NET 10` and PostgreSQL 15+ in five macro phases, followed by a vertical slice burn-down against the locked oracle suite and pre-closeout hardening.

## Macro Phases (0–4)

| Phase | Name | Scope and Exit Criteria | Status |
|---|---|---|---|
| Phase 0 | Fresh start and pinned public API | Stand up `.NET 10` solution, Meridian tooling (`.editorconfig`, CSharpier, Plumb, `Taskfile.yml`, `AGENTS.md`), machine-readable `docs/rulings.json` and `docs/capabilities.json`, `docs/public-api.md`, `docs/roadmap.md`, compiling public API stubs with `PublicApiAnalyzers`, and calibration tests proving gate and unfiltered JUnit shortfall reporting. | Done |
| Phase 1 | Testcontainers harness and post-state judge | Stand up the shared PostgreSQL Testcontainers harness, template-DB cloning, and an independent post-state judge that inspects PostgreSQL tables, triggers, constraints, and ledgers without sharing Cohort runtime code. | Done |
| Phase 2a | Mechanical discoverer and locked Layer A oracle | Build the `.NET 10` `rows.cs` discoverer reading `docs/rulings.json` and `docs/capabilities.json`, lock the `__oracle__/cohort/` Layer A suite (`169` rows) with `[Trait("OracleStatus", "shortfall")]`, and verify unfiltered JUnit shortfall reporting. | Done |
| Phase 2b | Layer B real-world corpus fixtures and census | Add Layer B real-world corpus fixtures (multi-tenant, ABP-style, timestamp-only, non-public schemas, complex FK graphs) and 3-way FK interaction matrix (`507` cases, now running inside `task gate`). | Done |
| Phase 3 | Core PostgreSQL runtime foundations | Implement the shared PostgreSQL runtime foundations: EF Core metadata extraction into the Registry module, `cohort_key_text` key encoding, SQL identifier quoting, connection/transaction handling, hold-guard triggers, and Cohort table EF mappings. | Done |
| Phase 4 | Vertical slice burn-down | Implement all 9 canonical slices in dependency order until `ledger.mjs open __oracle__/cohort` reports `169/169` active rows and `0` shortfalls, followed by pre-closeout deduplication, security hardening, and mutation gap closure. | Done |

## Phase 4 Burn-Down Table (9 Canonical Slices)

| # | Slice | Module / Surface | Depends On | Primary Capabilities | Status |
|---|---|---|---|---|---|
| 1 | `readiness` | `Registry`, `Hosting`, `Migrations` | Phase 3 | `AddCohort<TContext>`, `ConfigureCohortTables`, `RetentionEntityIds.Of<T>`, `CohortReadinessException`, and all 17 startup refusal checks. | Done |
| 2 | `holds` | `Holds`, `Migrations` | `readiness` | `IRetentionHolds` (`PlaceAsync`, tenant-scoped `RemoveAsync`), `PlaceHoldOutcome`, `CreateCohortHoldGuard`, `GuardHeldRows`, and `CH001` trigger enforcement. | Done |
| 3 | `sweep-purge` | `Retention` | `readiness`, `holds` | `IRetentionSweep`, `Purge` execution, calendar boundary and `LegalMin` evaluation, missing-rule entity failures, null-anchor skipping, and EF mappings. | Done |
| 4 | `sweep-strategies` | `Retention`, `Hosting` | `sweep-purge` | `SoftDelete` (`ISoftDeleteWriter`, `SoftDeleteWriters`), `Anonymise` (`AnonymisedAt`, `IAnonymiseValueFactory`, `IAnonymiseUpdateHook`), and `AddRetirementStep<TEntity, TStep>`. | Done |
| 5 | `fk-graph` | `Registry`, `Retention` | `sweep-purge`, `holds` | Safe retirement ordering and blocking across `CASCADE`, `RESTRICT`, `NO ACTION`, `SET NULL`, and `SET NULL (cols)`, plus self-references, cyclic intermediates, and cascade hold blocking. | Done |
| 6 | `erasure` | `Retention` | `sweep-strategies`, `fk-graph` | `IRetentionErasure`, `[ErasureSubject]` resolution, strict purge-or-anonymise semantics, owned/caller transactions, and count-only erasure ledger. | Done |
| 7 | `host-delete` | `Retention`, `Holds` | `holds`, `fk-graph` | `IHostDeleteGuard` (`Executed` / `Protected`) and direct host SQL delete protection via hold-guard triggers. | Done |
| 8 | `runtime` | `Hosting`, `Retention` | `sweep-purge`, `erasure` | Caller transactions (`BeginTransaction`, `UseTransaction`, `TransactionScope`, raw connection), isolation levels, savepoints, PgBouncer transaction mode, row-lock contention, and RLS `IRetentionExecutionScope`. | Done |
| 9 | `worker` | `Hosting` | `sweep-purge`, `runtime` | `AddCohortWorker` thin Cronos-backed cron loop iterating `IRetentionTenantSource` on `CohortOptions.Schedule` and `CohortOptions.TimeZone`. | Done |
