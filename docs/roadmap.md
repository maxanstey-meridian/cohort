# Cohort Roadmap

Cohort is being built clean-room on `.NET 10` and PostgreSQL 15+ in five macro phases, followed by a vertical slice burn-down against the locked oracle suite.

## Macro Phases (0–4)

| Phase | Name | Scope and Exit Criteria | Status |
|---|---|---|---|
| Phase 0 | Fresh start and pinned public API | Stand up `.NET 10` solution, Meridian tooling (`.editorconfig`, CSharpier, Plumb, `Taskfile.yml`, `AGENTS.md`), machine-readable `docs/rulings.json` and `docs/capabilities.json`, `docs/public-api.md`, `docs/roadmap.md`, compiling public API stubs with `PublicApiAnalyzers`, and calibration tests proving gate and unfiltered JUnit shortfall reporting. | In progress |
| Phase 1 | Testcontainers harness and post-state judge | Stand up the shared PostgreSQL Testcontainers harness, template-DB cloning, Respawn reset, and an independent post-state judge that inspects PostgreSQL tables, triggers, constraints, and ledgers without sharing Cohort runtime code. | Not started |
| Phase 2a | Mechanical discoverer and locked Layer A oracle | Build the `.NET 10` `rows.cs` discoverer reading `docs/rulings.json` and `docs/capabilities.json`, lock the `__oracle__/cohort/` Layer A suite with `[Trait("OracleStatus", "shortfall")]`, and verify unfiltered JUnit shortfall reporting. | Not started |
| Phase 2b | Layer B real-world corpus fixtures and census | Add Layer B real-world corpus fixtures (multi-tenant, ABP-style, timestamp-only, non-public schemas, complex FK graphs) and pin `census-baseline.json` behind `task census`. | Not started |
| Phase 3 | Core PostgreSQL runtime foundations | Implement the shared PostgreSQL runtime foundations: EF Core metadata extraction into the Registry module, `cohort_key_text` key encoding, SQL identifier quoting, connection/transaction handling, and Cohort table EF mappings. | Not started |
| Phase 4 | Vertical slice burn-down | Implement each of the 9 canonical slices in dependency order, turning its locked Layer A shortfall tests green and removing `[Trait("OracleStatus", "shortfall")]` slice by slice until `task oracle:junit` is completely green. | Not started |

## Phase 4 Burn-Down Table (9 Canonical Slices)

| # | Slice | Module / Surface | Depends On | Primary Capabilities | Status |
|---|---|---|---|---|---|
| 1 | `readiness` | `Registry`, `Hosting`, `Migrations` | Phase 3 | `AddCohort<TContext>`, `ConfigureCohortTables`, `RetentionEntityIds.Of<T>`, `CohortReadinessException`, and all 13 startup refusal checks. | Stubbed in Phase 0 |
| 2 | `holds` | `Holds`, `Migrations` | `readiness` | `IRetentionHolds` (`PlaceAsync`, `RemoveAsync`), `PlaceHoldOutcome`, `CreateCohortHoldGuard`, `GuardHeldRows`, and `CH001` trigger enforcement. | Stubbed in Phase 0 |
| 3 | `sweep-purge` | `Retention` | `readiness`, `holds` | `IRetentionSweep`, `Purge` execution, calendar boundary and `LegalMin` evaluation, missing-rule entity failures, null-anchor skipping, and EF mappings. | Stubbed in Phase 0 |
| 4 | `sweep-strategies` | `Retention`, `Hosting` | `sweep-purge` | `SoftDelete` (`ISoftDeleteWriter`, `SoftDeleteWriters`), `Anonymise` (`AnonymisedAt`, `IAnonymiseValueFactory`, `IAnonymiseUpdateHook`), and `AddRetirementStep<TEntity, TStep>`. | Stubbed in Phase 0 |
| 5 | `fk-graph` | `Registry`, `Retention` | `sweep-purge`, `holds` | Safe retirement ordering and blocking across `CASCADE`, `RESTRICT`, `NO ACTION`, `SET NULL`, and `SET NULL (cols)`, plus self-references and cascade hold blocking. | Stubbed in Phase 0 |
| 6 | `erasure` | `Erasure` | `sweep-strategies`, `fk-graph` | `IRetentionErasure`, `[ErasureSubject]` resolution, strict purge-or-anonymise semantics, owned/caller transactions, and count-only erasure ledger. | Stubbed in Phase 0 |
| 7 | `host-delete` | `Retention`, `Holds` | `holds`, `fk-graph` | `IHostDeleteGuard` (`Executed` / `Protected`) and direct host SQL delete protection via hold-guard triggers. | Stubbed in Phase 0 |
| 8 | `runtime` | `Hosting`, `Retention`, `Erasure` | `sweep-purge`, `erasure` | Caller transactions (`BeginTransaction`, `UseTransaction`, `TransactionScope`, raw connection), isolation levels, savepoints, PgBouncer transaction mode, row-lock contention, and RLS `IRetentionExecutionScope`. | Stubbed in Phase 0 |
| 9 | `worker` | `Hosting` | `sweep-purge`, `runtime` | `AddCohortWorker` thin Cronos-backed cron loop iterating `IRetentionTenantSource` on `CohortOptions.Schedule` and `CohortOptions.TimeZone`. | Stubbed in Phase 0 |
