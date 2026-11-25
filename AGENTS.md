# Cohort — Repo Instructions

## Commands

- **Gate:** `task gate` (runs `format:check`, `plumb`, `build`, and `test` in order)
- **Install / restore:** `task install`
- **Build:** `task build`
- **Targeted tests:** `dotnet test Cohort.Tests/Cohort.Tests.csproj --filter <Expression>`
- **Oracle JUnit (unfiltered):** `task oracle:junit`
- **Layer B census:** `task census`
- **Format check:** `task format:check` (apply with `task format`)
- **Plumb:** `task plumb`

## Clean-Room Rule

Never copy code, SQL, docs, or test helpers from `/Users/max/Sites/medway/cohort` or `/Users/max/Sites/CohortNewOld`. Author all code, documentation, and tests fresh in this repository.

## Module Architecture

Internal modules live under `Cohort/Modules/` and follow a strict one-way dependency DAG, declared in `.plumb-modules.json` and enforced by Plumb and ArchUnitNET:

`Registry <- Holds <- Retention <- Erasure`

- `Registry` depends on no sibling module.
- `Holds` depends on `Registry`.
- `Retention` depends on `Registry` and `Holds`.
- `Erasure` depends on `Retention`.

Public library contract types live in `Cohort/Abstractions/` (`Cohort.Domain` and `Cohort.Application`), beside `Cohort/Hosting/` and `Cohort/Migrations/`.

## Shortfall Trait Convention

Mark tests for not-yet-implemented oracle slices with `[Trait("OracleStatus", "shortfall")]`. Never use `Skip=` on shortfall tests: `task test` excludes both `OracleStatus=shortfall` and `Category=LayerB` (`OracleStatus!=shortfall&Category!=LayerB`), `task oracle:junit` runs unfiltered so the oracle ledger records red shortfalls, and `task census` runs `Category=LayerB` against `Cohort.Tests/LayerB/census-baseline.json`.

## Never-Commit Paths

Never commit files under:

- `.plans/`
- `TestResults/`
