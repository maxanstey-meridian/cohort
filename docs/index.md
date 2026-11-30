---
layout: home

hero:
  name: Cohort
  text: Your schema is the retention contract
  tagline: PostgreSQL-native data retention, legal holds, and data-subject erasure for EF Core 10.
  actions:
    - theme: brand
      text: Get Started
      link: /getting-started
    - theme: alt
      text: API Reference
      link: /reference/attributes

features:
  - title: Declarative Entity Contract
    details: Mark EF Core entities with [Retain], [RetentionEntityId], and [ExemptFromRetention]. Readiness validates your model, options, and PostgreSQL 15+ catalog before touching any row.
  - title: Database-Enforced Legal Holds
    details: Place per-row holds through IRetentionHolds. PostgreSQL triggers enforce holds at the database boundary, blocking direct DELETE and TRUNCATE statements with SQLSTATE CH001.
  - title: Live Foreign-Key Graph Safety
    details: Reads pg_catalog.pg_constraint per run, orders entities child-first with Tarjan SCC cycle breaking, and blocks Purge across CASCADE, RESTRICT, and NO ACTION paths onto retained rows.
  - title: Purge, Soft Delete, and Anonymise
    details: Choose hard deletion, flag-or-timestamp soft deletion, or column-level anonymisation with built-in redactions, custom IAnonymiseValueFactory implementations, and IRetentionStep<TEntity> side effects.
  - title: Strict Data-Subject Erasure
    details: Erase all rows matching an [ErasureSubject] across owned or caller transactions. Anonymises or purges without soft-deleting, honours positive LegalMin and holds, and logs count-only ledger summaries.
  - title: Multi-Tenant and RLS Ready
    details: Enforce single-tenant or multi-tenant isolation, run tenantless passes, wrap database work in IRetentionExecutionScope, and preview sweeps or erasures safely with IRetentionPreview and Cohort.Cli.
---
