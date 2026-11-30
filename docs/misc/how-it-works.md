# How It Works

Cohort is designed around PostgreSQL's concurrency, catalog, and locking primitives so retention remains safe under concurrent application writes and complex relational schemas.

## Live `pg_constraint` Foreign-Key Graph

Rather than relying solely on EF Core navigation metadata—which can omit constraints created by raw SQL migrations or partition children—Cohort queries `pg_catalog.pg_constraint` live at the start of each sweep, erasure, or `IHostDeleteGuard` call:

- Partitioned child and parent OIDs are normalized upward via `pg_catalog.pg_inherits` to their root tables.
- TPT (table-per-type) primary-key inheritance links are excluded from blocking and ordering cycles so derived tables delete cleanly from leaf to root.

### Child-First Ordering and Tarjan SCC Cycle Breaking

`ForeignKeyGraphPlanner` builds a directed dependency graph (`child -> parent`) across retained entities, walking transitively through unmarked/exempt intermediate tables and partial-TPH tables:

1. **Topological pass:** Entities with zero unretired children are scheduled first, ordered deterministically by `(Schema, TableName, EntityId)`.
2. **Tarjan SCC cycle breaking:** When foreign-key cycles exist, Cohort runs Tarjan's strongly connected components (SCC) algorithm over the remaining graph and restricts cycle breaking to **source SCCs** (components with zero incoming edges from other remaining SCCs). Acyclic downstream parent chains below a cycle are always swept *after* the cycle rather than stalling across multiple runs.

### Purge Blocking and Cascade Hold Safety

`Purge` never cascades silently into a retained descendant without that descendant's own retirement decision:

- Any referencing `ON DELETE RESTRICT` or `ON DELETE NO ACTION` row blocks purging the parent row (`BlockedCount`).
- Any `ON DELETE CASCADE` path that reaches a retained table (including through unmarked or partial-TPH intermediates) blocks purging the parent row whenever a reachable retained child exists.
- When a cascade path traverses intermediate tables, Cohort locks intermediate rows `FOR UPDATE` to fixpoint before classifying the batch so concurrent child inserts cannot slip past the check.

## Locked Batch Engine

Sweeps and erasures paginate by primary key in deterministic `CohortOptions.BatchSize` windows:

1. **Statement 1 (`FOR UPDATE SKIP LOCKED`):** Locks candidate due rows in primary-key order without waiting on rows locked by active host transactions.
2. **Statement 2 (fresh `READ COMMITTED` snapshot):** Classifies locked rows against `retention_holds` and foreign-key blocking predicates in a separate SQL statement. Because PostgreSQL `READ COMMITTED` takes a fresh snapshot per statement, any `PlaceHold` or child insert committed right before Cohort acquired the row lock is guaranteed to be visible.
3. **Mutation (`RETURNING`) and accounting:**
   - Plain, TPH, TPC, and partitioned tables address locked rows directly via PostgreSQL's `(tableoid, ctid)` physical tuple locator.
   - TPT entities span multiple tables, so Cohort locks owned descendant and ancestor tables in inheritance order and deletes/updates leaf-to-root using chunked `VALUES` primary-key joins inside an internal `SAVEPOINT`. If a PostgreSQL `BEFORE` trigger suppresses a subset of rows mid-hierarchy, Cohort rolls back to the savepoint and retries with the surviving intersection so partial-table mutations never commit.

## Supported EF Core Mappings

Cohort inspects EF Core's `IModel` and supports:

- **Plain tables** (single entity to single table, single or composite primary keys, and EF Core `ValueConverter` properties).
- **Table splitting** (multiple entity types sharing one table when configured unambiguously).
- **Owned entity types** mapped either inline as table columns or inside PostgreSQL `jsonb` columns.
- **TPH (table-per-hierarchy):** `[Retain]` on the base type, on a concrete subtype only (scoped by discriminator), or on both base and subtype.
- **TPT (table-per-type):** `[Retain]` on the base table, on a derived subtype table, or on both, with leaf-to-root deletion and savepoint rollback protection.
- **TPC (table-per-concrete-type):** `[Retain]` on an abstract base type or individual concrete tables.
- **Declaratively partitioned tables (`relkind = 'p'`):** Partition-root FK normalization, `(tableoid, ctid)` batch mutation, and automatic recursive trigger installation across leaf partitions.
