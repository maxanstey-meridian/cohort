using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Domain;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;

namespace Cohort.Modules.Registry.Infrastructure;

internal sealed class PostgresForeignKeyGraphReader(ICohortDbContextAccessor dbContextAccessor)
    : IForeignKeyGraphReader
{
    private const string ReadForeignKeysSql = """
        WITH RECURSIVE table_roots AS (
            SELECT
                c.oid AS rel_oid,
                c.oid AS root_oid
            FROM pg_catalog.pg_class c
            WHERE c.relkind IN ('r', 'p')
              AND NOT EXISTS (
                  SELECT 1
                  FROM pg_catalog.pg_inherits i
                  JOIN pg_catalog.pg_class p
                    ON p.oid = i.inhparent
                  WHERE i.inhrelid = c.oid
                    AND p.relkind = 'p'
              )
            UNION ALL
            SELECT
                i.inhrelid AS rel_oid,
                tr.root_oid AS root_oid
            FROM pg_catalog.pg_inherits i
            JOIN pg_catalog.pg_class p
              ON p.oid = i.inhparent
            JOIN table_roots tr
              ON tr.rel_oid = i.inhparent
            WHERE p.relkind = 'p'
        )
        SELECT
            con.oid AS constraint_oid,
            con.conname::text AS constraint_name,
            child_ns.nspname::text AS child_schema,
            child_cls.relname::text AS child_table,
            child_root_ns.nspname::text AS child_root_schema,
            child_root_cls.relname::text AS child_root_table,
            (
                SELECT array_agg(a.attname::text ORDER BY u.ord)
                FROM unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
                JOIN pg_catalog.pg_attribute a
                  ON a.attrelid = con.conrelid
                 AND a.attnum = u.attnum
            ) AS child_cols,
            parent_ns.nspname::text AS parent_schema,
            parent_cls.relname::text AS parent_table,
            parent_root_ns.nspname::text AS parent_root_schema,
            parent_root_cls.relname::text AS parent_root_table,
            (
                SELECT array_agg(a.attname::text ORDER BY u.ord)
                FROM unnest(con.confkey) WITH ORDINALITY AS u(attnum, ord)
                JOIN pg_catalog.pg_attribute a
                  ON a.attrelid = con.confrelid
                 AND a.attnum = u.attnum
            ) AS parent_cols,
            con.confdeltype::text AS delete_action,
            con.condeferrable AS is_deferrable,
            con.condeferred AS initially_deferred,
            CASE
                WHEN con.confdelsetcols IS NULL THEN NULL
                ELSE (
                    SELECT array_agg(a.attname::text ORDER BY u.ord)
                    FROM unnest(con.confdelsetcols) WITH ORDINALITY AS u(attnum, ord)
                    JOIN pg_catalog.pg_attribute a
                      ON a.attrelid = con.conrelid
                     AND a.attnum = u.attnum
                )
            END AS set_null_cols
        FROM pg_catalog.pg_constraint con
        JOIN pg_catalog.pg_class child_cls
          ON child_cls.oid = con.conrelid
        JOIN pg_catalog.pg_namespace child_ns
          ON child_ns.oid = child_cls.relnamespace
        LEFT JOIN table_roots child_tr
          ON child_tr.rel_oid = con.conrelid
        JOIN pg_catalog.pg_class child_root_cls
          ON child_root_cls.oid = COALESCE(child_tr.root_oid, con.conrelid)
        JOIN pg_catalog.pg_namespace child_root_ns
          ON child_root_ns.oid = child_root_cls.relnamespace
        JOIN pg_catalog.pg_class parent_cls
          ON parent_cls.oid = con.confrelid
        JOIN pg_catalog.pg_namespace parent_ns
          ON parent_ns.oid = parent_cls.relnamespace
        LEFT JOIN table_roots parent_tr
          ON parent_tr.rel_oid = con.confrelid
        JOIN pg_catalog.pg_class parent_root_cls
          ON parent_root_cls.oid = COALESCE(parent_tr.root_oid, con.confrelid)
        JOIN pg_catalog.pg_namespace parent_root_ns
          ON parent_root_ns.oid = parent_root_cls.relnamespace
        WHERE con.contype = 'f'
          AND con.conparentid = 0
          AND child_ns.nspname NOT IN ('pg_catalog', 'information_schema')
        ORDER BY con.oid;
        """;

    public async Task<ForeignKeyGraph> ReadAsync(
        IRetentionRegistry registry,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(registry);

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var currentTransaction =
            dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

        var rawEdges = new List<RawForeignKeyEdge>();
        var contractEdges = new List<ForeignKeyEdge>();

        await using (
            var cmd = new NpgsqlCommand(ReadForeignKeysSql, lease.Connection, currentTransaction)
        )
        {
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);

            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var constraintOid = reader.GetFieldValue<uint>(0);
                var constraintName = reader.GetString(1);
                var childSchema = reader.GetString(2);
                var childTable = reader.GetString(3);
                var childRootSchema = reader.GetString(4);
                var childRootTable = reader.GetString(5);
                var childCols = reader.GetFieldValue<string[]>(6);
                var parentSchema = reader.GetString(7);
                var parentTable = reader.GetString(8);
                var parentRootSchema = reader.GetString(9);
                var parentRootTable = reader.GetString(10);
                var parentCols = reader.GetFieldValue<string[]>(11);
                var deleteActionCode = reader.GetString(12);
                var isDeferrable = reader.GetBoolean(13);
                var initiallyDeferred = reader.GetBoolean(14);
                var setNullCols = reader.IsDBNull(15) ? null : reader.GetFieldValue<string[]>(15);

                var domainAction = ParseDeleteAction(deleteActionCode, constraintName);
                var contractAction = MapDeleteAction(domainAction);

                rawEdges.Add(
                    new RawForeignKeyEdge(
                        constraintOid,
                        constraintName,
                        childSchema,
                        childTable,
                        childRootSchema,
                        childRootTable,
                        childCols,
                        parentSchema,
                        parentTable,
                        parentRootSchema,
                        parentRootTable,
                        parentCols,
                        domainAction,
                        isDeferrable,
                        initiallyDeferred,
                        setNullCols
                    )
                );

                contractEdges.Add(
                    new ForeignKeyEdge(
                        constraintOid,
                        constraintName,
                        childSchema,
                        childTable,
                        childRootSchema,
                        childRootTable,
                        childCols,
                        parentSchema,
                        parentTable,
                        parentRootSchema,
                        parentRootTable,
                        parentCols,
                        contractAction,
                        isDeferrable,
                        initiallyDeferred,
                        setNullCols
                    )
                );
            }
        }

        var entityInputs = new List<RetainedEntityGraphInput>(registry.Entities.Count);
        var partialTphFiltersByEntityId = new Dictionary<Guid, TphFilterMetadata>();

        foreach (var entity in registry.Entities)
        {
            var physicalTables = new List<DomainTableRef>(entity.PhysicalTables.Count);
            foreach (var physicalTable in entity.PhysicalTables)
            {
                physicalTables.Add(
                    new DomainTableRef(physicalTable.Schema, physicalTable.TableName)
                );
            }

            List<DomainTableRef> ownedTables;
            var tptLinks = new List<DomainTptInheritanceLink>();
            if (entity.TptHierarchy is not null)
            {
                ownedTables = new List<DomainTableRef>(
                    1 + entity.TptHierarchy.OwnedDescendantTables.Count
                );
                if (entity.Schema is not null && entity.TableName is not null)
                {
                    ownedTables.Add(new DomainTableRef(entity.Schema, entity.TableName));
                }

                foreach (var ownedDescendant in entity.TptHierarchy.OwnedDescendantTables)
                {
                    ownedTables.Add(
                        new DomainTableRef(ownedDescendant.Schema, ownedDescendant.TableName)
                    );
                }

                foreach (var link in entity.TptHierarchy.InheritanceLinks)
                {
                    tptLinks.Add(
                        new DomainTptInheritanceLink(
                            link.ChildSchema,
                            link.ChildTable,
                            link.ChildPkColumns,
                            link.ParentSchema,
                            link.ParentTable,
                            link.ParentPkColumns
                        )
                    );
                }
            }
            else
            {
                ownedTables = physicalTables;
            }

            var matchesAllRows = entity.TphFilter is null || entity.TphFilter.MatchesAllRows;
            if (!matchesAllRows && entity.TphFilter is not null)
            {
                partialTphFiltersByEntityId[entity.EntityId] = entity.TphFilter;
            }

            entityInputs.Add(
                new RetainedEntityGraphInput(
                    entity.EntityId,
                    entity.Schema,
                    entity.TableName,
                    physicalTables,
                    ownedTables,
                    matchesAllRows,
                    tptLinks
                )
            );
        }

        var planned = ForeignKeyGraphPlanner.Build(entityInputs, rawEdges);

        var contractPlans = new Dictionary<Guid, EntityForeignKeyPlan>(planned.EntityPlans.Count);
        foreach (var (entityId, plan) in planned.EntityPlans)
        {
            var paths = new List<BlockingForeignKeyPath>(plan.BlockingPaths.Count);
            foreach (var plannedPath in plan.BlockingPaths)
            {
                var hops = new List<CascadePathHop>(plannedPath.Hops.Count);
                foreach (var hop in plannedPath.Hops)
                {
                    hops.Add(
                        new CascadePathHop(
                            hop.ChildSchema,
                            hop.ChildTable,
                            hop.ChildColumns,
                            hop.ParentSchema,
                            hop.ParentTable,
                            hop.ParentColumns,
                            hop.IsSelfReference
                        )
                    );
                }

                var tphFilters = new List<TphFilterMetadata>(
                    plannedPath.LeafPartialTphEntityIds.Count
                );
                foreach (var partialEntityId in plannedPath.LeafPartialTphEntityIds)
                {
                    tphFilters.Add(partialTphFiltersByEntityId[partialEntityId]);
                }

                paths.Add(
                    new BlockingForeignKeyPath(
                        plannedPath.TargetSchema,
                        plannedPath.TargetTable,
                        MapDeleteAction(plannedPath.TriggeringAction),
                        hops,
                        plannedPath.LeafMatchesAllRows,
                        tphFilters
                    )
                );
            }

            contractPlans[entityId] = new EntityForeignKeyPlan(entityId, paths);
        }

        return new ForeignKeyGraph(contractEdges, planned.ChildFirstEntityOrder, contractPlans);
    }

    private static DomainForeignKeyDeleteAction ParseDeleteAction(
        string deleteActionCode,
        string constraintName
    ) =>
        deleteActionCode switch
        {
            "c" => DomainForeignKeyDeleteAction.Cascade,
            "r" => DomainForeignKeyDeleteAction.Restrict,
            "a" => DomainForeignKeyDeleteAction.NoAction,
            "n" => DomainForeignKeyDeleteAction.SetNull,
            "d" => DomainForeignKeyDeleteAction.SetDefault,
            _ => throw new InvalidOperationException(
                $"Unsupported PostgreSQL foreign-key delete action '{deleteActionCode}' on constraint '{constraintName}'."
            ),
        };

    private static ForeignKeyDeleteAction MapDeleteAction(DomainForeignKeyDeleteAction action) =>
        action switch
        {
            DomainForeignKeyDeleteAction.Cascade => ForeignKeyDeleteAction.Cascade,
            DomainForeignKeyDeleteAction.Restrict => ForeignKeyDeleteAction.Restrict,
            DomainForeignKeyDeleteAction.NoAction => ForeignKeyDeleteAction.NoAction,
            DomainForeignKeyDeleteAction.SetNull => ForeignKeyDeleteAction.SetNull,
            DomainForeignKeyDeleteAction.SetDefault => ForeignKeyDeleteAction.SetDefault,
            _ => throw new ArgumentOutOfRangeException(nameof(action), action, null),
        };
}
