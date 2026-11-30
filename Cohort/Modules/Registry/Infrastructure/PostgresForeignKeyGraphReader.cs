using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Application;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;

namespace Cohort.Modules.Registry.Infrastructure;

/// <summary>
/// Reads PostgreSQL's live <c>pg_constraint</c> catalog (including partition-root normalization)
/// per run so foreign-key ordering and blocking reflect the actual database schema, including
/// constraints added outside EF Core.
/// </summary>
internal sealed class PostgresForeignKeyGraphReader(ICohortDbContextAccessor dbContextAccessor)
    : IForeignKeyGraphReader
{
    internal const string TableRootsCteSql = """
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
        """;

    private static readonly string _readForeignKeysSql = $"""
        {TableRootsCteSql}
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
            con.confdeltype::text AS delete_action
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

    public async Task<IReadOnlyList<ForeignKeyEdge>> ReadEdgesAsync(
        CancellationToken cancellationToken = default
    )
    {
        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var currentTransaction =
            dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

        return await ReadEdgesAsync(lease.Connection, currentTransaction, cancellationToken)
            .ConfigureAwait(false);
    }

    internal static async Task<IReadOnlyList<ForeignKeyEdge>> ReadEdgesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken = default
    )
    {
        var edges = new List<ForeignKeyEdge>();

        await using var cmd = new NpgsqlCommand(_readForeignKeysSql, connection, transaction);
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

            edges.Add(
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
                    ParseDeleteAction(deleteActionCode, constraintName)
                )
            );
        }

        return edges;
    }

    public async Task<ForeignKeyGraph> ReadAsync(
        IRetentionRegistry registry,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(registry);

        var edges = await ReadEdgesAsync(cancellationToken).ConfigureAwait(false);
        return ForeignKeyGraphPlanner.Build(registry.Entities, edges);
    }

    private static ForeignKeyDeleteAction ParseDeleteAction(
        string deleteActionCode,
        string constraintName
    ) =>
        deleteActionCode switch
        {
            "c" => ForeignKeyDeleteAction.Cascade,
            "r" => ForeignKeyDeleteAction.Restrict,
            "a" => ForeignKeyDeleteAction.NoAction,
            "n" => ForeignKeyDeleteAction.SetNull,
            "d" => ForeignKeyDeleteAction.SetDefault,
            _ => throw new InvalidOperationException(
                $"Unsupported PostgreSQL foreign-key delete action '{deleteActionCode}' on constraint '{constraintName}'."
            ),
        };
}
