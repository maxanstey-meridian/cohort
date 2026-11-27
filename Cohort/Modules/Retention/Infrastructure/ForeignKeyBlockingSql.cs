using System.Globalization;
using System.Text;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Npgsql;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed record BlockingSqlClause(
    string PredicateSql,
    IReadOnlyList<NpgsqlParameter> Parameters
);

internal static class ForeignKeyBlockingSql
{
    internal static BlockingSqlClause BuildPredicate(
        IReadOnlyList<BlockingForeignKeyPath> paths,
        Func<string, string, string?> resolveParentAlias,
        Func<string, string, string?>? resolveGuardColumn = null
    )
    {
        ArgumentNullException.ThrowIfNull(paths);
        ArgumentNullException.ThrowIfNull(resolveParentAlias);

        if (paths.Count == 0)
        {
            return new BlockingSqlClause("FALSE", []);
        }

        var predicates = new List<string>(paths.Count);
        var parameters = new List<NpgsqlParameter>();
        var discParamIndex = 0;

        for (var pathIdx = 0; pathIdx < paths.Count; pathIdx++)
        {
            var path = paths[pathIdx];
            if (path.Hops.Count == 0)
            {
                continue;
            }

            List<TphFilterMetadata>? nonEmptyLeafFilters = null;
            if (!path.LeafMatchesAllRows)
            {
                nonEmptyLeafFilters = new List<TphFilterMetadata>(
                    path.LeafRetainedTphFilters.Count
                );
                for (var f = 0; f < path.LeafRetainedTphFilters.Count; f++)
                {
                    var filter = path.LeafRetainedTphFilters[f];
                    if (filter.IncludedDiscriminatorValues.Count > 0)
                    {
                        nonEmptyLeafFilters.Add(filter);
                    }
                }

                // Never emit invalid SQL IN () for an abstract TPH owner with zero discriminators.
                if (nonEmptyLeafFilters.Count == 0)
                {
                    continue;
                }
            }

            var parentAlias = resolveParentAlias(path.TargetSchema, path.TargetTable);
            if (parentAlias is null)
            {
                continue;
            }

            var pathId = pathIdx.ToString(CultureInfo.InvariantCulture);
            var hop0 = path.Hops[0];
            var hop0Alias = $"fk_p{pathId}_h0";

            var fromBuilder = new StringBuilder();
            fromBuilder.Append(QualifyTable(hop0.ChildSchema, hop0.ChildTable));
            fromBuilder.Append(' ');
            fromBuilder.Append(hop0Alias);

            for (var h = 1; h < path.Hops.Count; h++)
            {
                var hop = path.Hops[h];
                var prevHop = path.Hops[h - 1];
                var hopAlias = $"fk_p{pathId}_h{h.ToString(CultureInfo.InvariantCulture)}";
                var prevAlias = $"fk_p{pathId}_h{(h - 1).ToString(CultureInfo.InvariantCulture)}";

                fromBuilder.Append(" JOIN ");
                fromBuilder.Append(QualifyTable(hop.ChildSchema, hop.ChildTable));
                fromBuilder.Append(' ');
                fromBuilder.Append(hopAlias);
                fromBuilder.Append(" ON ");
                AppendColumnJoin(
                    fromBuilder,
                    hopAlias,
                    hop.ChildColumns,
                    prevAlias,
                    hop.ParentColumns
                );

                if (
                    !SchemaTableComparer.Equals(
                        hop.ParentSchema,
                        hop.ParentTable,
                        prevHop.ChildSchema,
                        prevHop.ChildTable
                    )
                )
                {
                    AppendPartitionSubtreeFilter(
                        fromBuilder,
                        prevAlias,
                        hop.ParentSchema,
                        hop.ParentTable
                    );
                }

                if (hop.IsSelfReference)
                {
                    fromBuilder.Append(" AND (");
                    fromBuilder.Append(hopAlias);
                    fromBuilder.Append(".tableoid, ");
                    fromBuilder.Append(hopAlias);
                    fromBuilder.Append(".ctid) <> (");
                    fromBuilder.Append(prevAlias);
                    fromBuilder.Append(".tableoid, ");
                    fromBuilder.Append(prevAlias);
                    fromBuilder.Append(".ctid)");
                }
            }

            var whereBuilder = new StringBuilder();
            AppendColumnJoin(
                whereBuilder,
                hop0Alias,
                hop0.ChildColumns,
                parentAlias,
                hop0.ParentColumns
            );

            if (
                !SchemaTableComparer.Equals(
                    hop0.ParentSchema,
                    hop0.ParentTable,
                    path.TargetSchema,
                    path.TargetTable
                )
            )
            {
                AppendPartitionSubtreeFilter(
                    whereBuilder,
                    parentAlias,
                    hop0.ParentSchema,
                    hop0.ParentTable
                );
            }

            if (hop0.IsSelfReference)
            {
                whereBuilder.Append(" AND (");
                whereBuilder.Append(hop0Alias);
                whereBuilder.Append(".tableoid, ");
                whereBuilder.Append(hop0Alias);
                whereBuilder.Append(".ctid) <> (");
                whereBuilder.Append(parentAlias);
                whereBuilder.Append(".tableoid, ");
                whereBuilder.Append(parentAlias);
                whereBuilder.Append(".ctid)");
            }

            if (nonEmptyLeafFilters is not null)
            {
                var leafAlias =
                    $"fk_p{pathId}_h{(path.Hops.Count - 1).ToString(CultureInfo.InvariantCulture)}";
                whereBuilder.Append(" AND (");
                for (var f = 0; f < nonEmptyLeafFilters.Count; f++)
                {
                    if (f > 0)
                    {
                        whereBuilder.Append(" OR ");
                    }

                    var filter = nonEmptyLeafFilters[f];
                    var quotedDisc = CohortHoldGuardSql.QuoteIdentifier(
                        filter.DiscriminatorColumn.ColumnName
                    );
                    whereBuilder.Append(leafAlias);
                    whereBuilder.Append('.');
                    whereBuilder.Append(quotedDisc);
                    whereBuilder.Append(" IN (");

                    for (var v = 0; v < filter.IncludedDiscriminatorValues.Count; v++)
                    {
                        if (v > 0)
                        {
                            whereBuilder.Append(", ");
                        }

                        var paramName =
                            $"fk_disc_{discParamIndex.ToString(CultureInfo.InvariantCulture)}";
                        discParamIndex++;
                        parameters.Add(
                            PostgresParameterBinder.CreateTypedParameter(
                                filter.DiscriminatorColumn,
                                paramName,
                                filter.IncludedDiscriminatorValues[v]
                            )
                        );
                        whereBuilder.Append('@');
                        whereBuilder.Append(paramName);
                    }

                    whereBuilder.Append(')');
                }

                whereBuilder.Append(')');
            }

            var existsSql = $"EXISTS (SELECT 1 FROM {fromBuilder} WHERE {whereBuilder})";
            var guardColExpr = resolveGuardColumn?.Invoke(path.TargetSchema, path.TargetTable);
            predicates.Add(
                guardColExpr is not null
                    ? $"({guardColExpr} IS NOT NULL AND {existsSql})"
                    : existsSql
            );
        }

        return predicates.Count == 0
            ? new BlockingSqlClause("FALSE", [])
            : new BlockingSqlClause(string.Join(" OR ", predicates), parameters);
    }

    internal static IReadOnlyList<string> BuildIntermediateLockStatements(
        IReadOnlyList<BlockingForeignKeyPath> paths,
        string qualifiedParentTable,
        string lockedTableOidsParam,
        string lockedCtidsParam
    ) =>
        BuildIntermediateLockStatements(
            paths,
            qualifiedParentTable,
            lockedTableOidsParam,
            lockedCtidsParam,
            static (_, _) => ("p", string.Empty)
        );

    internal static IReadOnlyList<string> BuildIntermediateLockStatements(
        IReadOnlyList<BlockingForeignKeyPath> paths,
        string qualifiedOwningTable,
        string lockedTableOidsParam,
        string lockedCtidsParam,
        Func<string, string, (string TargetAlias, string TargetJoinClause)?> resolveTargetJoin
    )
    {
        ArgumentNullException.ThrowIfNull(paths);
        ArgumentException.ThrowIfNullOrWhiteSpace(qualifiedOwningTable);
        ArgumentException.ThrowIfNullOrWhiteSpace(lockedTableOidsParam);
        ArgumentException.ThrowIfNullOrWhiteSpace(lockedCtidsParam);
        ArgumentNullException.ThrowIfNull(resolveTargetJoin);

        var statements = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);

        for (var pathIdx = 0; pathIdx < paths.Count; pathIdx++)
        {
            var path = paths[pathIdx];
            if (path.Hops.Count <= 1 || !HasActiveLeaf(path))
            {
                continue;
            }

            var targetBinding = resolveTargetJoin(path.TargetSchema, path.TargetTable);
            if (targetBinding is not { } binding)
            {
                continue;
            }

            for (var depth = 0; depth < path.Hops.Count - 1; depth++)
            {
                var sql = new StringBuilder();
                sql.Append("SELECT 1 FROM unnest(@");
                sql.Append(lockedTableOidsParam);
                sql.Append(", @");
                sql.Append(lockedCtidsParam);
                sql.Append(") AS u(row_tableoid, row_ctid) JOIN ");
                sql.Append(qualifiedOwningTable);
                sql.Append(" p ON p.tableoid = u.row_tableoid::oid AND p.ctid = u.row_ctid::tid");

                if (!string.IsNullOrEmpty(binding.TargetJoinClause))
                {
                    sql.Append(' ');
                    sql.Append(binding.TargetJoinClause);
                }

                for (var h = 0; h <= depth; h++)
                {
                    var hop = path.Hops[h];
                    var hopAlias = $"h{h.ToString(CultureInfo.InvariantCulture)}";
                    var prevAlias =
                        h == 0
                            ? binding.TargetAlias
                            : $"h{(h - 1).ToString(CultureInfo.InvariantCulture)}";

                    sql.Append(" JOIN ");
                    sql.Append(QualifyTable(hop.ChildSchema, hop.ChildTable));
                    sql.Append(' ');
                    sql.Append(hopAlias);
                    sql.Append(" ON ");
                    AppendColumnJoin(sql, hopAlias, hop.ChildColumns, prevAlias, hop.ParentColumns);

                    var expectedParentSchema =
                        h == 0 ? path.TargetSchema : path.Hops[h - 1].ChildSchema;
                    var expectedParentTable =
                        h == 0 ? path.TargetTable : path.Hops[h - 1].ChildTable;
                    if (
                        !SchemaTableComparer.Equals(
                            hop.ParentSchema,
                            hop.ParentTable,
                            expectedParentSchema,
                            expectedParentTable
                        )
                    )
                    {
                        AppendPartitionSubtreeFilter(
                            sql,
                            prevAlias,
                            hop.ParentSchema,
                            hop.ParentTable
                        );
                    }

                    if (hop.IsSelfReference)
                    {
                        sql.Append(" AND (");
                        sql.Append(hopAlias);
                        sql.Append(".tableoid, ");
                        sql.Append(hopAlias);
                        sql.Append(".ctid) <> (");
                        sql.Append(prevAlias);
                        sql.Append(".tableoid, ");
                        sql.Append(prevAlias);
                        sql.Append(".ctid)");
                    }
                }

                var depthText = depth.ToString(CultureInfo.InvariantCulture);
                sql.Append(" ORDER BY h");
                sql.Append(depthText);
                sql.Append(".tableoid, h");
                sql.Append(depthText);
                sql.Append(".ctid FOR UPDATE OF h");
                sql.Append(depthText);
                sql.Append(';');

                var statement = sql.ToString();
                if (seen.Add(statement))
                {
                    statements.Add(statement);
                }
            }
        }

        return statements;
    }

    private static bool HasActiveLeaf(BlockingForeignKeyPath path)
    {
        if (path.LeafMatchesAllRows)
        {
            return true;
        }

        for (var i = 0; i < path.LeafRetainedTphFilters.Count; i++)
        {
            if (path.LeafRetainedTphFilters[i].IncludedDiscriminatorValues.Count > 0)
            {
                return true;
            }
        }

        return false;
    }

    internal static void AppendColumnJoin(
        StringBuilder builder,
        string childAlias,
        IReadOnlyList<string> childColumns,
        string parentAlias,
        IReadOnlyList<string> parentColumns
    )
    {
        for (var c = 0; c < childColumns.Count; c++)
        {
            if (c > 0)
            {
                builder.Append(" AND ");
            }

            builder.Append(childAlias);
            builder.Append('.');
            builder.Append(CohortHoldGuardSql.QuoteIdentifier(childColumns[c]));
            builder.Append(" = ");
            builder.Append(parentAlias);
            builder.Append('.');
            builder.Append(CohortHoldGuardSql.QuoteIdentifier(parentColumns[c]));
        }
    }

    internal static void AppendPartitionSubtreeFilter(
        StringBuilder builder,
        string targetAlias,
        string targetSchema,
        string targetTable
    )
    {
        var escapedRegclass = QualifyTable(targetSchema, targetTable)
            .Replace("'", "''", StringComparison.Ordinal);
        builder.Append(" AND ");
        builder.Append(targetAlias);
        builder.Append(".tableoid IN (WITH RECURSIVE __cohort_part_tree(oid) AS (SELECT '");
        builder.Append(escapedRegclass);
        builder.Append(
            "'::regclass::oid UNION ALL SELECT inh.inhrelid FROM pg_catalog.pg_inherits inh JOIN __cohort_part_tree pt ON inh.inhparent = pt.oid) SELECT oid FROM __cohort_part_tree)"
        );
    }

    private static string QualifyTable(string schema, string table) =>
        $"{CohortHoldGuardSql.QuoteIdentifier(schema)}.{CohortHoldGuardSql.QuoteIdentifier(table)}";
}
