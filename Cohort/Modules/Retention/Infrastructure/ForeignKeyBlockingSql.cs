using System.Globalization;
using System.Text;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Npgsql;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed record BlockingSqlClause(
    string PredicateSql,
    IReadOnlyList<NpgsqlParameter> Parameters
);

/// <summary>
/// Generates <c>EXISTS</c> blocking predicates and intermediate-node sets for <c>Purge</c> sweeps
/// so parent rows referenced by surviving children across <c>CASCADE</c>, <c>RESTRICT</c>, and
/// <c>NO ACTION</c> foreign keys (including self-references and cyclic intermediate chains) are
/// blocked rather than causing FK errors or wiping retained children.
/// </summary>
internal static class ForeignKeyBlockingSql
{
    internal static List<BlockingForeignKeyGraph> FilterBlockingGraphsForTarget(
        IReadOnlyList<BlockingForeignKeyGraph> graphs,
        PhysicalTableTarget target
    )
    {
        ArgumentNullException.ThrowIfNull(graphs);
        ArgumentNullException.ThrowIfNull(target);

        var filtered = new List<BlockingForeignKeyGraph>(graphs.Count);
        for (var i = 0; i < graphs.Count; i++)
        {
            var graph = graphs[i];
            if (
                string.Equals(graph.TargetSchema, target.Schema, StringComparison.Ordinal)
                && string.Equals(graph.TargetTable, target.TableName, StringComparison.Ordinal)
            )
            {
                filtered.Add(graph);
            }
        }

        return filtered;
    }

    internal static BlockingSqlClause BuildPredicate(
        IReadOnlyList<BlockingForeignKeyGraph> graphs,
        Func<string, string, string?> resolveParentAlias,
        Func<string, string, string?>? resolveGuardColumn = null
    )
    {
        if (graphs.Count == 0)
        {
            return new BlockingSqlClause("FALSE", []);
        }

        var predicates = new List<string>(graphs.Count);
        var parameters = new List<NpgsqlParameter>();
        var discParamIndex = 0;

        for (var graphIdx = 0; graphIdx < graphs.Count; graphIdx++)
        {
            var graph = graphs[graphIdx];
            var parentAlias = resolveParentAlias(graph.TargetSchema, graph.TargetTable);
            if (parentAlias is null)
            {
                continue;
            }

            var guardColExpr = resolveGuardColumn?.Invoke(graph.TargetSchema, graph.TargetTable);
            var graphId = graphIdx.ToString(CultureInfo.InvariantCulture);

            if (!graph.HasCascadeIntermediates)
            {
                AppendDirectPredicates(
                    graph,
                    graphId,
                    parentAlias,
                    guardColExpr,
                    predicates,
                    parameters,
                    ref discParamIndex
                );
                continue;
            }

            var recursiveExists = BuildRecursiveGraphPredicate(
                graph,
                graphId,
                parentAlias,
                parameters,
                ref discParamIndex
            );
            if (recursiveExists is null)
            {
                continue;
            }

            predicates.Add(
                guardColExpr is not null
                    ? $"({guardColExpr} IS NOT NULL AND {recursiveExists})"
                    : recursiveExists
            );
        }

        return predicates.Count == 0
            ? new BlockingSqlClause("FALSE", [])
            : new BlockingSqlClause(string.Join(" OR ", predicates), parameters);
    }

    internal static HashSet<int> CollectIntermediateNodeIds(BlockingForeignKeyGraph graph)
    {
        ArgumentNullException.ThrowIfNull(graph);

        var intermediateNodeIds = new HashSet<int>();
        for (var i = 0; i < graph.CascadeEdges.Count; i++)
        {
            var fromNodeId = graph.CascadeEdges[i].FromNodeId;
            if (fromNodeId != graph.TargetNodeId)
            {
                intermediateNodeIds.Add(fromNodeId);
            }
        }

        for (var i = 0; i < graph.RestrictTerminals.Count; i++)
        {
            var fromNodeId = graph.RestrictTerminals[i].FromNodeId;
            if (fromNodeId != graph.TargetNodeId)
            {
                intermediateNodeIds.Add(fromNodeId);
            }
        }

        if (graph.IsTargetCascadeIntermediate())
        {
            intermediateNodeIds.Add(graph.TargetNodeId);
        }

        return intermediateNodeIds;
    }

    private static void AppendDirectPredicates(
        BlockingForeignKeyGraph graph,
        string graphId,
        string parentAlias,
        string? guardColExpr,
        List<string> predicates,
        List<NpgsqlParameter> parameters,
        ref int discParamIndex
    )
    {
        for (var rIdx = 0; rIdx < graph.RestrictTerminals.Count; rIdx++)
        {
            var restrict = graph.RestrictTerminals[rIdx];
            var hop = restrict.Hop;
            var childAlias = $"fk_g{graphId}_r{rIdx.ToString(CultureInfo.InvariantCulture)}";

            var whereBuilder = new StringBuilder();
            AppendHopCondition(
                whereBuilder,
                hop,
                childAlias,
                parentAlias,
                graph.TargetSchema,
                graph.TargetTable
            );

            var existsSql =
                $"EXISTS (SELECT 1 FROM {PostgresBatchSweepEngine.QualifyTable(hop.ChildSchema, hop.ChildTable)} {childAlias} WHERE {whereBuilder})";
            predicates.Add(
                guardColExpr is not null
                    ? $"({guardColExpr} IS NOT NULL AND {existsSql})"
                    : existsSql
            );
        }

        if (graph.CascadeEdges.Count == 0 || graph.RetainedTerminals.Count == 0)
        {
            return;
        }

        var retainedByNodeId = new Dictionary<int, BlockingRetainedNode>(
            graph.RetainedTerminals.Count
        );
        for (var t = 0; t < graph.RetainedTerminals.Count; t++)
        {
            var terminal = graph.RetainedTerminals[t];
            retainedByNodeId[terminal.NodeId] = terminal;
        }

        for (var cIdx = 0; cIdx < graph.CascadeEdges.Count; cIdx++)
        {
            var edge = graph.CascadeEdges[cIdx];
            if (!retainedByNodeId.TryGetValue(edge.ToNodeId, out var terminal))
            {
                continue;
            }

            List<TphFilterMetadata>? nonEmptyLeafFilters = null;
            if (!terminal.MatchesAllRows)
            {
                nonEmptyLeafFilters = CollectNonEmptyTphFilters(terminal.RetainedTphFilters);
                if (nonEmptyLeafFilters.Count == 0)
                {
                    continue;
                }
            }

            var hop = edge.Hop;
            var childAlias = $"fk_g{graphId}_c{cIdx.ToString(CultureInfo.InvariantCulture)}";

            var whereBuilder = new StringBuilder();
            AppendHopCondition(
                whereBuilder,
                hop,
                childAlias,
                parentAlias,
                graph.TargetSchema,
                graph.TargetTable
            );

            if (nonEmptyLeafFilters is not null)
            {
                whereBuilder.Append(" AND (");
                AppendTphFiltersPredicate(
                    whereBuilder,
                    childAlias,
                    nonEmptyLeafFilters,
                    parameters,
                    ref discParamIndex
                );
                whereBuilder.Append(')');
            }

            var existsSql =
                $"EXISTS (SELECT 1 FROM {PostgresBatchSweepEngine.QualifyTable(hop.ChildSchema, hop.ChildTable)} {childAlias} WHERE {whereBuilder})";
            predicates.Add(
                guardColExpr is not null
                    ? $"({guardColExpr} IS NOT NULL AND {existsSql})"
                    : existsSql
            );
        }
    }

    private static string? BuildRecursiveGraphPredicate(
        BlockingForeignKeyGraph graph,
        string graphId,
        string parentAlias,
        List<NpgsqlParameter> parameters,
        ref int discParamIndex
    )
    {
        if (graph.CascadeEdges.Count == 0)
        {
            return null;
        }

        var terminalChecks = new List<string>(
            graph.RetainedTerminals.Count + graph.RestrictTerminals.Count
        );

        for (var tIdx = 0; tIdx < graph.RetainedTerminals.Count; tIdx++)
        {
            var terminal = graph.RetainedTerminals[tIdx];
            var nodeIdText = terminal.NodeId.ToString(CultureInfo.InvariantCulture);
            var selfExclude =
                terminal.NodeId == graph.TargetNodeId
                    ? $" AND (cw.row_tableoid, cw.row_ctid) <> ({parentAlias}.tableoid, {parentAlias}.ctid)"
                    : string.Empty;

            if (terminal.MatchesAllRows)
            {
                terminalChecks.Add($"(NOT cw.is_seed AND cw.node_id = {nodeIdText}{selfExclude})");
                continue;
            }

            var nonEmptyFilters = CollectNonEmptyTphFilters(terminal.RetainedTphFilters);
            if (nonEmptyFilters.Count == 0)
            {
                continue;
            }

            var (nodeSchema, nodeTable) = graph.Nodes[terminal.NodeId];
            var leafAlias = $"fk_g{graphId}_t{tIdx.ToString(CultureInfo.InvariantCulture)}";
            var filterSql = new StringBuilder();
            AppendTphFiltersPredicate(
                filterSql,
                leafAlias,
                nonEmptyFilters,
                parameters,
                ref discParamIndex
            );

            terminalChecks.Add(
                $"(NOT cw.is_seed AND cw.node_id = {nodeIdText}{selfExclude} AND EXISTS (SELECT 1 FROM {PostgresBatchSweepEngine.QualifyTable(nodeSchema, nodeTable)} {leafAlias} WHERE {leafAlias}.tableoid = cw.row_tableoid AND {leafAlias}.ctid = cw.row_ctid AND ({filterSql})))"
            );
        }

        for (var rIdx = 0; rIdx < graph.RestrictTerminals.Count; rIdx++)
        {
            var restrict = graph.RestrictTerminals[rIdx];
            var nodeIdText = restrict.FromNodeId.ToString(CultureInfo.InvariantCulture);
            var (fromSchema, fromTable) = graph.Nodes[restrict.FromNodeId];
            var rIdText = rIdx.ToString(CultureInfo.InvariantCulture);
            var fromAlias = $"fk_g{graphId}_rf{rIdText}";
            var childAlias = $"fk_g{graphId}_rc{rIdText}";

            var fromBuilder = new StringBuilder();
            fromBuilder.Append(PostgresBatchSweepEngine.QualifyTable(fromSchema, fromTable));
            fromBuilder.Append(' ');
            fromBuilder.Append(fromAlias);
            AppendHopJoin(
                fromBuilder,
                restrict.Hop,
                childAlias,
                fromAlias,
                fromSchema,
                fromTable,
                excludeSelfTuple: true
            );

            terminalChecks.Add(
                $"(cw.node_id = {nodeIdText} AND EXISTS (SELECT 1 FROM {fromBuilder} WHERE {fromAlias}.tableoid = cw.row_tableoid AND {fromAlias}.ctid = cw.row_ctid))"
            );
        }

        if (terminalChecks.Count == 0)
        {
            return null;
        }

        var seedSql =
            $"SELECT {graph.TargetNodeId.ToString(CultureInfo.InvariantCulture)}, {parentAlias}.tableoid, {parentAlias}.ctid, TRUE";
        var cteSql = PostgresCascadeWalkSql.BuildCascadeWalkCte(
            seedSql,
            graph.Nodes,
            graph.CascadeEdges
        );
        return $"EXISTS ({cteSql} SELECT 1 FROM cascade_walk cw WHERE {string.Join(" OR ", terminalChecks)})";
    }

    private static List<TphFilterMetadata> CollectNonEmptyTphFilters(
        IReadOnlyList<TphFilterMetadata> filters
    )
    {
        var nonEmpty = new List<TphFilterMetadata>(filters.Count);
        for (var i = 0; i < filters.Count; i++)
        {
            var filter = filters[i];
            if (filter.IncludedDiscriminatorValues.Count > 0)
            {
                nonEmpty.Add(filter);
            }
        }

        return nonEmpty;
    }

    private static void AppendTphFiltersPredicate(
        StringBuilder builder,
        string tableAlias,
        List<TphFilterMetadata> nonEmptyFilters,
        List<NpgsqlParameter> parameters,
        ref int discParamIndex
    )
    {
        for (var f = 0; f < nonEmptyFilters.Count; f++)
        {
            if (f > 0)
            {
                builder.Append(" OR ");
            }

            var filter = nonEmptyFilters[f];
            var quotedDisc = CohortHoldGuardSql.QuoteIdentifier(
                filter.DiscriminatorColumn.ColumnName
            );
            builder.Append(tableAlias);
            builder.Append('.');
            builder.Append(quotedDisc);
            builder.Append(" IN (");

            for (var v = 0; v < filter.IncludedDiscriminatorValues.Count; v++)
            {
                if (v > 0)
                {
                    builder.Append(", ");
                }

                var paramName = $"fk_disc_{discParamIndex.ToString(CultureInfo.InvariantCulture)}";
                discParamIndex++;
                parameters.Add(
                    PostgresParameterBinder.CreateTypedParameter(
                        filter.DiscriminatorColumn,
                        paramName,
                        filter.IncludedDiscriminatorValues[v]
                    )
                );
                builder.Append('@');
                builder.Append(paramName);
            }

            builder.Append(')');
        }
    }

    internal static void AppendHopJoin(
        StringBuilder builder,
        CascadePathHop hop,
        string childAlias,
        string parentAlias,
        string expectedParentSchema,
        string expectedParentTable,
        bool excludeSelfTuple = true
    )
    {
        builder.Append(" JOIN ");
        builder.Append(PostgresBatchSweepEngine.QualifyTable(hop.ChildSchema, hop.ChildTable));
        builder.Append(' ');
        builder.Append(childAlias);
        builder.Append(" ON ");
        AppendHopCondition(
            builder,
            hop,
            childAlias,
            parentAlias,
            expectedParentSchema,
            expectedParentTable,
            excludeSelfTuple
        );
    }

    internal static void AppendHopCondition(
        StringBuilder builder,
        CascadePathHop hop,
        string childAlias,
        string parentAlias,
        string expectedParentSchema,
        string expectedParentTable,
        bool excludeSelfTuple = true
    )
    {
        AppendColumnJoin(builder, childAlias, hop.ChildColumns, parentAlias, hop.ParentColumns);

        if ((hop.ParentSchema, hop.ParentTable) != (expectedParentSchema, expectedParentTable))
        {
            AppendPartitionSubtreeFilter(builder, parentAlias, hop.ParentSchema, hop.ParentTable);
        }

        if (excludeSelfTuple && hop.IsSelfReference)
        {
            builder.Append(" AND (");
            builder.Append(childAlias);
            builder.Append(".tableoid, ");
            builder.Append(childAlias);
            builder.Append(".ctid) <> (");
            builder.Append(parentAlias);
            builder.Append(".tableoid, ");
            builder.Append(parentAlias);
            builder.Append(".ctid)");
        }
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
        var escapedRegclass = PostgresBatchSweepEngine
            .QualifyTable(targetSchema, targetTable)
            .Replace("'", "''", StringComparison.Ordinal);
        builder.Append(" AND ");
        builder.Append(targetAlias);
        builder.Append(".tableoid IN (WITH RECURSIVE __cohort_part_tree(oid) AS (SELECT '");
        builder.Append(escapedRegclass);
        builder.Append(
            "'::regclass::oid UNION ALL SELECT inh.inhrelid FROM pg_catalog.pg_inherits inh JOIN __cohort_part_tree pt ON inh.inhparent = pt.oid) SELECT oid FROM __cohort_part_tree)"
        );
    }
}
