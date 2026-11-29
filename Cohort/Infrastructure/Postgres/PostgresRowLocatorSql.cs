using System.Globalization;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Npgsql;

namespace Cohort.Infrastructure.Postgres;

internal sealed record TptAncestorsAndExclusions(
    string AncestorJoinClause,
    string ClassifyLeftJoinClause,
    string LockTargetsList,
    IReadOnlyList<string> ExcludedPredicates,
    string? TenantExpr,
    ColumnMetadata? TenantColumn
);

/// <summary>
/// Shared SQL builder for locating and locking individual retained rows by primary key across
/// Plain, TPH, TPT, TPC, and partitioned mappings, reused by both legal holds and the host-delete
/// guard so row-targeting logic lives in one place below both modules.
/// </summary>
internal static class PostgresRowLocatorSql
{
    internal static string QualifyTable(string schema, string table) =>
        $"{CohortHoldGuardSql.QuoteIdentifier(schema)}.{CohortHoldGuardSql.QuoteIdentifier(table)}";

    internal static string[] BuildQuotedPkColumns(
        IReadOnlyList<ColumnMetadata> primaryKeyColumns,
        string? aliasPrefix
    )
    {
        var quoted = new string[primaryKeyColumns.Count];
        for (var i = 0; i < primaryKeyColumns.Count; i++)
        {
            var col = CohortHoldGuardSql.QuoteIdentifier(primaryKeyColumns[i].ColumnName);
            quoted[i] = aliasPrefix is null ? col : $"{aliasPrefix}.{col}";
        }

        return quoted;
    }

    internal static string BuildTphDiscriminatorPredicate(
        TphFilterMetadata filter,
        string? aliasPrefix
    )
    {
        var quotedDisc = CohortHoldGuardSql.QuoteIdentifier(filter.DiscriminatorColumn.ColumnName);
        var qualifiedDisc = aliasPrefix is null ? quotedDisc : $"{aliasPrefix}.{quotedDisc}";
        var paramNames = new string[filter.IncludedDiscriminatorValues.Count];
        for (var i = 0; i < filter.IncludedDiscriminatorValues.Count; i++)
        {
            paramNames[i] = $"@disc{i.ToString(CultureInfo.InvariantCulture)}";
        }

        return $"{qualifiedDisc} IN ({string.Join(", ", paramNames)})";
    }

    internal static void AddTphDiscriminatorParameters(
        NpgsqlCommand cmd,
        TphFilterMetadata? tphFilter
    )
    {
        if (tphFilter is not { MatchesAllRows: false } filter)
        {
            return;
        }

        for (var i = 0; i < filter.IncludedDiscriminatorValues.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    filter.DiscriminatorColumn,
                    $"disc{i.ToString(CultureInfo.InvariantCulture)}",
                    filter.IncludedDiscriminatorValues[i]
                )
            );
        }
    }

    internal static string BuildTptPkJoin(
        string targetAlias,
        IReadOnlyList<ColumnMetadata> targetPkColumns,
        string[] owningPkExpressions
    )
    {
        var conditions = new string[owningPkExpressions.Length];
        for (var k = 0; k < owningPkExpressions.Length; k++)
        {
            var col = CohortHoldGuardSql.QuoteIdentifier(targetPkColumns[k].ColumnName);
            conditions[k] = $"{targetAlias}.{col} = {owningPkExpressions[k]}";
        }

        return string.Join(" AND ", conditions);
    }

    internal static TptAncestorsAndExclusions BuildTptAncestorsAndExclusions(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string[] quotedPkOnT,
        bool resolveTenant
    )
    {
        var ancestorJoins = new List<string>(hierarchy.AncestorTables.Count);
        var classifyLeftJoins = new List<string>(hierarchy.AncestorTables.Count);
        var lockTargets = new List<string>(1 + hierarchy.AncestorTables.Count) { "t" };

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            var alias = $"a{i.ToString(CultureInfo.InvariantCulture)}";
            lockTargets.Add(alias);

            var joinConditions = BuildTptPkJoin(alias, ancestor.PrimaryKeyColumns, quotedPkOnT);
            var joinClause =
                $"{QualifyTable(ancestor.Schema, ancestor.TableName)} {alias} ON {joinConditions}";
            ancestorJoins.Add($"JOIN {joinClause}");
            classifyLeftJoins.Add($"LEFT JOIN {joinClause}");
        }

        string? tenantExpr = null;
        ColumnMetadata? tenantColumn = null;
        if (resolveTenant)
        {
            string tenantAlias;
            if (hierarchy.TenantTableIndex is { } tenantIdx and >= 0)
            {
                tenantAlias = $"a{tenantIdx.ToString(CultureInfo.InvariantCulture)}";
                tenantColumn = hierarchy.AncestorTables[tenantIdx].TenantColumn
                    ?? entity.TenantColumn;
            }
            else
            {
                tenantAlias = "t";
                tenantColumn = entity.TenantColumn;
            }

            if (tenantColumn is not null)
            {
                tenantExpr =
                    $"{tenantAlias}.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}";
            }
        }

        var excludedPredicates = new List<string>(hierarchy.ExcludedSubtypeTables.Count);
        for (var j = 0; j < hierarchy.ExcludedSubtypeTables.Count; j++)
        {
            var excluded = hierarchy.ExcludedSubtypeTables[j];
            var exAlias = $"ex{j.ToString(CultureInfo.InvariantCulture)}";
            var exConditions = BuildTptPkJoin(exAlias, excluded.PrimaryKeyColumns, quotedPkOnT);

            excludedPredicates.Add(
                $"NOT EXISTS (SELECT 1 FROM {QualifyTable(excluded.Schema, excluded.TableName)} {exAlias} WHERE {exConditions})"
            );
        }

        return new TptAncestorsAndExclusions(
            AncestorJoinClause: string.Join("\n", ancestorJoins),
            ClassifyLeftJoinClause: string.Join("\n", classifyLeftJoins),
            LockTargetsList: string.Join(", ", lockTargets),
            ExcludedPredicates: excludedPredicates,
            TenantExpr: tenantExpr,
            TenantColumn: tenantColumn
        );
    }

    internal static NpgsqlCommand? BuildSingleTableRowLockCommand(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string schema,
        string tableName,
        IReadOnlyList<ColumnMetadata> primaryKeyColumns,
        IReadOnlyList<object> keyValues,
        string selectClause,
        ColumnMetadata? tenantColumn,
        Guid? tenantId,
        bool filterByTenant,
        bool projectTenantColumn,
        TphFilterMetadata? tphFilter
    )
    {
        if (
            tphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return null;
        }

        var qualifiedTable = QualifyTable(schema, tableName);
        var predicates = new List<string>(primaryKeyColumns.Count + 2);

        for (var i = 0; i < primaryKeyColumns.Count; i++)
        {
            var quotedCol = CohortHoldGuardSql.QuoteIdentifier(primaryKeyColumns[i].ColumnName);
            predicates.Add($"t.{quotedCol} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (filterByTenant && tenantColumn is not null && tenantId is not null)
        {
            var quotedTenantCol = CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName);
            predicates.Add($"t.{quotedTenantCol} = @tenantId");
        }

        if (tphFilter is { MatchesAllRows: false } activeFilter)
        {
            predicates.Add(BuildTphDiscriminatorPredicate(activeFilter, aliasPrefix: "t"));
        }

        var fullSelect =
            projectTenantColumn && tenantColumn is not null
                ? $"{selectClause}, t.{CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName)}"
                : selectClause;

        var cmd = new NpgsqlCommand(
            $"""
            SELECT {fullSelect}
            FROM {qualifiedTable} t
            WHERE {string.Join(" AND ", predicates)}
            FOR UPDATE OF t;
            """,
            connection,
            transaction
        );

        for (var i = 0; i < primaryKeyColumns.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    primaryKeyColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    keyValues[i]
                )
            );
        }

        if (filterByTenant && tenantColumn is not null && tenantId is { } boundTenantId)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(tenantColumn, boundTenantId)
            );
        }

        AddTphDiscriminatorParameters(cmd, tphFilter);
        return cmd;
    }

    internal static NpgsqlCommand? BuildTptRowLockCommand(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        RetainedEntityMetadata entity,
        IReadOnlyList<object> keyValues,
        string selectClause,
        Guid? tenantId,
        bool filterByTenant,
        bool projectTenantColumn,
        out ColumnMetadata? resolvedTenantColumn
    )
    {
        if (
            entity.TptHierarchy is not { } hierarchy
            || entity.Schema is null
            || entity.TableName is null
        )
        {
            resolvedTenantColumn = null;
            return null;
        }

        var quotedPkOnT = BuildQuotedPkColumns(entity.PrimaryKeyColumns, aliasPrefix: "t");
        var tpt = BuildTptAncestorsAndExclusions(
            entity,
            hierarchy,
            quotedPkOnT,
            resolveTenant: filterByTenant || projectTenantColumn
        );
        resolvedTenantColumn = tpt.TenantColumn;

        var pkCount = entity.PrimaryKeyColumns.Count;
        var predicates = new List<string>(
            pkCount + (filterByTenant ? 1 : 0) + tpt.ExcludedPredicates.Count
        );

        for (var i = 0; i < pkCount; i++)
        {
            predicates.Add($"{quotedPkOnT[i]} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (
            filterByTenant
            && tpt.TenantExpr is not null
            && tpt.TenantColumn is not null
            && tenantId is not null
        )
        {
            predicates.Add($"{tpt.TenantExpr} = @tenantId");
        }

        predicates.AddRange(tpt.ExcludedPredicates);

        var fullSelect =
            projectTenantColumn && tpt.TenantExpr is not null
                ? $"{selectClause}, {tpt.TenantExpr}"
                : selectClause;
        var joinClause =
            tpt.AncestorJoinClause.Length > 0 ? "\n" + tpt.AncestorJoinClause : string.Empty;
        var qualifiedOwningTable = QualifyTable(entity.Schema, entity.TableName);

        var cmd = new NpgsqlCommand(
            $"""
            SELECT {fullSelect}
            FROM {qualifiedOwningTable} t{joinClause}
            WHERE {string.Join(" AND ", predicates)}
            FOR UPDATE OF {tpt.LockTargetsList};
            """,
            connection,
            transaction
        );

        for (var i = 0; i < pkCount; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    entity.PrimaryKeyColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    keyValues[i]
                )
            );
        }

        if (filterByTenant && tpt.TenantColumn is not null && tenantId is { } boundTenantId)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(tpt.TenantColumn, boundTenantId)
            );
        }

        return cmd;
    }
}
