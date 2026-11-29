using System.Globalization;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Infrastructure;

internal enum TptTableRole
{
    Owning = 0,
    Ancestor = 1,
    OwnedDescendant = 2,
}

internal sealed record TptSqlPlan(
    string QualifiedOwningTable,
    string[] QuotedPkOnT,
    string PkColsList,
    string OwningPkOnTList,
    string PkJoinWithWin,
    string OrderAscOnT,
    string OrderDesc,
    string LastRowColsList,
    string AncestorJoinClause,
    string ClassifyLeftJoinClause,
    string LockTargetsList,
    string AnchorExpr,
    ColumnMetadata AnchorColumn,
    string? TenantExpr,
    ColumnMetadata? TenantColumn,
    string? MarkerAlias,
    ColumnMetadata? MarkerColumn,
    IReadOnlyList<string> ExcludedPredicates
)
{
    public string? MarkerExpr =>
        MarkerAlias is not null && MarkerColumn is not null
            ? $"{MarkerAlias}.{CohortHoldGuardSql.QuoteIdentifier(MarkerColumn.ColumnName)}"
            : null;
}

/// <summary>
/// Builds table-per-type (TPT) join plans, table alias maps, and subtype-exclusion predicates
/// across base, ancestor, and owned descendant tables for sweeps, erasure, and host deletes.
/// </summary>
internal static class TptSqlPlanBuilder
{
    internal static TptSqlPlan BuildTptSqlPlan(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        bool isTenanted,
        string? markerPropertyName = null
    )
    {
        var qualifiedOwningTable = PostgresRowLocatorSql.QualifyTable(
            entity.Schema!,
            entity.TableName!
        );
        var pkColumns = entity.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;

        var quotedPkCols = new string[pkCount];
        var quotedPkOnT = new string[pkCount];
        var pkJoinWithWinParts = new string[pkCount];
        var orderAscOnTParts = new string[pkCount];
        var orderDescParts = new string[pkCount];
        var lastRowSelectCols = new string[pkCount];

        for (var i = 0; i < pkCount; i++)
        {
            var q = CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName);
            quotedPkCols[i] = q;
            quotedPkOnT[i] = $"t.{q}";
            pkJoinWithWinParts[i] = $"t.{q} = w.{q}";
            orderAscOnTParts[i] = $"t.{q} ASC";
            orderDescParts[i] = $"{q} DESC";
            lastRowSelectCols[i] = $"lr.{q}";
        }

        var tpt = PostgresRowLocatorSql.BuildTptAncestorsAndExclusions(
            entity,
            hierarchy,
            quotedPkOnT,
            resolveTenant: isTenanted
        );

        string anchorAlias;
        ColumnMetadata anchorColumn;
        if (hierarchy.AnchorTableIndex >= 0)
        {
            anchorAlias = $"a{hierarchy.AnchorTableIndex.ToString(CultureInfo.InvariantCulture)}";
            anchorColumn = hierarchy.AncestorTables[hierarchy.AnchorTableIndex].AnchorColumn
                ?? entity.AnchorColumn;
        }
        else
        {
            anchorAlias = "t";
            anchorColumn = entity.AnchorColumn;
        }

        var anchorExpr =
            $"{anchorAlias}.{CohortHoldGuardSql.QuoteIdentifier(anchorColumn.ColumnName)}";

        string? markerAlias = null;
        ColumnMetadata? markerColumn = null;
        if (markerPropertyName is not null)
        {
            if (!entity.MappedProperties.TryGetValue(markerPropertyName, out var markerProp))
            {
                throw new InvalidOperationException(
                    $"Property '{markerPropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                );
            }

            var markerSchema = markerProp.TableSchema ?? entity.Schema!;
            var markerTable = markerProp.TableName ?? entity.TableName!;
            markerAlias = ResolveTptTableAlias(entity, hierarchy, markerSchema, markerTable);
            markerColumn = markerProp.Column;
        }

        return new TptSqlPlan(
            QualifiedOwningTable: qualifiedOwningTable,
            QuotedPkOnT: quotedPkOnT,
            PkColsList: string.Join(", ", quotedPkCols),
            OwningPkOnTList: string.Join(", ", quotedPkOnT),
            PkJoinWithWin: string.Join(" AND ", pkJoinWithWinParts),
            OrderAscOnT: string.Join(", ", orderAscOnTParts),
            OrderDesc: string.Join(", ", orderDescParts),
            LastRowColsList: string.Join(", ", lastRowSelectCols),
            AncestorJoinClause: tpt.AncestorJoinClause,
            ClassifyLeftJoinClause: tpt.ClassifyLeftJoinClause,
            LockTargetsList: tpt.LockTargetsList,
            AnchorExpr: anchorExpr,
            AnchorColumn: anchorColumn,
            TenantExpr: tpt.TenantExpr,
            TenantColumn: tpt.TenantColumn,
            MarkerAlias: markerAlias,
            MarkerColumn: markerColumn,
            ExcludedPredicates: tpt.ExcludedPredicates
        );
    }

    internal static bool TryResolveTptTable(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string? schema,
        string? tableName,
        out TptTableRole role,
        out int index,
        out string alias
    )
    {
        if (
            string.Equals(schema, entity.Schema, StringComparison.Ordinal)
            && string.Equals(tableName, entity.TableName, StringComparison.Ordinal)
        )
        {
            role = TptTableRole.Owning;
            index = -1;
            alias = "t";
            return true;
        }

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            if (
                string.Equals(schema, ancestor.Schema, StringComparison.Ordinal)
                && string.Equals(tableName, ancestor.TableName, StringComparison.Ordinal)
            )
            {
                role = TptTableRole.Ancestor;
                index = i;
                alias = $"a{i.ToString(CultureInfo.InvariantCulture)}";
                return true;
            }
        }

        for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
        {
            var descendant = hierarchy.OwnedDescendantTables[j];
            if (
                string.Equals(schema, descendant.Schema, StringComparison.Ordinal)
                && string.Equals(tableName, descendant.TableName, StringComparison.Ordinal)
            )
            {
                role = TptTableRole.OwnedDescendant;
                index = j;
                alias = $"d{j.ToString(CultureInfo.InvariantCulture)}";
                return true;
            }
        }

        role = default;
        index = -1;
        alias = string.Empty;
        return false;
    }

    internal static string ResolveTptTableAlias(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string? schema,
        string? tableName
    )
    {
        if (
            TryResolveTptTable(
                entity,
                hierarchy,
                schema,
                tableName,
                out var role,
                out _,
                out var alias
            ) && role is TptTableRole.Owning or TptTableRole.Ancestor
        )
        {
            return alias;
        }

        throw new InvalidOperationException(
            $"Table '{schema}.{tableName}' is not part of the TPT owning or ancestor tables for '{entity.EntityType.Name}'."
        );
    }

    internal static string ResolveTptSubjectTableAlias(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string? schema,
        string? tableName,
        out int? ownedDescendantIndex
    )
    {
        if (
            TryResolveTptTable(
                entity,
                hierarchy,
                schema,
                tableName,
                out var role,
                out var index,
                out var alias
            )
        )
        {
            ownedDescendantIndex = role == TptTableRole.OwnedDescendant ? index : null;
            return alias;
        }

        throw new InvalidOperationException(
            $"Table '{schema}.{tableName}' is not part of the TPT owning, ancestor, or owned-descendant tables for '{entity.EntityType.Name}'."
        );
    }

    internal static ColumnMetadata ResolveTargetColumn(
        PhysicalTableTarget target,
        RetainedEntityMetadata entity,
        string propertyName
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(propertyName);

        if (
            target.MappedProperties is not null
            && target.MappedProperties.TryGetValue(propertyName, out var targetCol)
        )
        {
            return targetCol;
        }

        if (entity.MappedProperties.TryGetValue(propertyName, out var mappedProp))
        {
            return mappedProp.Column;
        }

        throw new InvalidOperationException(
            $"Property '{propertyName}' is not mapped on entity '{entity.EntityType.Name}'."
        );
    }

    internal static string BuildTptPkJoin(
        string targetAlias,
        IReadOnlyList<ColumnMetadata> targetPkColumns,
        string[] owningPkExpressions
    ) => PostgresRowLocatorSql.BuildTptPkJoin(targetAlias, targetPkColumns, owningPkExpressions);

    internal static SortedSet<int> ExpandOwnedDescendantsToLock(
        TptHierarchyMetadata hierarchy,
        SortedSet<int> referencedDescendants
    )
    {
        var result = new SortedSet<int>(referencedDescendants);
        var queue = new Queue<(string Schema, string Table)>();
        foreach (var idx in referencedDescendants)
        {
            var desc = hierarchy.OwnedDescendantTables[idx];
            queue.Enqueue((desc.Schema, desc.TableName));
        }

        while (queue.Count > 0)
        {
            var (childSchema, childTable) = queue.Dequeue();
            for (var i = 0; i < hierarchy.InheritanceLinks.Count; i++)
            {
                var link = hierarchy.InheritanceLinks[i];
                if ((link.ChildSchema, link.ChildTable) != (childSchema, childTable))
                {
                    continue;
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var candidate = hierarchy.OwnedDescendantTables[j];
                    if (
                        (candidate.Schema, candidate.TableName)
                        == (link.ParentSchema, link.ParentTable)
                    )
                    {
                        if (result.Add(j))
                        {
                            queue.Enqueue((candidate.Schema, candidate.TableName));
                        }

                        break;
                    }
                }
            }
        }

        return result;
    }

    internal static (string Alias, string JoinClause)? ResolveTptTargetBinding(
        RetainedEntityMetadata entity,
        string owningSchema,
        string owningTable,
        string targetSchema,
        string targetTable
    )
    {
        if ((targetSchema, targetTable) == (owningSchema, owningTable))
        {
            return ("p", string.Empty);
        }

        if (entity.TptHierarchy is not { } hierarchy)
        {
            return null;
        }

        if (
            !TryResolveTptTable(
                entity,
                hierarchy,
                targetSchema,
                targetTable,
                out var role,
                out var index,
                out _
            )
        )
        {
            return null;
        }

        var matched = role switch
        {
            TptTableRole.Ancestor => hierarchy.AncestorTables[index],
            TptTableRole.OwnedDescendant => hierarchy.OwnedDescendantTables[index],
            _ => null,
        };

        if (matched is null)
        {
            return null;
        }

        var pkOnP = new string[entity.PrimaryKeyColumns.Count];
        for (var k = 0; k < entity.PrimaryKeyColumns.Count; k++)
        {
            pkOnP[k] =
                $"p.{CohortHoldGuardSql.QuoteIdentifier(entity.PrimaryKeyColumns[k].ColumnName)}";
        }

        var joinCond = PostgresRowLocatorSql.BuildTptPkJoin(
            "tgt",
            matched.PrimaryKeyColumns,
            pkOnP
        );
        var qualifiedTarget = PostgresRowLocatorSql.QualifyTable(matched.Schema, matched.TableName);
        return ("tgt", $"JOIN {qualifiedTarget} tgt ON {joinCond}");
    }
}
