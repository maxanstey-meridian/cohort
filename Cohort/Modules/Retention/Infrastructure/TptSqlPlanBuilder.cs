using System.Globalization;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;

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

internal static class TptSqlPlanBuilder
{
    internal static TptSqlPlan BuildTptSqlPlan(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        bool isTenanted,
        string? markerPropertyName = null
    )
    {
        var qualifiedOwningTable = PostgresBatchSweepEngine.QualifyTable(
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
                $"{PostgresBatchSweepEngine.QualifyTable(ancestor.Schema, ancestor.TableName)} {alias} ON {joinConditions}";
            ancestorJoins.Add($"JOIN {joinClause}");
            classifyLeftJoins.Add($"LEFT JOIN {joinClause}");
        }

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

        string? tenantExpr = null;
        ColumnMetadata? tenantColumn = null;
        if (isTenanted)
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

        var excludedPredicates = new List<string>(hierarchy.ExcludedSubtypeTables.Count);
        for (var j = 0; j < hierarchy.ExcludedSubtypeTables.Count; j++)
        {
            var excluded = hierarchy.ExcludedSubtypeTables[j];
            var exAlias = $"ex{j.ToString(CultureInfo.InvariantCulture)}";
            var exConditions = BuildTptPkJoin(exAlias, excluded.PrimaryKeyColumns, quotedPkOnT);

            excludedPredicates.Add(
                $"NOT EXISTS (SELECT 1 FROM {PostgresBatchSweepEngine.QualifyTable(excluded.Schema, excluded.TableName)} {exAlias} WHERE {exConditions})"
            );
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
            AncestorJoinClause: string.Join("\n", ancestorJoins),
            ClassifyLeftJoinClause: string.Join("\n", classifyLeftJoins),
            LockTargetsList: string.Join(", ", lockTargets),
            AnchorExpr: anchorExpr,
            AnchorColumn: anchorColumn,
            TenantExpr: tenantExpr,
            TenantColumn: tenantColumn,
            MarkerAlias: markerAlias,
            MarkerColumn: markerColumn,
            ExcludedPredicates: excludedPredicates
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
                if (
                    !SchemaTableComparer.Equals(
                        link.ChildSchema,
                        link.ChildTable,
                        childSchema,
                        childTable
                    )
                )
                {
                    continue;
                }

                for (var j = 0; j < hierarchy.OwnedDescendantTables.Count; j++)
                {
                    var candidate = hierarchy.OwnedDescendantTables[j];
                    if (
                        SchemaTableComparer.Equals(
                            candidate.Schema,
                            candidate.TableName,
                            link.ParentSchema,
                            link.ParentTable
                        )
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
        if (SchemaTableComparer.Equals(targetSchema, targetTable, owningSchema, owningTable))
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

        var joinCond = BuildTptPkJoin("tgt", matched.PrimaryKeyColumns, pkOnP);
        var qualifiedTarget = PostgresBatchSweepEngine.QualifyTable(
            matched.Schema,
            matched.TableName
        );
        return ("tgt", $"JOIN {qualifiedTarget} tgt ON {joinCond}");
    }
}
