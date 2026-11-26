using Cohort.Migrations;

namespace Cohort.Modules.Holds.Contracts;

internal interface IHoldSqlContract
{
    public string QualifiedHoldsTable(string cohortSchema);

    public string ActiveHoldPredicate(string holdTableAlias, string asOfParameterName);

    public string ActiveHoldExistsPredicate(
        string cohortSchema,
        string entityIdParameterName,
        string recordKeyExpression,
        string asOfParameterName
    );
}

internal sealed class HoldSqlContract : IHoldSqlContract
{
    public string QualifiedHoldsTable(string cohortSchema)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        var quotedSchema = CohortHoldGuardSql.QuoteIdentifier(cohortSchema);
        var quotedTable = CohortHoldGuardSql.QuoteIdentifier(CohortTableSchema.RetentionHoldsTable);
        return $"{quotedSchema}.{quotedTable}";
    }

    public string ActiveHoldPredicate(string holdTableAlias, string asOfParameterName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(holdTableAlias);
        var asOfParam = NormalizeParameterName(asOfParameterName, nameof(asOfParameterName));

        return $"{holdTableAlias}.removed_at IS NULL AND ({holdTableAlias}.expires_at IS NULL OR {holdTableAlias}.expires_at > {asOfParam})";
    }

    public string ActiveHoldExistsPredicate(
        string cohortSchema,
        string entityIdParameterName,
        string recordKeyExpression,
        string asOfParameterName
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        var entityIdParam = NormalizeParameterName(
            entityIdParameterName,
            nameof(entityIdParameterName)
        );
        ArgumentException.ThrowIfNullOrWhiteSpace(recordKeyExpression);
        var asOfParam = NormalizeParameterName(asOfParameterName, nameof(asOfParameterName));

        var qualifiedTable = QualifiedHoldsTable(cohortSchema);
        var activePredicate = ActiveHoldPredicate("h", asOfParam);

        return $"EXISTS (SELECT 1 FROM {qualifiedTable} h WHERE h.entity_id = {entityIdParam} AND h.record_key = {recordKeyExpression} AND {activePredicate})";
    }

    private static string NormalizeParameterName(string parameterName, string argName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName, argName);
        return parameterName.StartsWith('@') ? parameterName : $"@{parameterName}";
    }
}
