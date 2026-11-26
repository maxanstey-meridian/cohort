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
