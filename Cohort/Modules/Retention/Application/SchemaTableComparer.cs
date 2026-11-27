namespace Cohort.Modules.Retention.Application;

internal sealed class SchemaTableComparer : IEqualityComparer<(string Schema, string Table)>
{
    public static readonly SchemaTableComparer Instance = new();

    public static bool Equals(string schemaA, string tableA, string schemaB, string tableB) =>
        string.Equals(schemaA, schemaB, StringComparison.Ordinal)
        && string.Equals(tableA, tableB, StringComparison.Ordinal);

    public bool Equals((string Schema, string Table) x, (string Schema, string Table) y) =>
        Equals(x.Schema, x.Table, y.Schema, y.Table);

    public int GetHashCode((string Schema, string Table) obj) =>
        HashCode.Combine(
            StringComparer.Ordinal.GetHashCode(obj.Schema),
            StringComparer.Ordinal.GetHashCode(obj.Table)
        );
}
