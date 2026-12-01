namespace Cohort.Domain;

/// <summary>Identifies a relational table mapped to a retained or exempt entity.</summary>
/// <param name="Schema">The relational schema name.</param>
/// <param name="TableName">The relational table name.</param>
public sealed record RetainedTableDescriptor(string Schema, string TableName);
