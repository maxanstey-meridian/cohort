namespace Cohort.Domain;

/// <summary>
/// Specifies how Cohort retires rows that have reached the end of their retention period.
/// </summary>
public enum RetentionStrategy
{
    /// <summary>Permanently deletes due rows from the database.</summary>
    Purge = 0,

    /// <summary>Marks due rows as soft-deleted using the configured soft-delete writer.</summary>
    SoftDelete = 1,

    /// <summary>Overwrites annotated personal data columns on due rows.</summary>
    Anonymise = 2,
}
