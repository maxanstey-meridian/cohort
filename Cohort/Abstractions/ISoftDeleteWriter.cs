using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Defines the marker property and column assignments used when soft-deleting rows.
/// </summary>
public interface ISoftDeleteWriter
{
    /// <summary>Gets the CLR property name indicating that a row has been soft-deleted.</summary>
    public string MarkerPropertyName { get; }

    /// <summary>
    /// Returns the column assignments to apply when soft-deleting rows in the given context.
    /// </summary>
    public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context);
}
