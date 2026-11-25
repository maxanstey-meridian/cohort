using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Supplies additional column assignments applied alongside anonymisation updates.
/// </summary>
public interface IAnonymiseUpdateHook
{
    /// <summary>Returns extra column assignments to include in the anonymisation update.</summary>
    public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context);
}
