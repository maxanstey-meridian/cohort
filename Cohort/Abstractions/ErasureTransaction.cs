namespace Cohort.Application;

/// <summary>
/// Specifies whether Cohort owns the transaction for an erasure run or joins the caller's
/// transaction.
/// </summary>
public enum ErasureTransaction
{
    /// <summary>
    /// Cohort opens, commits, and rolls back its own database transaction per batch.
    /// </summary>
    Owned = 0,

    /// <summary>
    /// Cohort executes inside the caller's active transaction using savepoints as needed.
    /// </summary>
    Caller = 1,
}
