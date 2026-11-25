namespace Cohort.Application;

/// <summary>
/// Controls how often Cohort invokes an <see cref="IAnonymiseValueFactory"/> during anonymisation.
/// </summary>
public enum AnonymiseFactoryExecutionMode
{
    /// <summary>
    /// Invokes the factory once per batch and applies the returned value to all rows.
    /// </summary>
    Static = 0,

    /// <summary>
    /// Invokes the factory once per retiring row without loading the original column value.
    /// </summary>
    PerRow = 1,

    /// <summary>
    /// Loads the original column value and invokes the factory once per retiring row.
    /// </summary>
    PerRowWithOriginalValue = 2,
}
