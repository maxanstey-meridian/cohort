using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Produces replacement values for properties decorated with <see cref="AnonymiseWithAttribute"/>.
/// </summary>
public interface IAnonymiseValueFactory
{
    /// <summary>
    /// Gets the execution mode determining how often Cohort invokes <see cref="Create"/>.
    /// </summary>
    public AnonymiseFactoryExecutionMode ExecutionMode { get; }

    /// <summary>
    /// Creates a replacement value for the property described by <paramref name="context"/>.
    /// </summary>
    public object? Create(AnonymiseValueContext context);
}
