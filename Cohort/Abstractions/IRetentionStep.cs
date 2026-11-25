using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Runs host-supplied logic inside the retirement transaction for each retiring entity row.
/// </summary>
/// <typeparam name="TEntity">The retained entity type being retired.</typeparam>
public interface IRetentionStep<TEntity>
{
    /// <summary>Executes custom in-transaction work for a single retiring row.</summary>
    public Task ExecuteAsync(
        TEntity row,
        RetirementStepContext context,
        CancellationToken cancellationToken = default
    );
}
