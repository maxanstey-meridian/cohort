using Cohort.Domain;

namespace Cohort.Application;

/// <summary>Resolves the retention rule for a category and tenant at sweep time.</summary>
public interface IRetentionRuleProvider
{
    /// <summary>
    /// Resolves the active retention rule, or returns null when no rule is configured.
    /// </summary>
    public Task<RetentionRule?> ResolveAsync(
        RetentionResolutionContext context,
        CancellationToken cancellationToken = default
    );
}
