namespace Cohort.Modules.Registry.Contracts;

internal interface ICohortReadiness
{
    public Task<IRetentionRegistry> EnsureReadyAsync(CancellationToken cancellationToken = default);
}
