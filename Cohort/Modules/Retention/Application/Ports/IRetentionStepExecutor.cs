using Cohort.Domain;

namespace Cohort.Modules.Retention.Application.Ports;

internal interface IRetentionStepExecutor
{
    public Type EntityType { get; }

    public Task ExecuteAsync(
        object entity,
        RetirementStepContext context,
        CancellationToken cancellationToken = default
    );
}
