namespace Cohort.Modules.Retention.Application.Ports;

internal interface ICallerTransactionCheck
{
    public Task<bool> HasActiveCallerTransactionAsync(
        CancellationToken cancellationToken = default
    );
}
