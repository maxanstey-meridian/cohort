namespace Cohort.Modules.Registry.Contracts;

internal interface IForeignKeyGraphReader
{
    public Task<ForeignKeyGraph> ReadAsync(
        IRetentionRegistry registry,
        CancellationToken cancellationToken = default
    );
}
