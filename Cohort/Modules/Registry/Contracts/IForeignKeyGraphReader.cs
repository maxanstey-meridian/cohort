namespace Cohort.Modules.Registry.Contracts;

internal interface IForeignKeyGraphReader
{
    public Task<IReadOnlyList<ForeignKeyEdge>> ReadEdgesAsync(
        CancellationToken cancellationToken = default
    );

    public Task<ForeignKeyGraph> ReadAsync(
        IRetentionRegistry registry,
        CancellationToken cancellationToken = default
    );
}
