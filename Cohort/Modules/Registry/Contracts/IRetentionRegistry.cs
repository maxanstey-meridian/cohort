using System.Diagnostics.CodeAnalysis;

namespace Cohort.Modules.Registry.Contracts;

internal interface IRetentionRegistry
{
    public string CohortSchema { get; }

    public IReadOnlyList<RetainedEntityMetadata> Entities { get; }

    public IReadOnlyList<ExemptEntityMetadata> ExemptEntities => [];

    public bool TryGetByEntityId(
        Guid entityId,
        [NotNullWhen(true)] out RetainedEntityMetadata? metadata
    );
}
