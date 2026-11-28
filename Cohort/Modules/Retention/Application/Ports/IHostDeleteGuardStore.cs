using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record HostDeleteLegalMinCutoff(DateTimeOffset CutoffUtc, DateOnly CutoffDate);

internal sealed record HostDeleteCascadeDescendant(
    int NodeId,
    RetainedEntityMetadata DescendantEntity,
    HostDeleteLegalMinCutoff? LegalMinCutoff,
    Func<Guid?, CancellationToken, Task<HostDeleteLegalMinCutoff?>>? ResolveTenantLegalMinCutoff
);

internal sealed record HostDeleteCascadeGraphTarget(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<(string Schema, string Table)> Nodes,
    int TargetNodeId,
    IReadOnlyList<PlannedHostDeleteCascadeEdge> Edges,
    IReadOnlyList<HostDeleteCascadeDescendant> Descendants
);

internal sealed record HostDeleteTargetRow(
    RetainedEntityMetadata Entity,
    RetainedRow Row,
    HostDeleteLegalMinCutoff? LegalMinCutoff,
    IReadOnlyList<HostDeleteCascadeGraphTarget> CascadeGraphs,
    IReadOnlyList<HostDeleteTargetRow>? FallbackSubtypeTargets,
    Func<Guid?, CancellationToken, Task<HostDeleteLegalMinCutoff?>>? ResolveTenantLegalMinCutoff
);

internal interface IHostDeleteGuardStore
{
    public Task<HostDeleteOutcome> ExecuteAsync(
        string cohortSchema,
        DateTimeOffset asOfUtc,
        IReadOnlyList<HostDeleteTargetRow> targets,
        Func<CancellationToken, Task> deleteAction,
        CancellationToken cancellationToken = default
    );
}
