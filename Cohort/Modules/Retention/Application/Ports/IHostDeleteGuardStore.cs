using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record HostDeleteLegalMinCutoff(DateTimeOffset CutoffUtc, DateOnly CutoffDate);

internal sealed record CascadeEdgeRoots(
    string ParentRootSchema,
    string ParentRootTable,
    string ChildRootSchema,
    string ChildRootTable
);

internal sealed record HostDeleteCascadeTarget(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<CascadePathHop> Hops,
    RetainedEntityMetadata DescendantEntity,
    HostDeleteLegalMinCutoff? LegalMinCutoff,
    Func<Guid, CancellationToken, Task<HostDeleteLegalMinCutoff?>>? ResolveTenantLegalMinCutoff =
        null,
    IReadOnlyList<CascadePathHop>? CycleEdges = null,
    IReadOnlyList<CascadeEdgeRoots>? HopRoots = null,
    IReadOnlyList<CascadeEdgeRoots>? CycleEdgeRoots = null
);

internal sealed record HostDeleteTargetRow(
    RetainedEntityMetadata Entity,
    RetainedRow Row,
    HostDeleteLegalMinCutoff? LegalMinCutoff,
    IReadOnlyList<HostDeleteCascadeTarget> CascadeTargets,
    IReadOnlyList<HostDeleteTargetRow>? FallbackSubtypeTargets = null,
    Func<Guid, CancellationToken, Task<HostDeleteLegalMinCutoff?>>? ResolveTenantLegalMinCutoff =
        null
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
