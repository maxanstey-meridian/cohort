using Cohort.Application;
using Cohort.Domain;
using Cohort.Modules.Registry.Contracts;

namespace Cohort.Modules.Retention.Application.Ports;

internal sealed record HostDeleteLegalMinCutoff(DateTimeOffset CutoffUtc, DateOnly CutoffDate);

internal sealed record HostDeleteCascadeTarget(
    string TargetSchema,
    string TargetTable,
    IReadOnlyList<CascadePathHop> Hops,
    RetainedEntityMetadata DescendantEntity,
    HostDeleteLegalMinCutoff? LegalMinCutoff
);

internal sealed record HostDeleteTargetRow(
    RetainedEntityMetadata Entity,
    RetainedRow Row,
    HostDeleteLegalMinCutoff? LegalMinCutoff,
    IReadOnlyList<HostDeleteCascadeTarget> CascadeTargets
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
