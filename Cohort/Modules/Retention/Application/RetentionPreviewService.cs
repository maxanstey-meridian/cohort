using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

namespace Cohort.Modules.Retention.Application;

/// <summary>
/// Application service implementing <see cref="Cohort.Application.IRetentionPreview"/>: reuses
/// <see cref="RetentionWorkItemPlanner"/> and <see cref="RetentionRunPipeline"/> inside
/// <see cref="Cohort.Application.IRetentionExecutionScope"/> to project read-only per-entity
/// counts and Cohort-owned caveats without acquiring row locks, writing to tables or the run
/// ledger, or invoking retirement steps or anonymise value factories.
/// </summary>
internal sealed class RetentionPreviewService(
    ICohortReadiness readiness,
    RetentionRunPipeline runPipeline,
    IRetentionExecutionScope executionScope,
    IRetentionPreviewStore previewStore,
    CohortOptions options,
    TimeProvider timeProvider,
    IAnonymiseValueFactoryResolver factoryResolver,
    IRetentionRuleProvider? ruleProvider = null
) : IRetentionPreview
{
    internal const string SnapshotCaveat =
        "Read-only snapshot: host BEFORE DELETE/UPDATE triggers and runtime IAnonymiseValueFactory invocations are not executed during preview.";

    internal const string ForeignKeyChainCaveat =
        "Parent tables with foreign-key children may report higher CurrentlyBlockedCount (and lower WouldAffect) than a live run because child rows are not actually deleted during preview.";

    public Task<RetentionPreviewResult> PreviewSweepAsync(
        RetentionSweepRequest request,
        CancellationToken cancellationToken = default
    )
    {
        var tenant = RetentionWorkItemPlanner.ExtractSweepTenant(
            request,
            options.TenancyMode,
            nameof(request)
        );

        if (ruleProvider is null)
        {
            throw new InvalidOperationException(
                "No IRetentionRuleProvider is registered in the service container."
            );
        }

        return ExecutePreviewAsync(
            tenant,
            request.At,
            requestKind: "sweep",
            paramName: nameof(request),
            (scope, asOf, timeZone, entityFailures, ct) =>
                RetentionWorkItemPlanner.BuildSweepWorkItemsAsync(
                    scope,
                    asOf,
                    timeZone,
                    options,
                    factoryResolver,
                    ruleProvider,
                    entityFailures,
                    ct
                ),
            cancellationToken
        );
    }

    public Task<RetentionPreviewResult> PreviewErasureAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    )
    {
        var tenant = RetentionWorkItemPlanner.ValidateAndExtractErasureTenant(
            request,
            options.TenancyMode,
            nameof(request)
        );

        if (ruleProvider is null)
        {
            throw new InvalidOperationException(
                "No IRetentionRuleProvider is registered in the service container."
            );
        }

        return ExecutePreviewAsync(
            tenant,
            request.At,
            requestKind: "erasure",
            paramName: nameof(request),
            (scope, asOf, timeZone, entityFailures, ct) =>
                RetentionWorkItemPlanner.BuildErasureWorkItemsAsync(
                    scope,
                    request.Scope,
                    asOf,
                    timeZone,
                    options,
                    factoryResolver,
                    ruleProvider,
                    entityFailures,
                    ct
                ),
            cancellationToken
        );
    }

    public Task<ErasureCheckResult> CheckErasureAsync(
        RetentionErasureRequest request,
        CancellationToken cancellationToken = default
    )
    {
        var tenant = RetentionWorkItemPlanner.ValidateAndExtractErasureTenant(
            request,
            options.TenancyMode,
            nameof(request)
        );

        if (ruleProvider is null)
        {
            throw new InvalidOperationException(
                "No IRetentionRuleProvider is registered in the service container."
            );
        }

        return ExecuteCheckErasureAsync(tenant, request, ruleProvider, cancellationToken);
    }

    private async Task<ErasureCheckResult> ExecuteCheckErasureAsync(
        TenantContext? tenant,
        RetentionErasureRequest request,
        IRetentionRuleProvider activeRuleProvider,
        CancellationToken cancellationToken
    )
    {
        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);
        var scope = RetentionRunPipeline.ResolveScope(
            tenant,
            options.TenancyMode,
            registry,
            "erasure",
            nameof(request)
        );

        var asOf = request.At ?? timeProvider.GetUtcNow();
        var timeZone = CohortTimeZone.Resolve(options.TimeZone);

        ErasureCheckResult? result = null;

        await executionScope
            .RunAsync(
                scope.ExecutionContext,
                async () =>
                {
                    var entityFailures = new List<string>();
                    RetainedEntityMetadata? failingEntity = null;
                    string? failureMessage = null;

                    var workItems = await RetentionWorkItemPlanner
                        .BuildErasureWorkItemsAsync(
                            scope,
                            request.Scope,
                            asOf,
                            timeZone,
                            options,
                            factoryResolver,
                            activeRuleProvider,
                            entityFailures,
                            cancellationToken,
                            onEntityFailure: (entity, message) =>
                            {
                                failingEntity ??= entity;
                                failureMessage ??= message;
                            },
                            stopOnFirstFailure: true
                        )
                        .ConfigureAwait(false);

                    if (failingEntity is not null)
                    {
                        var failedAt = timeProvider.GetUtcNow().ToUniversalTime();
                        result = new ErasureCheckResult(
                            failedAt,
                            CanErase: false,
                            ErasureBlockReason.EntityFailure,
                            failingEntity.EntityType,
                            failingEntity.Category,
                            failureMessage,
                            [SnapshotCaveat]
                        );
                        return;
                    }

                    var orderedWorkItems = await runPipeline
                        .OrderAndAttachBlockingGraphsAsync(registry, workItems, cancellationToken)
                        .ConfigureAwait(false);

                    var hasBlockingGraphs = false;
                    foreach (var item in orderedWorkItems)
                    {
                        if (item is PurgeRetentionWorkItem { WorkItem.BlockingGraphs.Count: > 0 })
                        {
                            hasBlockingGraphs = true;
                        }

                        var blocker = await previewStore
                            .FindFirstBlockerAsync(
                                registry.CohortSchema,
                                scope.TenantId,
                                asOf,
                                item,
                                cancellationToken
                            )
                            .ConfigureAwait(false);

                        if (blocker != ErasureBlockReason.None)
                        {
                            IReadOnlyList<string> blockingCaveats = hasBlockingGraphs
                                ? [SnapshotCaveat, ForeignKeyChainCaveat]
                                : [SnapshotCaveat];
                            var blockedAt = timeProvider.GetUtcNow().ToUniversalTime();
                            result = new ErasureCheckResult(
                                blockedAt,
                                CanErase: false,
                                blocker,
                                item.Entity.EntityType,
                                item.Entity.Category,
                                FailureMessage: null,
                                blockingCaveats
                            );
                            return;
                        }
                    }

                    IReadOnlyList<string> caveats = hasBlockingGraphs
                        ? [SnapshotCaveat, ForeignKeyChainCaveat]
                        : [SnapshotCaveat];
                    var checkedAt = timeProvider.GetUtcNow().ToUniversalTime();
                    result = new ErasureCheckResult(
                        checkedAt,
                        CanErase: true,
                        ErasureBlockReason.None,
                        BlockingEntityType: null,
                        BlockingCategory: null,
                        FailureMessage: null,
                        caveats
                    );
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        if (result is null)
        {
            throw new InvalidOperationException(
                "Retention erasure check execution scope completed without producing a check result."
            );
        }

        return result;
    }

    private async Task<RetentionPreviewResult> ExecutePreviewAsync(
        TenantContext? tenant,
        DateTimeOffset? requestedAt,
        string requestKind,
        string paramName,
        Func<
            RetentionRunScope,
            DateTimeOffset,
            TimeZoneInfo,
            List<string>,
            CancellationToken,
            Task<IReadOnlyList<RetentionWorkItem>>
        > buildWorkItems,
        CancellationToken cancellationToken
    )
    {
        var registry = await readiness.EnsureReadyAsync(cancellationToken).ConfigureAwait(false);
        var scope = RetentionRunPipeline.ResolveScope(
            tenant,
            options.TenancyMode,
            registry,
            requestKind,
            paramName
        );

        var asOf = requestedAt ?? timeProvider.GetUtcNow();
        var timeZone = CohortTimeZone.Resolve(options.TimeZone);

        var entityFailures = new List<string>();
        List<EntityPreviewCount>? counts = null;
        var hasBlockingGraphs = false;

        await executionScope
            .RunAsync(
                scope.ExecutionContext,
                async () =>
                {
                    var workItems = await buildWorkItems(
                            scope,
                            asOf,
                            timeZone,
                            entityFailures,
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                    var orderedWorkItems = await runPipeline
                        .OrderAndAttachBlockingGraphsAsync(registry, workItems, cancellationToken)
                        .ConfigureAwait(false);

                    var projectedCounts = new List<EntityPreviewCount>(orderedWorkItems.Count);
                    foreach (var item in orderedWorkItems)
                    {
                        if (item is PurgeRetentionWorkItem { WorkItem.BlockingGraphs.Count: > 0 })
                        {
                            hasBlockingGraphs = true;
                        }

                        var count = await previewStore
                            .PreviewEntityAsync(
                                registry.CohortSchema,
                                scope.TenantId,
                                asOf,
                                item,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        projectedCounts.Add(count);
                    }

                    counts = projectedCounts;
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        if (counts is null)
        {
            throw new InvalidOperationException(
                $"Retention {requestKind} preview execution scope completed without producing a preview result."
            );
        }

        IReadOnlyList<string> caveats = hasBlockingGraphs
            ? [SnapshotCaveat, ForeignKeyChainCaveat]
            : [SnapshotCaveat];

        var previewedAt = timeProvider.GetUtcNow().ToUniversalTime();
        return new RetentionPreviewResult(previewedAt, counts, entityFailures, caveats);
    }
}
