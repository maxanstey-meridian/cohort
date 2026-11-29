using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;

namespace Cohort.Modules.Retention.Infrastructure;

/// <summary>
/// PostgreSQL batch store for <see cref="Cohort.Domain.RetentionStrategy.SoftDelete"/>: skips
/// already-soft-deleted rows, applies host-configured
/// <see cref="Cohort.Application.ISoftDeleteWriter"/> assignments via <c>UPDATE ... RETURNING</c>,
/// and runs in-transaction retirement steps.
/// </summary>
internal sealed class PostgresSoftDeleteBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    RetentionStepBatchExecutor stepExecutor
) : ISoftDeleteBatchStore
{
    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(item);

        return PostgresBatchSweepEngine.ExecuteEntityAsync(
            dbContextAccessor,
            item.Entity,
            RetentionStrategy.SoftDelete,
            tenantId,
            executeSingleTableAsync: (dbContext, lease, target, tphFilter, scopedTenantId, ct) =>
                ExecuteSingleTableAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOf,
                    item,
                    target,
                    tphFilter,
                    scopedTenantId,
                    ct
                ),
            executeTptAsync: (dbContext, lease, scopedTenantId, ct) =>
                ExecuteTptEntityAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOf,
                    item,
                    scopedTenantId,
                    ct
                ),
            cancellationToken
        );
    }

    private Task<TableSweepTotals> ExecuteSingleTableAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var asOfUtc = asOf.ToUniversalTime();
        var markerColumn = TptSqlPlanBuilder.ResolveTargetColumn(
            target,
            entity,
            item.MarkerPropertyName
        );
        var resolvedAssignments = ResolveTargetAssignments(target, entity, item.Assignments);
        var setClause = ColumnAssignmentSql.BuildSetClause(
            resolvedAssignments,
            parameterPrefix: "sd",
            timeZone: item.TimeZone
        );

        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            markerColumn,
            tableAlias: "t"
        );
        var eligibility = new EligibilityPredicate(
            Sql: notSoftDeleted.Sql,
            CreateParameter: notSoftDeleted.Parameter is { } markerParam
                ? () => markerParam.Clone()
                : null
        );

        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);

        var updateDmlClause = $"""
            UPDATE {qualifiedTable} t
            SET {setClause.SetSql}
            FROM targets tg
            """;

        return PostgresBatchSweepEngine.ExecuteSingleTableAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            target,
            tphFilter,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                // Statement 2 runs in its own statement after Statement 1's FOR UPDATE locks are
                // held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold committed
                // before locking.
                var classification = await PostgresBatchSweepEngine
                    .ClassifyLockedRowsAsync(
                        unitOfWork,
                        cohortSchema,
                        entity.EntityId,
                        asOfUtc,
                        s1,
                        holdSqlContract,
                        qualifiedTable,
                        pkColumns: hasSteps ? target.PrimaryKeyColumns : null,
                        cancellationToken: ct
                    )
                    .ConfigureAwait(false);

                if (classification.EligibleRows.Count == 0)
                {
                    return new BatchMutationResult(0, classification.HeldCount);
                }

                var loadedEntities = await PostgresBatchSweepEngine
                    .LoadPreMutationStepEntitiesAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        target.ConcreteClrType ?? entity.EntityType,
                        hasSteps,
                        classification.EligibleRows,
                        static row => (row.RecordKey, row.PkValues),
                        ct
                    )
                    .ConfigureAwait(false);

                var confirmedKeys = await PostgresBatchSweepEngine
                    .ExecuteSingleTableUnnestMutationAsync(
                        unitOfWork.Connection,
                        unitOfWork.Transaction,
                        classification.EligibleRows,
                        static row => row,
                        updateDmlClause,
                        extraParameters: setClause.Parameters,
                        ct
                    )
                    .ConfigureAwait(false);

                await PostgresBatchSweepEngine
                    .LogConfirmedRowsAndExecuteStepsAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        cohortSchema,
                        entity,
                        RetentionStrategy.SoftDelete,
                        runId,
                        scopedTenantId,
                        asOf,
                        confirmedKeys,
                        static key => key,
                        loadedEntities,
                        ct
                    )
                    .ConfigureAwait(false);

                return new BatchMutationResult(confirmedKeys.Length, classification.HeldCount);
            },
            cancellationToken
        );
    }

    private Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        SoftDeleteEntityWorkItem item,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var hierarchy = entity.TptHierarchy
            ?? throw new InvalidOperationException(
                $"Entity '{entity.EntityType.Name}' is missing TPT hierarchy metadata."
            );
        if (entity.Schema is null || entity.TableName is null)
        {
            throw new InvalidOperationException(
                $"Entity '{entity.EntityType.Name}' is missing schema or table metadata."
            );
        }

        var asOfUtc = asOf.ToUniversalTime();
        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(
            entity,
            hierarchy,
            scopedTenantId is not null,
            item.MarkerPropertyName
        );
        var groupedUpdates = GroupTptAssignmentsByTable(
            entity,
            hierarchy,
            item.MarkerPropertyName,
            item.Assignments,
            item.TimeZone
        );

        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            plan.MarkerColumn!,
            tableAlias: plan.MarkerAlias
        );
        var eligibility = new EligibilityPredicate(
            Sql: notSoftDeleted.Sql,
            CreateParameter: notSoftDeleted.Parameter is { } markerParam
                ? () => markerParam.Clone()
                : null
        );

        var hasSteps = stepExecutor.HasSteps(entity.EntityType);

        return PostgresBatchSweepEngine.ExecuteTptEntityAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            hierarchy,
            RetentionStrategy.SoftDelete,
            plan,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                // Statement 2a runs in its own statement after Statement 1's FOR UPDATE locks are
                // held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold committed
                // before locking.
                var classification = await PostgresBatchSweepEngine
                    .ClassifyLockedRowsAsync(
                        unitOfWork,
                        cohortSchema,
                        entity.EntityId,
                        asOfUtc,
                        s1,
                        holdSqlContract,
                        plan.QualifiedOwningTable,
                        pkColumns: entity.PrimaryKeyColumns,
                        cancellationToken: ct
                    )
                    .ConfigureAwait(false);

                if (classification.EligibleRows.Count == 0)
                {
                    return new BatchMutationResult(0, classification.HeldCount);
                }

                var loadedEntities = await PostgresBatchSweepEngine
                    .LoadPreMutationStepEntitiesAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        entity.EntityType,
                        hasSteps,
                        classification.EligibleRows,
                        static row => (row.RecordKey, row.PkValues),
                        ct
                    )
                    .ConfigureAwait(false);

                var confirmedRows = await PostgresBatchSweepEngine
                    .ExecuteMultiTableTptWithSavepointAsync(
                        unitOfWork,
                        groupedUpdates.Length,
                        classification.EligibleRows,
                        static row => row.RecordKey,
                        (tableIndex, rows, token) =>
                        {
                            var group = groupedUpdates[tableIndex];
                            return PostgresBatchSweepEngine.ExecuteChunkedPrimaryKeyValuesMutationAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                group.Target,
                                rows,
                                selectCoreRow: static row => row,
                                valuesTableAlias: "v",
                                buildChunkSql: (
                                    qualifiedTable,
                                    valuesTuples,
                                    valuesAliasList,
                                    whereClause
                                ) => $"""
                                    UPDATE {qualifiedTable} t
                                    SET {group.SetClause.SetSql}
                                    FROM (VALUES {valuesTuples}) AS v({valuesAliasList})
                                    WHERE {whereClause}
                                    RETURNING v.__cohort_record_key;
                                    """,
                                extraParameters: group.SetClause.Parameters,
                                readConfirmedKey: null,
                                token
                            );
                        },
                        ct
                    )
                    .ConfigureAwait(false);

                await PostgresBatchSweepEngine
                    .LogConfirmedRowsAndExecuteStepsAsync(
                        stepExecutor,
                        dbContext,
                        unitOfWork,
                        cohortSchema,
                        entity,
                        RetentionStrategy.SoftDelete,
                        runId,
                        scopedTenantId,
                        asOf,
                        confirmedRows,
                        static row => row.RecordKey,
                        loadedEntities,
                        ct
                    )
                    .ConfigureAwait(false);

                return new BatchMutationResult(confirmedRows.Count, classification.HeldCount);
            },
            cancellationToken
        );
    }

    private static (ColumnMetadata Column, ColumnAssignment Assignment)[] ResolveTargetAssignments(
        PhysicalTableTarget target,
        RetainedEntityMetadata entity,
        IReadOnlyList<ColumnAssignment> assignments
    )
    {
        var resolved = new (ColumnMetadata Column, ColumnAssignment Assignment)[assignments.Count];
        for (var i = 0; i < assignments.Count; i++)
        {
            var assignment = assignments[i];
            var column = TptSqlPlanBuilder.ResolveTargetColumn(
                target,
                entity,
                assignment.PropertyName
            );
            resolved[i] = (column, assignment);
        }

        return resolved;
    }

    private static TptTableUpdateGroup[] GroupTptAssignmentsByTable(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        string markerPropertyName,
        IReadOnlyList<ColumnAssignment> assignments,
        TimeZoneInfo timeZone
    )
    {
        var owningTarget = new PhysicalTableTarget(
            entity.Schema!,
            entity.TableName!,
            entity.PrimaryKeyColumns,
            AnchorColumn: null,
            TenantColumn: null
        );

        var targetsByKey = new Dictionary<(string Schema, string Table), PhysicalTableTarget>
        {
            [(owningTarget.Schema, owningTarget.TableName)] = owningTarget,
        };
        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            targetsByKey.TryAdd((ancestor.Schema, ancestor.TableName), ancestor);
        }

        var groupOrder = new List<(string Schema, string Table)>();
        var groupedAssignments =
            new Dictionary<
                (string Schema, string Table),
                List<(ColumnMetadata Column, ColumnAssignment Assignment)>
            >();

        for (var i = 0; i < assignments.Count; i++)
        {
            var assignment = assignments[i];
            if (!entity.MappedProperties.TryGetValue(assignment.PropertyName, out var mappedProp))
            {
                throw new InvalidOperationException(
                    $"Property '{assignment.PropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                );
            }

            var tableKey = (
                mappedProp.TableSchema ?? entity.Schema!,
                mappedProp.TableName ?? entity.TableName!
            );
            if (!targetsByKey.ContainsKey(tableKey))
            {
                throw new InvalidOperationException(
                    $"Property '{assignment.PropertyName}' maps to table '{tableKey.Item1}.{tableKey.Item2}', which is not part of the TPT owning or ancestor tables for '{entity.EntityType.Name}'."
                );
            }

            if (!groupedAssignments.TryGetValue(tableKey, out var list))
            {
                list = [];
                groupedAssignments[tableKey] = list;
                groupOrder.Add(tableKey);
            }

            list.Add((mappedProp.Column, assignment));
        }

        if (entity.MappedProperties.TryGetValue(markerPropertyName, out var markerProp))
        {
            var markerTableKey = (
                markerProp.TableSchema ?? entity.Schema!,
                markerProp.TableName ?? entity.TableName!
            );
            var markerGroupIndex = groupOrder.FindIndex(k => k == markerTableKey);
            if (markerGroupIndex > 0)
            {
                groupOrder.RemoveAt(markerGroupIndex);
                groupOrder.Insert(0, markerTableKey);
            }
        }

        var result = new TptTableUpdateGroup[groupOrder.Count];
        for (var i = 0; i < groupOrder.Count; i++)
        {
            var key = groupOrder[i];
            var setClause = ColumnAssignmentSql.BuildSetClause(
                groupedAssignments[key],
                parameterPrefix: "sd",
                timeZone: timeZone
            );
            result[i] = new TptTableUpdateGroup(targetsByKey[key], setClause);
        }

        return result;
    }

    private sealed record TptTableUpdateGroup(PhysicalTableTarget Target, BuiltSetClause SetClause);
}
