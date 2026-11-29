using System.Globalization;
using Cohort.Domain;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

/// <summary>
/// Read-only PostgreSQL preview store that projects per-entity sweep and erasure counts in a
/// single <c>SELECT COUNT(*) FILTER (...)</c> query per physical table (or TPT hierarchy) with
/// zero row locks, zero writes, and zero side effects.
/// </summary>
internal sealed class PostgresRetentionPreviewStore(
    ICohortDbContextAccessor dbContextAccessor,
    IHoldSqlContract holdSqlContract
) : IRetentionPreviewStore
{
    public async Task<EntityPreviewCount> PreviewEntityAsync(
        string cohortSchema,
        Guid? tenantId,
        DateTimeOffset asOf,
        RetentionWorkItem item,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(item);

        var plan = UnpackWorkItem(item);
        var entity = plan.Entity;
        var scopedTenantId = RetentionRunPipeline.ResolveScopedTenantId(entity, tenantId);

        if (entity.PhysicalTables.Count == 0)
        {
            return ZeroCount(entity, plan.Strategy, scopedTenantId);
        }

        if (
            entity.MappingKind == EntityMappingKind.Tph
            && entity.TphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return ZeroCount(entity, plan.Strategy, scopedTenantId);
        }

        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var currentTransaction =
            dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

        switch (entity.MappingKind)
        {
            case EntityMappingKind.Tpt:
                return await PreviewTptEntityAsync(
                        lease.Connection,
                        currentTransaction,
                        cohortSchema,
                        asOf,
                        plan,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            case EntityMappingKind.Tpc:
                return await PreviewTpcEntityAsync(
                        lease.Connection,
                        currentTransaction,
                        cohortSchema,
                        asOf,
                        plan,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            default:
                var target = entity.PhysicalTables[0];
                var tphFilter =
                    entity.MappingKind == EntityMappingKind.Tph ? entity.TphFilter : null;
                var totals = await PreviewSingleTableAsync(
                        lease.Connection,
                        currentTransaction,
                        cohortSchema,
                        asOf,
                        plan,
                        target,
                        tphFilter,
                        scopedTenantId,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return ToEntityPreviewCount(entity, plan.Strategy, scopedTenantId, totals);
        }
    }

    private async Task<EntityPreviewCount> PreviewTpcEntityAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var totals = TablePreviewTotals.Zero;
        foreach (var target in plan.Entity.PhysicalTables)
        {
            var tableTotals = await PreviewSingleTableAsync(
                    connection,
                    transaction,
                    cohortSchema,
                    asOf,
                    plan,
                    target,
                    tphFilter: null,
                    scopedTenantId,
                    cancellationToken
                )
                .ConfigureAwait(false);

            totals = totals.Add(tableTotals);
        }

        return ToEntityPreviewCount(plan.Entity, plan.Strategy, scopedTenantId, totals);
    }

    private Task<TablePreviewTotals> PreviewSingleTableAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = plan.Entity;
        var effectiveErasureFilter = plan.ErasureFilter;
        if (effectiveErasureFilter is not null)
        {
            if (effectiveErasureFilter.SubjectColumns.Count == 0)
            {
                throw new ArgumentException(
                    "ErasureFilter.SubjectColumns cannot be empty.",
                    nameof(plan)
                );
            }

            if (entity.MappingKind == EntityMappingKind.Tpc)
            {
                var matchingColumns = new List<ErasureSubjectColumnMetadata>(
                    effectiveErasureFilter.SubjectColumns.Count
                );
                for (var i = 0; i < effectiveErasureFilter.SubjectColumns.Count; i++)
                {
                    var col = effectiveErasureFilter.SubjectColumns[i];
                    if (
                        (
                            col.TableSchema ?? entity.Schema ?? string.Empty,
                            col.TableName ?? entity.TableName ?? string.Empty
                        ) == (target.Schema, target.TableName)
                    )
                    {
                        matchingColumns.Add(col);
                    }
                }

                if (matchingColumns.Count == 0)
                {
                    return Task.FromResult(TablePreviewTotals.Zero);
                }

                effectiveErasureFilter = effectiveErasureFilter with
                {
                    SubjectColumns = matchingColumns,
                };
            }
        }

        var rowSource = SweepRowSource.ForSingleTable(entity, target, tphFilter, scopedTenantId);
        var (isEligibleSql, eligibilityParameter) = BuildSingleTableEligibility(plan, target);

        BlockingSqlClause? blockingClause = null;
        if (plan.Strategy == RetentionStrategy.Purge && plan.BlockingGraphs is { Count: > 0 })
        {
            var targetBlockingGraphs = ForeignKeyBlockingSql.FilterBlockingGraphsForTarget(
                plan.BlockingGraphs,
                target
            );
            blockingClause = ForeignKeyBlockingSql.BuildPredicate(
                targetBlockingGraphs,
                (schema, table) =>
                    string.Equals(schema, target.Schema, StringComparison.Ordinal)
                    && string.Equals(table, target.TableName, StringComparison.Ordinal)
                        ? "t"
                        : null
            );
        }

        return ExecutePreviewQueryAsync(
            connection,
            transaction,
            cohortSchema,
            asOf,
            plan,
            rowSource,
            scopedTenantId,
            effectiveErasureFilter,
            isEligibleSql,
            eligibilityParameter,
            blockingClause,
            tptBlockingDescendants: null,
            cancellationToken
        );
    }

    private async Task<EntityPreviewCount> PreviewTptEntityAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = plan.Entity;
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

        if (plan.ErasureFilter is { SubjectColumns.Count: 0 })
        {
            throw new ArgumentException(
                "ErasureFilter.SubjectColumns cannot be empty.",
                nameof(plan)
            );
        }

        var tptPlan = TptSqlPlanBuilder.BuildTptSqlPlan(
            entity,
            hierarchy,
            scopedTenantId is not null,
            markerPropertyName: plan.MarkerPropertyName
        );
        var rowSource = SweepRowSource.ForTpt(entity, hierarchy, tptPlan);
        var (isEligibleSql, eligibilityParameter) = BuildTptEligibility(plan, tptPlan);

        BlockingSqlClause? blockingClause = null;
        SortedSet<int>? blockingDescendants = null;
        if (plan.Strategy == RetentionStrategy.Purge && plan.BlockingGraphs is { Count: > 0 })
        {
            var referencedDescendants = new SortedSet<int>();
            blockingClause = ForeignKeyBlockingSql.BuildPredicate(
                plan.BlockingGraphs,
                (schema, table) =>
                {
                    if (
                        !TptSqlPlanBuilder.TryResolveTptTable(
                            entity,
                            hierarchy,
                            schema,
                            table,
                            out var role,
                            out var index,
                            out var alias
                        )
                    )
                    {
                        return null;
                    }

                    // Ancestor tables (a0, a1, ...) are already joined by
                    // rowSource.AncestorJoinClause; only owned descendants need extra LEFT JOINs.
                    if (role == TptTableRole.OwnedDescendant)
                    {
                        referencedDescendants.Add(index);
                    }

                    return alias;
                },
                (schema, table) =>
                {
                    if (
                        !TptSqlPlanBuilder.TryResolveTptTable(
                            entity,
                            hierarchy,
                            schema,
                            table,
                            out var role,
                            out var index,
                            out var alias
                        )
                        || role != TptTableRole.OwnedDescendant
                    )
                    {
                        return null;
                    }

                    var firstPk = CohortHoldGuardSql.QuoteIdentifier(
                        hierarchy.OwnedDescendantTables[index].PrimaryKeyColumns[0].ColumnName
                    );
                    return $"{alias}.{firstPk}";
                }
            );

            if (referencedDescendants.Count > 0)
            {
                blockingDescendants = referencedDescendants;
            }
        }

        var totals = await ExecutePreviewQueryAsync(
                connection,
                transaction,
                cohortSchema,
                asOf,
                plan,
                rowSource,
                scopedTenantId,
                plan.ErasureFilter,
                isEligibleSql,
                eligibilityParameter,
                blockingClause,
                blockingDescendants,
                cancellationToken
            )
            .ConfigureAwait(false);

        return ToEntityPreviewCount(entity, plan.Strategy, scopedTenantId, totals);
    }

    private async Task<TablePreviewTotals> ExecutePreviewQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        SweepRowSource rowSource,
        Guid? scopedTenantId,
        ErasureFilter? erasureFilter,
        string isEligibleSql,
        NpgsqlParameter? eligibilityParameter,
        BlockingSqlClause? blockingClause,
        SortedSet<int>? tptBlockingDescendants,
        CancellationToken cancellationToken
    )
    {
        var entity = rowSource.Entity;
        var predicates = new List<string>(4 + rowSource.ExcludedPredicates.Count);
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        SortedSet<int>? descendantIndices = tptBlockingDescendants is not null
            ? new SortedSet<int>(tptBlockingDescendants)
            : null;

        if (erasureFilter is not null)
        {
            var (subjectPredicate, _, resolvedParams) =
                PostgresBatchSweepEngine.BuildSubjectPredicate(
                    rowSource,
                    erasureFilter,
                    plan.TimeZone
                );
            subjectParameters = resolvedParams;
            predicates.Add(subjectPredicate);

            if (rowSource.TptHierarchy is { } hierarchy)
            {
                for (var i = 0; i < erasureFilter.SubjectColumns.Count; i++)
                {
                    var col = erasureFilter.SubjectColumns[i];
                    _ = TptSqlPlanBuilder.ResolveTptSubjectTableAlias(
                        entity,
                        hierarchy,
                        col.TableSchema ?? entity.Schema,
                        col.TableName ?? entity.TableName,
                        out var ownedDescendantIndex
                    );
                    if (ownedDescendantIndex is { } descIdx)
                    {
                        descendantIndices ??= new SortedSet<int>();
                        descendantIndices.Add(descIdx);
                    }
                }
            }
        }

        var descendantLeftJoinClause = BuildTptDescendantLeftJoinClause(
            rowSource,
            descendantIndices
        );

        if (scopedTenantId is not null && rowSource.TenantExpr is not null)
        {
            predicates.Add($"{rowSource.TenantExpr} = @tenantId");
        }

        if (rowSource.TphFilter is { MatchesAllRows: false } filter)
        {
            predicates.Add(
                PostgresBatchSweepEngine.BuildTphDiscriminatorPredicate(filter, aliasPrefix: "t")
            );
        }

        predicates.AddRange(rowSource.ExcludedPredicates);

        var whereClause =
            predicates.Count > 0 ? $"WHERE {string.Join(" AND ", predicates)}" : string.Empty;

        var includeCutoffParameter = erasureFilter is null || erasureFilter.HasLegalMinCutoff;
        var isNullAnchorSql = erasureFilter is not null
            ? "FALSE"
            : $"({rowSource.AnchorExpr} IS NULL)";
        var isRetainedSql = erasureFilter is { HasLegalMinCutoff: false }
            ? "FALSE"
            : $"({rowSource.AnchorExpr} IS NOT NULL AND {rowSource.AnchorExpr} > @cutoff)";
        var isDueSql = erasureFilter switch
        {
            null => $"({rowSource.AnchorExpr} IS NOT NULL AND {rowSource.AnchorExpr} <= @cutoff)",
            { HasLegalMinCutoff: true } =>
                $"({rowSource.AnchorExpr} IS NULL OR {rowSource.AnchorExpr} <= @cutoff)",
            _ => "TRUE",
        };

        var keyTextExprOnT = CohortHoldGuardSql.BuildKeyTextExpression(
            cohortSchema,
            rowSource.QuotedPkOnT
        );
        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            keyTextExprOnT,
            "asOf"
        );

        var hasBlockingCheck =
            blockingClause is not null
            && !string.IsNullOrEmpty(blockingClause.PredicateSql)
            && !string.Equals(blockingClause.PredicateSql, "FALSE", StringComparison.Ordinal);
        var isBlockedSql = hasBlockingCheck
            ? $"CASE WHEN s.is_eligible AND s.is_due AND NOT h.is_held THEN ({blockingClause!.PredicateSql}) ELSE FALSE END"
            : "FALSE";

        var sql = $"""
            SELECT
                COUNT(*) FILTER (WHERE s.is_eligible AND s.is_due AND NOT h.is_held AND NOT b.is_blocked),
                COUNT(*) FILTER (WHERE s.is_eligible AND s.is_due AND h.is_held),
                COUNT(*) FILTER (WHERE s.is_eligible AND s.is_due AND NOT h.is_held AND b.is_blocked),
                COUNT(*) FILTER (WHERE NOT s.is_eligible),
                COUNT(*) FILTER (WHERE s.is_eligible AND s.is_null_anchor),
                COUNT(*) FILTER (WHERE s.is_eligible AND s.is_retained)
            FROM {rowSource.QualifiedOwningTable} t
            {rowSource.AncestorJoinClause}
            {descendantLeftJoinClause}
            CROSS JOIN LATERAL (
                SELECT
                    {isEligibleSql},
                    {isNullAnchorSql},
                    {isRetainedSql},
                    {isDueSql}
            ) AS s(is_eligible, is_null_anchor, is_retained, is_due)
            CROSS JOIN LATERAL (
                SELECT CASE WHEN s.is_eligible AND s.is_due THEN ({activeHoldExists}) ELSE FALSE END
            ) AS h(is_held)
            CROSS JOIN LATERAL (
                SELECT {isBlockedSql}
            ) AS b(is_blocked)
            {whereClause};
            """;

        await using var cmd = new NpgsqlCommand(sql, connection, transaction);

        if (includeCutoffParameter)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateCutoffParameter(
                    rowSource.AnchorColumn,
                    plan.EffectiveCutoffUtc,
                    plan.EffectiveCutoffDate
                )
            );
        }

        cmd.Parameters.Add(
            new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entity.EntityId }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOf.ToUniversalTime() }
        );

        if (eligibilityParameter is not null)
        {
            cmd.Parameters.Add(eligibilityParameter);
        }

        if (subjectParameters is not null)
        {
            for (var i = 0; i < subjectParameters.Count; i++)
            {
                cmd.Parameters.Add(subjectParameters[i]);
            }
        }

        if (scopedTenantId is { } tid && rowSource.TenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(rowSource.TenantColumn, tid)
            );
        }

        PostgresBatchSweepEngine.AddTphDiscriminatorParameters(cmd, rowSource.TphFilter);

        if (hasBlockingCheck && blockingClause is { Parameters.Count: > 0 })
        {
            PostgresBatchSweepEngine.AddClonedParameters(cmd, blockingClause.Parameters);
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return TablePreviewTotals.Zero;
        }

        return new TablePreviewTotals(
            WouldAffect: reader.GetInt64(0),
            HeldCount: reader.GetInt64(1),
            CurrentlyBlockedCount: reader.GetInt64(2),
            SkippedCount: reader.GetInt64(3),
            NullAnchorCount: reader.GetInt64(4),
            RetainedCount: reader.GetInt64(5)
        );
    }

    private static (string IsEligibleSql, NpgsqlParameter? Parameter) BuildSingleTableEligibility(
        PreviewWorkPlan plan,
        PhysicalTableTarget target
    )
    {
        switch (plan.Strategy)
        {
            case RetentionStrategy.Purge:
                return ("TRUE", null);

            case RetentionStrategy.SoftDelete:
            {
                var markerColumn = TptSqlPlanBuilder.ResolveTargetColumn(
                    target,
                    plan.Entity,
                    plan.MarkerPropertyName!
                );
                var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
                    markerColumn,
                    tableAlias: "t"
                );
                return ($"COALESCE(({notSoftDeleted.Sql}), FALSE)", notSoftDeleted.Parameter);
            }

            case RetentionStrategy.Anonymise:
            {
                var anonymisedAtColumn = TptSqlPlanBuilder.ResolveTargetColumn(
                    target,
                    plan.Entity,
                    plan.MarkerPropertyName!
                );
                var quoted = CohortHoldGuardSql.QuoteIdentifier(anonymisedAtColumn.ColumnName);
                return ($"(t.{quoted} IS NULL)", null);
            }

            default:
                throw new InvalidOperationException(
                    $"Unsupported retention strategy '{plan.Strategy}'."
                );
        }
    }

    private static (string IsEligibleSql, NpgsqlParameter? Parameter) BuildTptEligibility(
        PreviewWorkPlan plan,
        TptSqlPlan tptPlan
    )
    {
        switch (plan.Strategy)
        {
            case RetentionStrategy.Purge:
                return ("TRUE", null);

            case RetentionStrategy.SoftDelete:
            {
                var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
                    tptPlan.MarkerColumn!,
                    tableAlias: tptPlan.MarkerAlias
                );
                return ($"COALESCE(({notSoftDeleted.Sql}), FALSE)", notSoftDeleted.Parameter);
            }

            case RetentionStrategy.Anonymise:
            {
                var markerExpr = tptPlan.MarkerExpr
                    ?? throw new InvalidOperationException(
                        $"Property '{plan.MarkerPropertyName}' is not mapped on entity '{plan.Entity.EntityType.Name}'."
                    );
                return ($"({markerExpr} IS NULL)", null);
            }

            default:
                throw new InvalidOperationException(
                    $"Unsupported retention strategy '{plan.Strategy}'."
                );
        }
    }

    private static string BuildTptDescendantLeftJoinClause(
        SweepRowSource rowSource,
        SortedSet<int>? descendantIndices
    )
    {
        if (descendantIndices is not { Count: > 0 } || rowSource.TptHierarchy is not { } hierarchy)
        {
            return string.Empty;
        }

        var joins = new List<string>(descendantIndices.Count);
        foreach (var descIdx in descendantIndices)
        {
            var desc = hierarchy.OwnedDescendantTables[descIdx];
            var alias = $"d{descIdx.ToString(CultureInfo.InvariantCulture)}";
            var joinCond = TptSqlPlanBuilder.BuildTptPkJoin(
                alias,
                desc.PrimaryKeyColumns,
                rowSource.QuotedPkOnT
            );
            joins.Add(
                $"LEFT JOIN {PostgresBatchSweepEngine.QualifyTable(desc.Schema, desc.TableName)} {alias} ON {joinCond}"
            );
        }

        return string.Join("\n", joins);
    }

    private static PreviewWorkPlan UnpackWorkItem(RetentionWorkItem item) =>
        item switch
        {
            PurgeRetentionWorkItem purge => new PreviewWorkPlan(
                Entity: purge.WorkItem.Entity,
                Strategy: RetentionStrategy.Purge,
                EffectiveCutoffUtc: purge.WorkItem.EffectiveCutoffUtc,
                EffectiveCutoffDate: purge.WorkItem.EffectiveCutoffDate,
                MarkerPropertyName: null,
                BlockingGraphs: purge.WorkItem.BlockingGraphs,
                ErasureFilter: purge.WorkItem.ErasureFilter,
                TimeZone: purge.WorkItem.TimeZone
            ),
            SoftDeleteRetentionWorkItem softDelete => new PreviewWorkPlan(
                Entity: softDelete.WorkItem.Entity,
                Strategy: RetentionStrategy.SoftDelete,
                EffectiveCutoffUtc: softDelete.WorkItem.EffectiveCutoffUtc,
                EffectiveCutoffDate: softDelete.WorkItem.EffectiveCutoffDate,
                MarkerPropertyName: softDelete.WorkItem.MarkerPropertyName,
                BlockingGraphs: null,
                ErasureFilter: null,
                TimeZone: softDelete.WorkItem.TimeZone
            ),
            AnonymiseRetentionWorkItem anonymise => new PreviewWorkPlan(
                Entity: anonymise.WorkItem.Entity,
                Strategy: RetentionStrategy.Anonymise,
                EffectiveCutoffUtc: anonymise.WorkItem.EffectiveCutoffUtc,
                EffectiveCutoffDate: anonymise.WorkItem.EffectiveCutoffDate,
                MarkerPropertyName: anonymise.WorkItem.AnonymisedAtPropertyName,
                BlockingGraphs: null,
                ErasureFilter: anonymise.WorkItem.ErasureFilter,
                TimeZone: anonymise.WorkItem.TimeZone
            ),
            _ => throw new InvalidOperationException(
                $"Unsupported retention work item '{item.GetType().FullName}'."
            ),
        };

    private static EntityPreviewCount ZeroCount(
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid? scopedTenantId
    ) =>
        new(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: scopedTenantId,
            Strategy: strategy,
            WouldAffect: 0,
            HeldCount: 0,
            CurrentlyBlockedCount: 0,
            SkippedCount: 0,
            NullAnchorCount: 0,
            RetainedCount: 0
        );

    private static EntityPreviewCount ToEntityPreviewCount(
        RetainedEntityMetadata entity,
        RetentionStrategy strategy,
        Guid? scopedTenantId,
        TablePreviewTotals totals
    ) =>
        new(
            EntityType: entity.EntityType,
            Category: entity.Category,
            TenantId: scopedTenantId,
            Strategy: strategy,
            WouldAffect: totals.WouldAffect,
            HeldCount: totals.HeldCount,
            CurrentlyBlockedCount: totals.CurrentlyBlockedCount,
            SkippedCount: totals.SkippedCount,
            NullAnchorCount: totals.NullAnchorCount,
            RetainedCount: totals.RetainedCount
        );

    private sealed record PreviewWorkPlan(
        RetainedEntityMetadata Entity,
        RetentionStrategy Strategy,
        DateTimeOffset EffectiveCutoffUtc,
        DateOnly EffectiveCutoffDate,
        string? MarkerPropertyName,
        IReadOnlyList<BlockingForeignKeyGraph>? BlockingGraphs,
        ErasureFilter? ErasureFilter,
        TimeZoneInfo? TimeZone
    );

    private readonly record struct TablePreviewTotals(
        long WouldAffect,
        long HeldCount,
        long CurrentlyBlockedCount,
        long SkippedCount,
        long NullAnchorCount,
        long RetainedCount
    )
    {
        public static readonly TablePreviewTotals Zero = new(0, 0, 0, 0, 0, 0);

        public TablePreviewTotals Add(TablePreviewTotals other) =>
            new(
                WouldAffect + other.WouldAffect,
                HeldCount + other.HeldCount,
                CurrentlyBlockedCount + other.CurrentlyBlockedCount,
                SkippedCount + other.SkippedCount,
                NullAnchorCount + other.NullAnchorCount,
                RetainedCount + other.RetainedCount
            );
    }
}
