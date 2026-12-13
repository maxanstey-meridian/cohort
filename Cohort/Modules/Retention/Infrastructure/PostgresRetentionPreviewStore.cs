using Cohort.Domain;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

/// <summary>
/// Read-only PostgreSQL preview store that projects per-entity sweep and erasure counts in a
/// single <c>SELECT COUNT(*) FILTER (...)</c> query per physical table (or TPT hierarchy) and
/// short-circuits erasure readiness checks with <c>LIMIT 1</c> queries, with zero row locks, zero
/// writes, and zero side effects.
/// </summary>
internal sealed class PostgresRetentionPreviewStore(
    ICohortDbContextAccessor dbContextAccessor,
    IHoldSqlContract holdSqlContract
) : IRetentionPreviewStore
{
    private const string PreviewCountSelectClause = """
        SELECT
            COUNT(*) FILTER (WHERE s.is_eligible AND s.is_due AND NOT h.is_held AND NOT b.is_blocked),
            COUNT(*) FILTER (WHERE s.is_eligible AND s.is_due AND h.is_held),
            COUNT(*) FILTER (WHERE s.is_eligible AND s.is_due AND NOT h.is_held AND b.is_blocked),
            COUNT(*) FILTER (WHERE NOT s.is_eligible),
            COUNT(*) FILTER (WHERE s.is_eligible AND s.is_null_anchor),
            COUNT(*) FILTER (WHERE s.is_eligible AND s.is_retained)
        """;

    private const string FirstBlockerSelectClause = """
        SELECT CASE
            WHEN s.is_retained THEN 1
            WHEN h.is_held THEN 2
            ELSE 3
        END
        """;

    private const string FirstBlockerWherePredicate =
        "s.is_eligible AND (s.is_retained OR (s.is_due AND (h.is_held OR b.is_blocked)))";

    public Task<EntityPreviewCount> PreviewEntityAsync(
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
        return PostgresBatchSweepEngine.ExecuteEntityAsync(
            dbContextAccessor,
            plan.Entity,
            tenantId,
            zeroTotals: TablePreviewTotals.Zero,
            addTotals: static (acc, next) => acc.Add(next),
            buildResult: (scopedTenantId, totals) =>
                ToEntityPreviewCount(plan.Entity, plan.Strategy, scopedTenantId, totals),
            executeSingleTableAsync: (dbContext, lease, target, tphFilter, scopedTenantId, ct) =>
                PreviewSingleTableAsync(
                    lease.Connection,
                    GetCurrentTransaction(dbContext),
                    cohortSchema,
                    asOf,
                    plan,
                    target,
                    tphFilter,
                    scopedTenantId,
                    ct
                ),
            executeTptAsync: (dbContext, lease, scopedTenantId, ct) =>
                PreviewTptEntityAsync(
                    lease.Connection,
                    GetCurrentTransaction(dbContext),
                    cohortSchema,
                    asOf,
                    plan,
                    scopedTenantId,
                    ct
                ),
            cancellationToken
        );
    }

    public Task<ErasureBlockReason> FindFirstBlockerAsync(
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
        return PostgresBatchSweepEngine.ExecuteEntityAsync(
            dbContextAccessor,
            plan.Entity,
            tenantId,
            zeroTotals: ErasureBlockReason.None,
            addTotals: static (acc, next) => acc != ErasureBlockReason.None ? acc : next,
            buildResult: static (_, reason) => reason,
            executeSingleTableAsync: (dbContext, lease, target, tphFilter, scopedTenantId, ct) =>
                FindFirstBlockerSingleTableAsync(
                    lease.Connection,
                    GetCurrentTransaction(dbContext),
                    cohortSchema,
                    asOf,
                    plan,
                    target,
                    tphFilter,
                    scopedTenantId,
                    ct
                ),
            executeTptAsync: (dbContext, lease, scopedTenantId, ct) =>
                FindFirstBlockerTptEntityAsync(
                    lease.Connection,
                    GetCurrentTransaction(dbContext),
                    cohortSchema,
                    asOf,
                    plan,
                    scopedTenantId,
                    ct
                ),
            cancellationToken,
            shouldStop: static reason => reason != ErasureBlockReason.None
        );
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
        var prepared = TryPrepareSingleTable(plan, target, tphFilter, scopedTenantId);
        if (prepared is null)
        {
            return Task.FromResult(TablePreviewTotals.Zero);
        }

        return ExecutePreviewQueryAsync(
            connection,
            transaction,
            cohortSchema,
            asOf,
            plan,
            prepared,
            scopedTenantId,
            cancellationToken
        );
    }

    private Task<ErasureBlockReason> FindFirstBlockerSingleTableAsync(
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
        var prepared = TryPrepareSingleTable(plan, target, tphFilter, scopedTenantId);
        if (prepared is null)
        {
            return Task.FromResult(ErasureBlockReason.None);
        }

        return ExecuteFirstBlockerQueryAsync(
            connection,
            transaction,
            cohortSchema,
            asOf,
            plan,
            prepared,
            scopedTenantId,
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
        var prepared = PrepareTpt(plan, scopedTenantId);
        var totals = await ExecutePreviewQueryAsync(
                connection,
                transaction,
                cohortSchema,
                asOf,
                plan,
                prepared,
                scopedTenantId,
                cancellationToken
            )
            .ConfigureAwait(false);

        return ToEntityPreviewCount(plan.Entity, plan.Strategy, scopedTenantId, totals);
    }

    private Task<ErasureBlockReason> FindFirstBlockerTptEntityAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var prepared = PrepareTpt(plan, scopedTenantId);
        return ExecuteFirstBlockerQueryAsync(
            connection,
            transaction,
            cohortSchema,
            asOf,
            plan,
            prepared,
            scopedTenantId,
            cancellationToken
        );
    }

    private static PreparedPreviewQuery? TryPrepareSingleTable(
        PreviewWorkPlan plan,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId
    )
    {
        var entity = plan.Entity;
        if (
            !PostgresBatchSweepEngine.TryFilterErasureFilterForTarget(
                entity,
                target,
                plan.ErasureFilter,
                nameof(plan),
                out var effectiveErasureFilter
            )
        )
        {
            return null;
        }

        var rowSource = SweepRowSource.ForSingleTable(entity, target, tphFilter, scopedTenantId);
        var markerColumn = plan.MarkerPropertyName is not null
            ? TptSqlPlanBuilder.ResolveTargetColumn(target, entity, plan.MarkerPropertyName)
            : null;
        var (isEligibleSql, eligibilityParameter) = BuildEligibility(
            plan,
            markerColumn,
            markerAlias: "t"
        );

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

        return new PreparedPreviewQuery(
            rowSource,
            effectiveErasureFilter,
            isEligibleSql,
            eligibilityParameter,
            blockingClause,
            TptBlockingDescendants: null
        );
    }

    private static PreparedPreviewQuery PrepareTpt(PreviewWorkPlan plan, Guid? scopedTenantId)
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
        var (isEligibleSql, eligibilityParameter) = BuildEligibility(
            plan,
            tptPlan.MarkerColumn,
            tptPlan.MarkerAlias
        );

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

        return new PreparedPreviewQuery(
            rowSource,
            plan.ErasureFilter,
            isEligibleSql,
            eligibilityParameter,
            blockingClause,
            blockingDescendants
        );
    }

    private async Task<TablePreviewTotals> ExecutePreviewQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        PreparedPreviewQuery prepared,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = CreateQueryCommand(
            connection,
            transaction,
            cohortSchema,
            asOf,
            plan,
            prepared,
            scopedTenantId,
            PreviewCountSelectClause
        );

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

    private async Task<ErasureBlockReason> ExecuteFirstBlockerQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        PreparedPreviewQuery prepared,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = CreateQueryCommand(
            connection,
            transaction,
            cohortSchema,
            asOf,
            plan,
            prepared,
            scopedTenantId,
            FirstBlockerSelectClause,
            extraWherePredicate: FirstBlockerWherePredicate,
            suffixClause: "LIMIT 1"
        );

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return ErasureBlockReason.None;
        }

        return reader.GetInt32(0) switch
        {
            1 => ErasureBlockReason.LegalMinRetained,
            2 => ErasureBlockReason.Held,
            3 => ErasureBlockReason.ForeignKeyBlocked,
            var code => throw new InvalidOperationException(
                $"Unexpected erasure blocker code '{code}'."
            ),
        };
    }

    private NpgsqlCommand CreateQueryCommand(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        DateTimeOffset asOf,
        PreviewWorkPlan plan,
        PreparedPreviewQuery prepared,
        Guid? scopedTenantId,
        string selectClause,
        string? extraWherePredicate = null,
        string? suffixClause = null
    )
    {
        var rowSource = prepared.RowSource;
        var erasureFilter = prepared.EffectiveErasureFilter;
        var blockingClause = prepared.BlockingClause;
        var entity = rowSource.Entity;
        var predicates = new List<string>(5 + rowSource.ExcludedPredicates.Count);
        IReadOnlyList<NpgsqlParameter>? subjectParameters = null;
        SortedSet<int>? descendantIndices = prepared.TptBlockingDescendants is not null
            ? new SortedSet<int>(prepared.TptBlockingDescendants)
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

        var descendantLeftJoinClause = PostgresBatchSweepEngine.BuildTptDescendantLeftJoinClause(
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

        if (!string.IsNullOrEmpty(extraWherePredicate))
        {
            predicates.Add(extraWherePredicate);
        }

        var whereClause =
            predicates.Count > 0 ? $"WHERE {string.Join(" AND ", predicates)}" : string.Empty;

        var includeCutoffParameter = erasureFilter is null || erasureFilter.HasLegalMinCutoff;
        var isNullAnchorSql = erasureFilter is not null
            ? "FALSE"
            : $"({rowSource.AnchorExpr} IS NULL)";
        var isRetainedSql = erasureFilter switch
        {
            null => $"({rowSource.AnchorExpr} IS NOT NULL AND {rowSource.AnchorExpr} > @cutoff)",
            { HasLegalMinCutoff: true } =>
                $"({rowSource.AnchorExpr} IS NULL OR {rowSource.AnchorExpr} > @cutoff)",
            _ => "FALSE",
        };
        var isDueSql = erasureFilter switch
        {
            null or { HasLegalMinCutoff: true } =>
                $"({rowSource.AnchorExpr} IS NOT NULL AND {rowSource.AnchorExpr} <= @cutoff)",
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

        var trailingClause = string.IsNullOrEmpty(suffixClause) ? ";" : $"\n{suffixClause};";

        var sql = $"""
            {selectClause}
            FROM {rowSource.QualifiedOwningTable} t
            {rowSource.AncestorJoinClause}
            {descendantLeftJoinClause}
            CROSS JOIN LATERAL (
                SELECT
                    {prepared.IsEligibleSql},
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
            {whereClause}{trailingClause}
            """;

        var cmd = new NpgsqlCommand(sql, connection, transaction);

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

        if (prepared.EligibilityParameter is not null)
        {
            cmd.Parameters.Add(prepared.EligibilityParameter);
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

        return cmd;
    }

    private static NpgsqlTransaction? GetCurrentTransaction(DbContext dbContext) =>
        dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

    private static (string IsEligibleSql, NpgsqlParameter? Parameter) BuildEligibility(
        PreviewWorkPlan plan,
        ColumnMetadata? markerColumn,
        string? markerAlias
    )
    {
        switch (plan.Strategy)
        {
            case RetentionStrategy.Purge:
                return ("TRUE", null);

            case RetentionStrategy.SoftDelete:
            {
                var column = markerColumn
                    ?? throw new InvalidOperationException(
                        $"Property '{plan.MarkerPropertyName}' is not mapped on entity '{plan.Entity.EntityType.Name}'."
                    );
                var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
                    column,
                    tableAlias: markerAlias
                );
                return ($"COALESCE(({notSoftDeleted.Sql}), FALSE)", notSoftDeleted.Parameter);
            }

            case RetentionStrategy.Anonymise:
            {
                var column = markerColumn
                    ?? throw new InvalidOperationException(
                        $"Property '{plan.MarkerPropertyName}' is not mapped on entity '{plan.Entity.EntityType.Name}'."
                    );
                var quoted = CohortHoldGuardSql.QuoteIdentifier(column.ColumnName);
                var markerExpr = markerAlias is not null ? $"{markerAlias}.{quoted}" : quoted;
                return ($"({markerExpr} IS NULL)", null);
            }

            default:
                throw new InvalidOperationException(
                    $"Unsupported retention strategy '{plan.Strategy}'."
                );
        }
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

    private sealed record PreparedPreviewQuery(
        SweepRowSource RowSource,
        ErasureFilter? EffectiveErasureFilter,
        string IsEligibleSql,
        NpgsqlParameter? EligibilityParameter,
        BlockingSqlClause? BlockingClause,
        SortedSet<int>? TptBlockingDescendants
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
