using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresAnonymiseBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    RetentionStepBatchExecutor stepExecutor
) : IAnonymiseBatchStore
{
    public Task<EntitySweepCount> ExecuteEntityAsync(
        string cohortSchema,
        Guid runId,
        Guid? tenantId,
        DateTimeOffset asOf,
        AnonymiseEntityWorkItem item,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(item);

        return PostgresBatchSweepEngine.ExecuteEntityAsync(
            dbContextAccessor,
            item.Entity,
            RetentionStrategy.Anonymise,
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
        AnonymiseEntityWorkItem item,
        PhysicalTableTarget target,
        TphFilterMetadata? tphFilter,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        var asOfUtc = asOf.ToUniversalTime();
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);
        var anonymisedAtColumn = TptSqlPlanBuilder.ResolveTargetColumn(
            target,
            entity,
            item.AnonymisedAtPropertyName
        );
        var quotedAnonymisedAt = CohortHoldGuardSql.QuoteIdentifier(anonymisedAtColumn.ColumnName);
        var eligibility = new EligibilityPredicate(Sql: $"t.{quotedAnonymisedAt} IS NULL");

        var tablePlan = BuildSingleTableUpdatePlan(item, target, asOf);
        var perRowCount = tablePlan.PerRowFactorySlots.Count;
        int? batchSizeOverride =
            perRowCount > 0
                ? Math.Min(
                    options.BatchSize,
                    Math.Max(
                        1,
                        PostgresBatchSweepEngine.MaxParametersPerValuesMutationStatement
                            / (3 + perRowCount)
                    )
                )
                : null;

        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);
        var (originalValueSlots, originalSlotByFactorySlot, extraSelectExpressions) =
            CollectOriginalValueSelections([tablePlan]);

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
                // Statement 2a: fresh READ COMMITTED snapshot over locked rows excluding held rows
                // and reading original column values for surviving PerRowWithOriginalValue slots.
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
                        extraSelectExpressions: extraSelectExpressions,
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

                var resolvedStaticAssignments = ResolveTableStaticAssignments(
                    entity.EntityType,
                    tablePlan,
                    asOf,
                    scopedTenantId
                );
                var preparedRows = PreparePerRowValues(
                    entity.EntityType,
                    [tablePlan],
                    perRowCount,
                    classification.EligibleRows,
                    originalValueSlots,
                    originalSlotByFactorySlot,
                    asOf,
                    scopedTenantId
                );

                var confirmedKeys = await ExecuteSingleTableUpdateAsync(
                        unitOfWork.Connection,
                        unitOfWork.Transaction,
                        qualifiedTable,
                        preparedRows,
                        resolvedStaticAssignments,
                        tablePlan.PerRowFactorySlots,
                        item.TimeZone,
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
                        RetentionStrategy.Anonymise,
                        runId,
                        scopedTenantId,
                        asOf,
                        confirmedKeys,
                        static key => key,
                        loadedEntities,
                        ct,
                        recordRowKeys: item.RecordRowKeys
                    )
                    .ConfigureAwait(false);

                return new BatchMutationResult(confirmedKeys.Length, classification.HeldCount);
            },
            cancellationToken,
            batchSizeOverride: batchSizeOverride,
            erasureFilter: item.ErasureFilter,
            timeZone: item.TimeZone
        );
    }

    private Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        AnonymiseEntityWorkItem item,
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
            markerPropertyName: item.AnonymisedAtPropertyName
        );
        var markerExpr = plan.MarkerExpr
            ?? throw new InvalidOperationException(
                $"Property '{item.AnonymisedAtPropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
            );
        var eligibility = new EligibilityPredicate(Sql: $"{markerExpr} IS NULL");

        var tablePlans = BuildTptUpdatePlans(entity, hierarchy, item, asOf);
        var maxPerRowSlots = 0;
        var totalPerRowSlots = 0;
        for (var t = 0; t < tablePlans.Count; t++)
        {
            var slotCount = tablePlans[t].PerRowFactorySlots.Count;
            if (slotCount > maxPerRowSlots)
            {
                maxPerRowSlots = slotCount;
            }

            totalPerRowSlots += slotCount;
        }

        var (originalValueSlots, originalSlotByFactorySlot, extraSelectExpressions) =
            CollectOriginalValueSelections(tablePlans);

        int? batchSizeOverride =
            maxPerRowSlots > 0
                ? Math.Min(
                    options.BatchSize,
                    Math.Max(
                        1,
                        PostgresBatchSweepEngine.MaxParametersPerValuesMutationStatement
                            / (entity.PrimaryKeyColumns.Count + 1 + maxPerRowSlots)
                    )
                )
                : null;

        var hasSteps = stepExecutor.HasSteps(entity.EntityType);
        var classifyAncestorJoins =
            originalValueSlots.Count > 0 ? plan.ClassifyLeftJoinClause : null;

        return PostgresBatchSweepEngine.ExecuteTptEntityAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            hierarchy,
            RetentionStrategy.Anonymise,
            plan,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                // Statement 2a: fresh READ COMMITTED snapshot over locked TPT rows.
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
                        extraLeftJoinsClause: classifyAncestorJoins,
                        extraSelectExpressions: extraSelectExpressions,
                        cancellationToken: ct
                    )
                    .ConfigureAwait(false);

                if (classification.EligibleRows.Count == 0 || tablePlans.Count == 0)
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

                // Invoke surviving static factories once per batch, per table plan.
                var resolvedStaticByTable = new IReadOnlyList<(
                    ColumnMetadata Column,
                    ColumnAssignment Assignment
                )>[tablePlans.Count];
                for (var t = 0; t < tablePlans.Count; t++)
                {
                    resolvedStaticByTable[t] = ResolveTableStaticAssignments(
                        entity.EntityType,
                        tablePlans[t],
                        asOf,
                        scopedTenantId
                    );
                }

                // Pre-evaluate surviving per-row factories once per unheld row so each factory
                // runs once per row across multiple TPT tables and savepoint retries.
                var preparedRows = PreparePerRowValues(
                    entity.EntityType,
                    tablePlans,
                    totalPerRowSlots,
                    classification.EligibleRows,
                    originalValueSlots,
                    originalSlotByFactorySlot,
                    asOf,
                    scopedTenantId
                );

                var confirmedRows = await PostgresBatchSweepEngine
                    .ExecuteMultiTableTptWithSavepointAsync(
                        unitOfWork,
                        tablePlans.Count,
                        preparedRows,
                        static row => row.Row.RecordKey,
                        (tableIndex, candidateRows, innerCt) =>
                            UpdateTptTableByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                tablePlans[tableIndex].Target,
                                candidateRows,
                                resolvedStaticByTable[tableIndex],
                                tablePlans[tableIndex].PerRowFactorySlots,
                                item.TimeZone,
                                innerCt
                            ),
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
                        RetentionStrategy.Anonymise,
                        runId,
                        scopedTenantId,
                        asOf,
                        confirmedRows,
                        static row => row.Row.RecordKey,
                        loadedEntities,
                        ct,
                        recordRowKeys: item.RecordRowKeys
                    )
                    .ConfigureAwait(false);

                return new BatchMutationResult(confirmedRows.Count, classification.HeldCount);
            },
            cancellationToken,
            batchSizeOverride: batchSizeOverride,
            erasureFilter: item.ErasureFilter,
            timeZone: item.TimeZone
        );
    }

    private static async Task<string[]> ExecuteSingleTableUpdateAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string qualifiedTable,
        IReadOnlyList<PreparedAnonymiseRow> rows,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> staticAssignments,
        IReadOnlyList<ResolvedFactoryMember> perRowSlots,
        TimeZoneInfo timeZone,
        CancellationToken cancellationToken
    )
    {
        var perRowCount = perRowSlots.Count;
        var builtStaticSet =
            staticAssignments.Count > 0
                ? ColumnAssignmentSql.BuildSetClause(staticAssignments, "ca", timeZone)
                : null;

        if (perRowCount == 0)
        {
            var unheldOids = new string[rows.Count];
            var unheldCtids = new string[rows.Count];
            var unheldKeys = new string[rows.Count];
            for (var i = 0; i < rows.Count; i++)
            {
                var row = rows[i].Row;
                unheldOids[i] = row.TableOid;
                unheldCtids[i] = row.Ctid;
                unheldKeys[i] = row.RecordKey;
            }

            var sql = $"""
                WITH rows_to_update AS (
                    SELECT u.row_tableoid::oid AS row_tableoid,
                           u.row_ctid::tid AS row_ctid,
                           u.__cohort_record_key
                    FROM unnest(@unheldTableOids, @unheldCtids, @unheldKeys)
                        AS u(row_tableoid, row_ctid, __cohort_record_key)
                ),
                updated AS (
                    UPDATE {qualifiedTable} t
                    SET {builtStaticSet!.SetSql}
                    FROM rows_to_update v
                    WHERE t.tableoid = v.row_tableoid
                      AND t.ctid = v.row_ctid
                    RETURNING v.__cohort_record_key
                )
                SELECT COALESCE((SELECT array_agg(u.__cohort_record_key) FROM updated u), ARRAY[]::text[]);
                """;

            await using var cmd = new NpgsqlCommand(sql, connection, transaction);
            cmd.Parameters.Add(
                new NpgsqlParameter("unheldTableOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                {
                    Value = unheldOids,
                }
            );
            cmd.Parameters.Add(
                new NpgsqlParameter("unheldCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                {
                    Value = unheldCtids,
                }
            );
            cmd.Parameters.Add(
                new NpgsqlParameter("unheldKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                {
                    Value = unheldKeys,
                }
            );
            PostgresBatchSweepEngine.AddClonedParameters(cmd, builtStaticSet.Parameters);

            await using var staticReader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            return await staticReader.ReadAsync(cancellationToken).ConfigureAwait(false)
                ? staticReader.GetFieldValue<string[]>(0)
                : [];
        }

        var valueAliases = new List<string>(3 + perRowCount)
        {
            "row_tableoid",
            "row_ctid",
            "__cohort_record_key",
        };
        var setClauses = new List<string>(staticAssignments.Count + perRowCount);
        if (builtStaticSet is not null)
        {
            setClauses.Add(builtStaticSet.SetSql);
        }

        for (var p = 0; p < perRowCount; p++)
        {
            var alias = $"f{p.ToString(CultureInfo.InvariantCulture)}";
            valueAliases.Add(alias);
            var quotedCol = CohortHoldGuardSql.QuoteIdentifier(perRowSlots[p].Column.ColumnName);
            setClauses.Add($"{quotedCol} = v.{alias}");
        }

        var rowTuples = new string[rows.Count];
        await using var updateCmd = new NpgsqlCommand
        {
            Connection = connection,
            Transaction = transaction,
        };

        for (var r = 0; r < rows.Count; r++)
        {
            var prepared = rows[r];
            var row = prepared.Row;
            var rStr = r.ToString(CultureInfo.InvariantCulture);
            var oidParam = $"r{rStr}_oid";
            var ctidParam = $"r{rStr}_ctid";
            var keyParam = $"r{rStr}_key";

            updateCmd.Parameters.Add(
                new NpgsqlParameter(oidParam, NpgsqlDbType.Text) { Value = row.TableOid }
            );
            updateCmd.Parameters.Add(
                new NpgsqlParameter(ctidParam, NpgsqlDbType.Text) { Value = row.Ctid }
            );
            updateCmd.Parameters.Add(
                new NpgsqlParameter(keyParam, NpgsqlDbType.Text) { Value = row.RecordKey }
            );

            var tupleParts = new string[3 + perRowCount];
            tupleParts[0] = $"@{oidParam}::oid";
            tupleParts[1] = $"@{ctidParam}::tid";
            tupleParts[2] = $"@{keyParam}";

            for (var p = 0; p < perRowCount; p++)
            {
                var slot = perRowSlots[p];
                var generatedValue = prepared.PerRowValues[slot.PerRowSlot];
                var valParam = $"r{rStr}_f{p.ToString(CultureInfo.InvariantCulture)}";
                updateCmd.Parameters.Add(
                    ColumnAssignmentSql.CreateNullableTypedParameter(
                        slot.Column,
                        valParam,
                        generatedValue,
                        timeZone
                    )
                );
                tupleParts[3 + p] = FormatValuesParameterExpression(
                    valParam,
                    slot.Column,
                    generatedValue
                );
            }

            rowTuples[r] = $"({string.Join(", ", tupleParts)})";
        }

        if (builtStaticSet is not null)
        {
            PostgresBatchSweepEngine.AddClonedParameters(updateCmd, builtStaticSet.Parameters);
        }

        updateCmd.CommandText = $"""
            WITH rows_to_update({string.Join(", ", valueAliases)}) AS (
                VALUES
                    {string.Join(",\n", rowTuples)}
            ),
            updated AS (
                UPDATE {qualifiedTable} t
                SET {string.Join(", ", setClauses)}
                FROM rows_to_update v
                WHERE t.tableoid = v.row_tableoid
                  AND t.ctid = v.row_ctid
                RETURNING v.__cohort_record_key
            )
            SELECT COALESCE((SELECT array_agg(u.__cohort_record_key) FROM updated u), ARRAY[]::text[]);
            """;

        await using var reader = await updateCmd
            .ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            ? reader.GetFieldValue<string[]>(0)
            : [];
    }

    private static async Task<HashSet<string>> UpdateTptTableByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        IReadOnlyList<PreparedAnonymiseRow> rows,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> staticAssignments,
        IReadOnlyList<ResolvedFactoryMember> perRowSlots,
        TimeZoneInfo timeZone,
        CancellationToken cancellationToken
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var perRowCount = perRowSlots.Count;
        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);

        var valueColAliases = new List<string>(pkCount + 1 + perRowCount);
        var joinParts = new string[pkCount];
        for (var c = 0; c < pkCount; c++)
        {
            var alias = $"k{c.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases.Add(alias);
            joinParts[c] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = v.{alias}";
        }

        valueColAliases.Add("__cohort_record_key");

        var setClauses = new List<string>(staticAssignments.Count + perRowCount);
        var builtStaticSet =
            staticAssignments.Count > 0
                ? ColumnAssignmentSql.BuildSetClause(staticAssignments, "ca", timeZone)
                : null;
        if (builtStaticSet is not null)
        {
            setClauses.Add(builtStaticSet.SetSql);
        }

        for (var p = 0; p < perRowCount; p++)
        {
            var alias = $"f{p.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases.Add(alias);
            setClauses.Add(
                $"{CohortHoldGuardSql.QuoteIdentifier(perRowSlots[p].Column.ColumnName)} = v.{alias}"
            );
        }

        var staticParamCount = builtStaticSet?.Parameters.Count ?? 0;
        var paramsPerRow = pkCount + 1 + perRowCount;
        var maxRowsPerChunk = Math.Max(
            1,
            (PostgresBatchSweepEngine.MaxParametersPerValuesMutationStatement - staticParamCount)
                / paramsPerRow
        );

        var setSql = string.Join(", ", setClauses);
        var valueColAliasesSql = string.Join(", ", valueColAliases);
        var whereSql = string.Join(" AND ", joinParts);
        var confirmedKeys = new HashSet<string>(rows.Count, StringComparer.Ordinal);

        for (var offset = 0; offset < rows.Count; offset += maxRowsPerChunk)
        {
            var chunkSize = Math.Min(maxRowsPerChunk, rows.Count - offset);
            await using var cmd = new NpgsqlCommand
            {
                Connection = connection,
                Transaction = transaction,
            };

            var rowTuples = new string[chunkSize];
            for (var r = 0; r < chunkSize; r++)
            {
                var prepared = rows[offset + r];
                var row = prepared.Row;
                var rStr = r.ToString(CultureInfo.InvariantCulture);
                var tupleParts = new string[paramsPerRow];

                for (var c = 0; c < pkCount; c++)
                {
                    var paramName = $"p{rStr}_{c.ToString(CultureInfo.InvariantCulture)}";
                    tupleParts[c] = $"@{paramName}";
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateProviderParameter(
                            pkColumns[c],
                            paramName,
                            row.PkValues[c]
                        )
                    );
                }

                var keyParam = $"k{rStr}_key";
                tupleParts[pkCount] = $"@{keyParam}";
                cmd.Parameters.Add(
                    new NpgsqlParameter(keyParam, NpgsqlDbType.Text) { Value = row.RecordKey }
                );

                for (var p = 0; p < perRowCount; p++)
                {
                    var slot = perRowSlots[p];
                    var generatedValue = prepared.PerRowValues[slot.PerRowSlot];
                    var valParam = $"f{rStr}_{p.ToString(CultureInfo.InvariantCulture)}";
                    cmd.Parameters.Add(
                        ColumnAssignmentSql.CreateNullableTypedParameter(
                            slot.Column,
                            valParam,
                            generatedValue,
                            timeZone
                        )
                    );
                    tupleParts[pkCount + 1 + p] = FormatValuesParameterExpression(
                        valParam,
                        slot.Column,
                        generatedValue
                    );
                }

                rowTuples[r] = $"({string.Join(", ", tupleParts)})";
            }

            if (builtStaticSet is not null)
            {
                PostgresBatchSweepEngine.AddClonedParameters(cmd, builtStaticSet.Parameters);
            }

            cmd.CommandText = $"""
                UPDATE {qualifiedTable} t
                SET {setSql}
                FROM (VALUES {string.Join(", ", rowTuples)}) AS v({valueColAliasesSql})
                WHERE {whereSql}
                RETURNING v.__cohort_record_key;
                """;

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                confirmedKeys.Add(reader.GetString(0));
            }
        }

        return confirmedKeys;
    }

    private static (
        List<OriginalValueSelection> Slots,
        Dictionary<int, int> SlotByFactorySlot,
        IReadOnlyList<string>? SelectExpressions
    ) CollectOriginalValueSelections(IReadOnlyList<TableUpdatePlan> tablePlans)
    {
        var originalValueSlots = new List<OriginalValueSelection>();
        for (var t = 0; t < tablePlans.Count; t++)
        {
            var tp = tablePlans[t];
            for (var s = 0; s < tp.PerRowFactorySlots.Count; s++)
            {
                var slot = tp.PerRowFactorySlots[s];
                if (slot.ExecutionMode == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue)
                {
                    originalValueSlots.Add(
                        new OriginalValueSelection(
                            slot.Column,
                            $"{tp.TableAlias}.{CohortHoldGuardSql.QuoteIdentifier(slot.Column.ColumnName)}",
                            slot.PerRowSlot
                        )
                    );
                }
            }
        }

        var originalSlotByFactorySlot = new Dictionary<int, int>(originalValueSlots.Count);
        string[]? selectExpressions =
            originalValueSlots.Count > 0 ? new string[originalValueSlots.Count] : null;
        for (var i = 0; i < originalValueSlots.Count; i++)
        {
            originalSlotByFactorySlot[originalValueSlots[i].PerRowSlot] = i;
            selectExpressions![i] = originalValueSlots[i].SelectExpr;
        }

        return (originalValueSlots, originalSlotByFactorySlot, selectExpressions);
    }

    private static PreparedAnonymiseRow[] PreparePerRowValues(
        Type entityType,
        IReadOnlyList<TableUpdatePlan> tablePlans,
        int totalPerRowSlots,
        IReadOnlyList<ClassifiedLockedRow> eligibleRows,
        IReadOnlyList<OriginalValueSelection> originalValueSlots,
        Dictionary<int, int> originalSlotByFactorySlot,
        DateTimeOffset asOf,
        Guid? scopedTenantId
    )
    {
        var preparedRows = new PreparedAnonymiseRow[eligibleRows.Count];
        for (var r = 0; r < eligibleRows.Count; r++)
        {
            var row = eligibleRows[r];
            var perRowValues =
                totalPerRowSlots > 0 ? new object?[totalPerRowSlots] : Array.Empty<object?>();
            if (totalPerRowSlots > 0)
            {
                for (var t = 0; t < tablePlans.Count; t++)
                {
                    var perRowSlots = tablePlans[t].PerRowFactorySlots;
                    for (var s = 0; s < perRowSlots.Count; s++)
                    {
                        var slot = perRowSlots[s];
                        object? originalValue = null;
                        if (
                            slot.ExecutionMode
                            == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                        )
                        {
                            var origIndex = originalSlotByFactorySlot[slot.PerRowSlot];
                            var rawOriginal = row.ExtraValues[origIndex];
                            originalValue = rawOriginal is null
                                ? null
                                : ConvertOriginalValueFromProvider(
                                    originalValueSlots[origIndex].Column,
                                    rawOriginal
                                );
                        }

                        perRowValues[slot.PerRowSlot] = slot.Factory.Create(
                            new AnonymiseValueContext(
                                entityType,
                                slot.Member.PropertyName,
                                originalValue,
                                asOf,
                                scopedTenantId
                            )
                        );
                    }
                }
            }

            preparedRows[r] = new PreparedAnonymiseRow(row, perRowValues);
        }

        return preparedRows;
    }

    private static TableUpdatePlan BuildSingleTableUpdatePlan(
        AnonymiseEntityWorkItem item,
        PhysicalTableTarget target,
        DateTimeOffset asOf
    )
    {
        var entity = item.Entity;
        var tables = new[] { new TableBucket(target, "t") };
        var plans = BuildDeduplicatedTablePlans(
            entity,
            item,
            asOf,
            tables,
            resolveProperty: propertyName =>
                (0, TptSqlPlanBuilder.ResolveTargetColumn(target, entity, propertyName)),
            markerTableIndex: 0
        );
        return plans[0];
    }

    private static List<TableUpdatePlan> BuildTptUpdatePlans(
        RetainedEntityMetadata entity,
        TptHierarchyMetadata hierarchy,
        AnonymiseEntityWorkItem item,
        DateTimeOffset asOf
    )
    {
        var owningTarget = new PhysicalTableTarget(
            entity.Schema!,
            entity.TableName!,
            entity.PrimaryKeyColumns,
            AnchorColumn: null,
            TenantColumn: null
        );
        var tables = new TableBucket[1 + hierarchy.AncestorTables.Count];
        tables[0] = new TableBucket(owningTarget, "t");
        var tableIndexByKey = new Dictionary<(string Schema, string Table), int>(
            tables.Length,
            SchemaTableComparer.Instance
        )
        {
            [(owningTarget.Schema, owningTarget.TableName)] = 0,
        };

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            var alias = $"a{i.ToString(CultureInfo.InvariantCulture)}";
            tables[i + 1] = new TableBucket(ancestor, alias);
            tableIndexByKey[(ancestor.Schema, ancestor.TableName)] = i + 1;
        }

        (int TableIndex, ColumnMetadata Column) ResolveTptProperty(string propertyName)
        {
            if (!entity.MappedProperties.TryGetValue(propertyName, out var prop))
            {
                throw new InvalidOperationException(
                    $"Property '{propertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                );
            }

            var schema = prop.TableSchema ?? entity.Schema!;
            var tableName = prop.TableName ?? entity.TableName!;
            // Validate via TptSqlPlanBuilder.ResolveTptTableAlias so unmatched tables throw.
            _ = TptSqlPlanBuilder.ResolveTptTableAlias(entity, hierarchy, schema, tableName);
            return (tableIndexByKey[(schema, tableName)], prop.Column);
        }

        var (markerTableIndex, _) = ResolveTptProperty(item.AnonymisedAtPropertyName);
        return BuildDeduplicatedTablePlans(
            entity,
            item,
            asOf,
            tables,
            ResolveTptProperty,
            markerTableIndex
        );
    }

    private static List<TableUpdatePlan> BuildDeduplicatedTablePlans(
        RetainedEntityMetadata entity,
        AnonymiseEntityWorkItem item,
        DateTimeOffset asOf,
        TableBucket[] tables,
        Func<string, (int TableIndex, ColumnMetadata Column)> resolveProperty,
        int markerTableIndex
    )
    {
        // Collect raw entries in last-writer-wins order:
        // [Anonymise]/[AnonymiseWith] -> [RetentionAnonymisedAt] -> item.HookAssignments.
        // Deduplicate per (TableIndex, ColumnName) BEFORE resolving or invoking any factory.
        var rawByTable = new List<RawColumnUpdate>[tables.Length];
        for (var i = 0; i < tables.Length; i++)
        {
            rawByTable[i] = [];
        }

        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            var (tableIndex, column) = resolveProperty(member.PropertyName);
            if (member.Kind == AnonymiseMemberKind.BuiltIn)
            {
                rawByTable[tableIndex]
                    .Add(
                        new RawColumnUpdate(
                            column,
                            BuildBuiltInAssignment(member),
                            FactoryMember: null
                        )
                    );
            }
            else if (member.Kind == AnonymiseMemberKind.Factory)
            {
                rawByTable[tableIndex].Add(new RawColumnUpdate(column, Assignment: null, member));
            }
        }

        var (stampTableIndex, stampColumn) = resolveProperty(item.AnonymisedAtPropertyName);
        rawByTable[stampTableIndex]
            .Add(
                new RawColumnUpdate(
                    stampColumn,
                    new ColumnAssignment.Set(item.AnonymisedAtPropertyName, asOf),
                    FactoryMember: null
                )
            );

        for (var i = 0; i < item.HookAssignments.Count; i++)
        {
            var hook = item.HookAssignments[i];
            var (tableIndex, column) = resolveProperty(hook.PropertyName);
            rawByTable[tableIndex].Add(new RawColumnUpdate(column, hook, FactoryMember: null));
        }

        var perRowSlotCounter = 0;
        var plans = new List<TableUpdatePlan>(tables.Length);

        // Order the anonymised-at (marker) table first so multi-table TPT updates check and stamp
        // the marker table before sibling tables.
        var orderedTableIndices = new List<int>(tables.Length) { markerTableIndex };
        for (var t = 0; t < tables.Length; t++)
        {
            if (t != markerTableIndex)
            {
                orderedTableIndices.Add(t);
            }
        }

        for (var idx = 0; idx < orderedTableIndices.Count; idx++)
        {
            var tableIndex = orderedTableIndices[idx];
            var rawEntries = rawByTable[tableIndex];
            if (rawEntries.Count == 0)
            {
                continue;
            }

            var lastIndexByColumn = new Dictionary<string, int>(
                rawEntries.Count,
                StringComparer.Ordinal
            );
            for (var i = 0; i < rawEntries.Count; i++)
            {
                lastIndexByColumn[rawEntries[i].Column.ColumnName] = i;
            }

            var staticAssignments =
                new List<(ColumnMetadata Column, ColumnAssignment Assignment)>();
            var staticFactorySlots = new List<ResolvedFactoryMember>();
            var perRowFactorySlots = new List<ResolvedFactoryMember>();

            for (var i = 0; i < rawEntries.Count; i++)
            {
                if (lastIndexByColumn[rawEntries[i].Column.ColumnName] != i)
                {
                    continue;
                }

                var entry = rawEntries[i];
                if (entry.Assignment is not null)
                {
                    staticAssignments.Add((entry.Column, entry.Assignment));
                }
                else if (entry.FactoryMember is { } member)
                {
                    var factoryType = member.FactoryType
                        ?? throw new InvalidOperationException(
                            $"Anonymise member '{member.PropertyName}' on '{entity.EntityType.FullName}' is missing a factory type."
                        );
                    var factory = ResolveFactory(item, factoryType);
                    var mode = factory.ExecutionMode;
                    if (mode == AnonymiseFactoryExecutionMode.Static)
                    {
                        staticFactorySlots.Add(
                            new ResolvedFactoryMember(
                                entry.Column,
                                member,
                                factory,
                                mode,
                                PerRowSlot: -1
                            )
                        );
                    }
                    else
                    {
                        perRowFactorySlots.Add(
                            new ResolvedFactoryMember(
                                entry.Column,
                                member,
                                factory,
                                mode,
                                PerRowSlot: perRowSlotCounter++
                            )
                        );
                    }
                }
            }

            if (
                staticAssignments.Count == 0
                && staticFactorySlots.Count == 0
                && perRowFactorySlots.Count == 0
            )
            {
                continue;
            }

            var bucket = tables[tableIndex];
            plans.Add(
                new TableUpdatePlan(
                    bucket.Target,
                    bucket.Alias,
                    staticAssignments,
                    staticFactorySlots,
                    perRowFactorySlots
                )
            );
        }

        return plans;
    }

    private static IAnonymiseValueFactory ResolveFactory(
        AnonymiseEntityWorkItem item,
        Type factoryType
    ) =>
        item.ResolvedFactories.TryGetValue(factoryType, out var preResolved)
            ? preResolved
            : throw new InvalidOperationException(
                $"Anonymise factory '{factoryType.FullName}' was not pre-resolved on the work item."
            );

    private static IReadOnlyList<(
        ColumnMetadata Column,
        ColumnAssignment Assignment
    )> ResolveTableStaticAssignments(
        Type entityType,
        TableUpdatePlan tablePlan,
        DateTimeOffset asOf,
        Guid? scopedTenantId
    )
    {
        if (tablePlan.StaticFactorySlots.Count == 0)
        {
            return tablePlan.StaticAssignments;
        }

        var result = new List<(ColumnMetadata Column, ColumnAssignment Assignment)>(
            tablePlan.StaticAssignments.Count + tablePlan.StaticFactorySlots.Count
        );
        result.AddRange(tablePlan.StaticAssignments);

        for (var i = 0; i < tablePlan.StaticFactorySlots.Count; i++)
        {
            var slot = tablePlan.StaticFactorySlots[i];
            var value = slot.Factory.Create(
                new AnonymiseValueContext(
                    entityType,
                    slot.Member.PropertyName,
                    OriginalValue: null,
                    asOf,
                    scopedTenantId
                )
            );
            result.Add((slot.Column, new ColumnAssignment.Set(slot.Member.PropertyName, value)));
        }

        return result;
    }

    private static ColumnAssignment.Set BuildBuiltInAssignment(AnonymiseMemberMetadata member) =>
        member.Method switch
        {
            AnonymiseMethod.Null => new ColumnAssignment.Set(member.PropertyName, null),
            AnonymiseMethod.EmptyString => new ColumnAssignment.Set(
                member.PropertyName,
                string.Empty
            ),
            AnonymiseMethod.FixedLiteral => new ColumnAssignment.Set(
                member.PropertyName,
                member.Literal
            ),
            _ => throw new NotSupportedException(
                $"Unsupported anonymise method '{member.Method}' on property '{member.PropertyName}'."
            ),
        };

    private static object? ConvertOriginalValueFromProvider(ColumnMetadata column, object rawValue)
    {
        if (column.ValueConverter is { } converter)
        {
            if (converter.ProviderClrType.IsInstanceOfType(rawValue))
            {
                return converter.ConvertFromProvider(rawValue);
            }

            if (converter.ModelClrType.IsInstanceOfType(rawValue))
            {
                return rawValue;
            }

            var targetProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
                ?? converter.ProviderClrType;
            if (
                PostgresParameterBinder.TryCoerceTemporalValue(
                    rawValue,
                    targetProviderType,
                    timeZone: null,
                    out var coercedTemporal
                )
            )
            {
                return converter.ConvertFromProvider(coercedTemporal);
            }

            var coercedProviderValue = Convert.ChangeType(
                rawValue,
                targetProviderType,
                CultureInfo.InvariantCulture
            );
            return converter.ConvertFromProvider(coercedProviderValue);
        }

        if (column.ClrType.IsInstanceOfType(rawValue))
        {
            return rawValue;
        }

        var underlyingType = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
        if (
            PostgresParameterBinder.TryCoerceTemporalValue(
                rawValue,
                underlyingType,
                timeZone: null,
                out var coercedValue
            )
        )
        {
            return coercedValue;
        }

        if (underlyingType.IsEnum)
        {
            return Enum.ToObject(underlyingType, rawValue);
        }

        return rawValue;
    }

    private static string FormatValuesParameterExpression(
        string paramName,
        ColumnMetadata column,
        object? value
    )
    {
        if (value is null && !string.IsNullOrWhiteSpace(column.StoreType))
        {
            return $"@{paramName}::{column.StoreType}";
        }

        return $"@{paramName}";
    }

    private readonly record struct TableBucket(PhysicalTableTarget Target, string Alias);

    private readonly record struct RawColumnUpdate(
        ColumnMetadata Column,
        ColumnAssignment? Assignment,
        AnonymiseMemberMetadata? FactoryMember
    );

    private sealed record ResolvedFactoryMember(
        ColumnMetadata Column,
        AnonymiseMemberMetadata Member,
        IAnonymiseValueFactory Factory,
        AnonymiseFactoryExecutionMode ExecutionMode,
        int PerRowSlot
    );

    private sealed record TableUpdatePlan(
        PhysicalTableTarget Target,
        string TableAlias,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> StaticAssignments,
        IReadOnlyList<ResolvedFactoryMember> StaticFactorySlots,
        IReadOnlyList<ResolvedFactoryMember> PerRowFactorySlots
    );

    private readonly record struct OriginalValueSelection(
        ColumnMetadata Column,
        string SelectExpr,
        int PerRowSlot
    );

    private sealed record PreparedAnonymiseRow(ClassifiedLockedRow Row, object?[] PerRowValues);
}
