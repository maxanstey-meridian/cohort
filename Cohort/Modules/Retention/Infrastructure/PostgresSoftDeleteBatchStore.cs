using System.Globalization;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class PostgresSoftDeleteBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    RetentionStepBatchExecutor stepExecutor
) : ISoftDeleteBatchStore
{
    private const int MaxParametersPerUpdateStatement = 30000;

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

        var entity = item.Entity;
        var timeZone = item.TimeZone ?? TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);

        return PostgresBatchSweepEngine.ExecuteEntityAsync(
            dbContextAccessor,
            entity,
            RetentionStrategy.SoftDelete,
            tenantId,
            executeSingleTableAsync: (dbContext, lease, target, tphFilter, scopedTenantId, ct) =>
                ExecuteSingleTableAsync(
                    dbContext,
                    lease,
                    cohortSchema,
                    runId,
                    asOf,
                    timeZone,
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
                    timeZone,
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
        TimeZoneInfo timeZone,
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
            timeZone: timeZone
        );

        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(markerColumn);
        var eligibility = new EligibilityPredicate(
            WinSql: notSoftDeleted.Sql,
            LockedSql: $"t.{notSoftDeleted.Sql}",
            CreateParameter: notSoftDeleted.Parameter is { } markerParam
                ? () => markerParam.Clone()
                : null
        );

        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);
        var qualifiedRunRowsTable = PostgresBatchSweepEngine.QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var pkColsOnP = new string[pkCount];
        for (var i = 0; i < pkCount; i++)
        {
            pkColsOnP[i] = $"p.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName)}";
        }

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var hasSteps = stepExecutor.HasSteps(entity.EntityType);

        var statement2Sql = !hasSteps
            ? $"""
                WITH locked AS (
                    SELECT u.row_tableoid::oid AS row_tableoid,
                           u.row_ctid::tid AS row_ctid,
                           u.__cohort_record_key
                    FROM unnest(@lockedTableOids, @lockedCtids, @lockedKeys)
                        AS u(row_tableoid, row_ctid, __cohort_record_key)
                ),
                classified AS (
                    SELECT locked.row_tableoid,
                           locked.row_ctid,
                           locked.__cohort_record_key,
                           {activeHoldExists} AS __cohort_is_held
                    FROM locked
                ),
                updated AS (
                    UPDATE {qualifiedTable} t
                    SET {setClause.SetSql}
                    FROM classified c
                    WHERE t.tableoid = c.row_tableoid
                      AND t.ctid = c.row_ctid
                      AND NOT c.__cohort_is_held
                    RETURNING c.__cohort_record_key
                ),
                logged AS (
                    INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                    SELECT @runId, @entityId, u.__cohort_record_key
                    FROM updated u
                    ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                    RETURNING 1
                )
                SELECT
                    (SELECT COUNT(*) FROM updated)::bigint,
                    (SELECT COUNT(*) FROM classified WHERE __cohort_is_held)::bigint,
                    (SELECT COUNT(*) FROM logged)::bigint;
                """
            : string.Empty;

        var classifySql = hasSteps
            ? $"""
                WITH locked AS (
                    SELECT u.row_tableoid::oid AS row_tableoid,
                           u.row_ctid::tid AS row_ctid,
                           u.__cohort_record_key
                    FROM unnest(@lockedTableOids, @lockedCtids, @lockedKeys)
                        AS u(row_tableoid, row_ctid, __cohort_record_key)
                ),
                classified AS (
                    SELECT locked.row_tableoid,
                           locked.row_ctid,
                           locked.__cohort_record_key,
                           {activeHoldExists} AS __cohort_is_held
                    FROM locked
                )
                SELECT
                    c.__cohort_is_held,
                    c.row_tableoid::text,
                    c.row_ctid::text,
                    c.__cohort_record_key,
                    {string.Join(", ", pkColsOnP)}
                FROM classified c
                JOIN {qualifiedTable} p
                  ON p.tableoid = c.row_tableoid
                 AND p.ctid = c.row_ctid;
                """
            : string.Empty;

        var stepUpdateSql = hasSteps
            ? $"""
                WITH targets AS (
                    SELECT u.row_tableoid::oid AS row_tableoid,
                           u.row_ctid::tid AS row_ctid,
                           u.__cohort_record_key
                    FROM unnest(@retiringTableOids, @retiringCtids, @retiringKeys)
                        AS u(row_tableoid, row_ctid, __cohort_record_key)
                ),
                updated AS (
                    UPDATE {qualifiedTable} t
                    SET {setClause.SetSql}
                    FROM targets tg
                    WHERE t.tableoid = tg.row_tableoid
                      AND t.ctid = tg.row_ctid
                    RETURNING tg.__cohort_record_key
                ),
                logged AS (
                    INSERT INTO {qualifiedRunRowsTable} (run_id, entity_id, record_key)
                    SELECT @runId, @entityId, u.__cohort_record_key
                    FROM updated u
                    ON CONFLICT (run_id, entity_id, record_key) DO NOTHING
                    RETURNING 1
                )
                SELECT
                    COALESCE((SELECT array_agg(u.__cohort_record_key) FROM updated u), ARRAY[]::text[]),
                    (SELECT COUNT(*) FROM logged)::bigint;
                """
            : string.Empty;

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
                if (!hasSteps)
                {
                    await using var updateCmd = new NpgsqlCommand(
                        statement2Sql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    );
                    PostgresBatchSweepEngine.AddLockedRowArrayParameters(
                        updateCmd,
                        s1.LockedTableOids,
                        s1.LockedCtids,
                        s1.LockedKeys
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    AddClonedParameters(updateCmd, setClause.Parameters);

                    await using var reader = await updateCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        return new BatchMutationResult(
                            Affected: reader.GetInt64(0),
                            Held: reader.GetInt64(1)
                        );
                    }

                    return new BatchMutationResult(0, 0);
                }

                long held = 0;
                var retiringTableOids = new List<string>(s1.LockedCtids.Length);
                var retiringCtids = new List<string>(s1.LockedCtids.Length);
                var retiringKeys = new List<string>(s1.LockedCtids.Length);
                var retiringKeyedPkRows = new List<(string RecordKey, object[] PkValues)>(
                    s1.LockedCtids.Length
                );

                await using (
                    var classifyCmd = new NpgsqlCommand(
                        classifySql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    PostgresBatchSweepEngine.AddLockedRowArrayParameters(
                        classifyCmd,
                        s1.LockedTableOids,
                        s1.LockedCtids,
                        s1.LockedKeys
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
                    );

                    await using var reader = await classifyCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        if (reader.GetBoolean(0))
                        {
                            held++;
                            continue;
                        }

                        var recordKey = reader.GetString(3);
                        retiringTableOids.Add(reader.GetString(1));
                        retiringCtids.Add(reader.GetString(2));
                        retiringKeys.Add(recordKey);
                        var rowPkValues = new object[pkCount];
                        for (var i = 0; i < pkCount; i++)
                        {
                            rowPkValues[i] = reader.GetValue(4 + i);
                        }

                        retiringKeyedPkRows.Add((recordKey, rowPkValues));
                    }
                }

                if (retiringTableOids.Count == 0)
                {
                    return new BatchMutationResult(0, held);
                }

                var loadedEntities = await stepExecutor
                    .LoadEntitiesKeyedAsync(
                        dbContext,
                        unitOfWork,
                        target.ConcreteClrType ?? entity.EntityType,
                        retiringKeyedPkRows,
                        ct
                    )
                    .ConfigureAwait(false);

                string[] confirmedKeys = [];
                await using (
                    var updateCmd = new NpgsqlCommand(
                        stepUpdateSql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter(
                            "retiringTableOids",
                            NpgsqlDbType.Array | NpgsqlDbType.Text
                        )
                        {
                            Value = retiringTableOids.ToArray(),
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("retiringCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiringCtids.ToArray(),
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("retiringKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
                        {
                            Value = retiringKeys.ToArray(),
                        }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    updateCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    AddClonedParameters(updateCmd, setClause.Parameters);

                    await using var reader = await updateCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        confirmedKeys = reader.GetFieldValue<string[]>(0);
                    }
                }

                if (confirmedKeys.Length > 0 && loadedEntities.Count > 0)
                {
                    var confirmedKeySet = new HashSet<string>(
                        confirmedKeys,
                        StringComparer.Ordinal
                    );
                    var confirmedEntities = PostgresBatchSweepEngine.FilterConfirmedEntities(
                        loadedEntities,
                        confirmedKeySet
                    );
                    if (confirmedEntities.Count > 0)
                    {
                        await stepExecutor
                            .ExecuteStepsAsync(
                                dbContext,
                                unitOfWork,
                                entity.EntityType,
                                confirmedEntities,
                                new RetirementStepContext(
                                    runId,
                                    entity.Category,
                                    RetentionStrategy.SoftDelete,
                                    scopedTenantId,
                                    asOf
                                ),
                                ct
                            )
                            .ConfigureAwait(false);
                    }
                }

                return new BatchMutationResult(confirmedKeys.Length, held);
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
        TimeZoneInfo timeZone,
        SoftDeleteEntityWorkItem item,
        Guid? scopedTenantId,
        CancellationToken cancellationToken
    )
    {
        var entity = item.Entity;
        if (
            entity.TptHierarchy is not { } hierarchy
            || entity.Schema is null
            || entity.TableName is null
        )
        {
            return Task.FromResult(
                PostgresBatchSweepEngine.ZeroCount(
                    entity,
                    RetentionStrategy.SoftDelete,
                    scopedTenantId
                )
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
            timeZone
        );

        var notSoftDeleted = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            plan.MarkerColumn!,
            tableAlias: plan.MarkerAlias
        );
        var eligibility = new EligibilityPredicate(
            WinSql: notSoftDeleted.Sql,
            LockedSql: notSoftDeleted.Sql,
            CreateParameter: notSoftDeleted.Parameter is { } markerParam
                ? () => markerParam.Clone()
                : null
        );

        var pkColumns = entity.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);

        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var classifySql = $"""
            WITH locked AS (
                SELECT u.row_tableoid::oid AS row_tableoid,
                       u.row_ctid::tid AS row_ctid,
                       u.__cohort_record_key
                FROM unnest(@lockedTableOids, @lockedCtids, @lockedKeys)
                    AS u(row_tableoid, row_ctid, __cohort_record_key)
            ),
            classified AS (
                SELECT locked.row_tableoid,
                       locked.row_ctid,
                       locked.__cohort_record_key,
                       {activeHoldExists} AS __cohort_is_held
                FROM locked
            )
            SELECT
                c.__cohort_is_held,
                c.__cohort_record_key,
                {plan.OwningPkOnTList}
            FROM classified c
            LEFT JOIN {plan.QualifiedOwningTable} t
              ON NOT c.__cohort_is_held
             AND t.tableoid = c.row_tableoid
             AND t.ctid = c.row_ctid;
            """;

        return PostgresBatchSweepEngine.ExecuteTptEntityAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            RetentionStrategy.SoftDelete,
            plan,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                long held = 0;
                var unheldRows = new List<TptUnheldRow>(s1.LockedCtids.Length);

                // Statement 2a runs in its own statement after Statement 1's FOR UPDATE locks are
                // held so READ COMMITTED takes a fresh snapshot and sees any PlaceHold committed
                // before locking.
                await using (
                    var classifyCmd = new NpgsqlCommand(
                        classifySql,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    )
                )
                {
                    PostgresBatchSweepEngine.AddLockedRowArrayParameters(
                        classifyCmd,
                        s1.LockedTableOids,
                        s1.LockedCtids,
                        s1.LockedKeys
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    classifyCmd.Parameters.Add(
                        new NpgsqlParameter("asOf", NpgsqlDbType.TimestampTz) { Value = asOfUtc }
                    );

                    await using var reader = await classifyCmd
                        .ExecuteReaderAsync(ct)
                        .ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        if (reader.GetBoolean(0))
                        {
                            held++;
                            continue;
                        }

                        if (reader.IsDBNull(2))
                        {
                            continue;
                        }

                        var recordKey = reader.GetString(1);
                        var rowPkValues = new object[pkCount];
                        for (var i = 0; i < pkCount; i++)
                        {
                            rowPkValues[i] = reader.GetValue(2 + i);
                        }

                        unheldRows.Add(new TptUnheldRow(recordKey, rowPkValues));
                    }
                }

                if (unheldRows.Count == 0)
                {
                    return new BatchMutationResult(0, held);
                }

                IReadOnlyList<LoadedRetentionEntity> loadedEntities = [];
                if (hasSteps)
                {
                    var keyedPkRows = new (string RecordKey, object[] PkValues)[unheldRows.Count];
                    for (var i = 0; i < unheldRows.Count; i++)
                    {
                        keyedPkRows[i] = (unheldRows[i].RecordKey, unheldRows[i].PkValues);
                    }

                    loadedEntities = await stepExecutor
                        .LoadEntitiesKeyedAsync(
                            dbContext,
                            unitOfWork,
                            entity.EntityType,
                            keyedPkRows,
                            ct
                        )
                        .ConfigureAwait(false);
                }

                var confirmedRows = await PostgresBatchSweepEngine
                    .ExecuteMultiTableTptWithSavepointAsync(
                        unitOfWork,
                        groupedUpdates.Length,
                        unheldRows,
                        static row => row.RecordKey,
                        (tableIndex, rows, token) =>
                        {
                            var group = groupedUpdates[tableIndex];
                            return UpdateByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                group.Target,
                                group.SetClause,
                                rows,
                                token
                            );
                        },
                        ct
                    )
                    .ConfigureAwait(false);

                if (confirmedRows.Count > 0)
                {
                    var confirmedKeys = new string[confirmedRows.Count];
                    for (var i = 0; i < confirmedRows.Count; i++)
                    {
                        confirmedKeys[i] = confirmedRows[i].RecordKey;
                    }

                    await PostgresBatchSweepEngine
                        .InsertRetentionRunRowsAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            cohortSchema,
                            runId,
                            entity.EntityId,
                            confirmedKeys,
                            ct
                        )
                        .ConfigureAwait(false);

                    if (hasSteps && loadedEntities.Count > 0)
                    {
                        var confirmedKeySet = new HashSet<string>(
                            confirmedKeys,
                            StringComparer.Ordinal
                        );
                        var confirmedEntities = PostgresBatchSweepEngine.FilterConfirmedEntities(
                            loadedEntities,
                            confirmedKeySet
                        );
                        if (confirmedEntities.Count > 0)
                        {
                            await stepExecutor
                                .ExecuteStepsAsync(
                                    dbContext,
                                    unitOfWork,
                                    entity.EntityType,
                                    confirmedEntities,
                                    new RetirementStepContext(
                                        runId,
                                        entity.Category,
                                        RetentionStrategy.SoftDelete,
                                        scopedTenantId,
                                        asOf
                                    ),
                                    ct
                                )
                                .ConfigureAwait(false);
                        }
                    }
                }

                return new BatchMutationResult(confirmedRows.Count, held);
            },
            cancellationToken
        );
    }

    private static async Task<HashSet<string>> UpdateByPrimaryKeyValuesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        PhysicalTableTarget target,
        BuiltSetClause setClause,
        IReadOnlyList<TptUnheldRow> rows,
        CancellationToken cancellationToken
    )
    {
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);

        var valueColAliases = new string[pkCount];
        var joinParts = new string[pkCount];
        for (var c = 0; c < pkCount; c++)
        {
            var alias = $"k{c.ToString(CultureInfo.InvariantCulture)}";
            valueColAliases[c] = alias;
            joinParts[c] =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[c].ColumnName)} = v.{alias}";
        }

        var valuesAliasList = string.Join(", ", valueColAliases);
        var whereClause = string.Join(" AND ", joinParts);
        var maxRowsPerChunk = Math.Max(
            1,
            (MaxParametersPerUpdateStatement - setClause.Parameters.Count) / (pkCount + 1)
        );

        var confirmedKeys = new HashSet<string>(rows.Count, StringComparer.Ordinal);
        for (var offset = 0; offset < rows.Count; offset += maxRowsPerChunk)
        {
            var chunkSize = Math.Min(maxRowsPerChunk, rows.Count - offset);
            var rowTuples = new string[chunkSize];

            await using var cmd = new NpgsqlCommand
            {
                Connection = connection,
                Transaction = transaction,
            };

            AddClonedParameters(cmd, setClause.Parameters);

            for (var r = 0; r < chunkSize; r++)
            {
                var row = rows[offset + r];
                var paramNames = new string[pkCount + 1];
                for (var c = 0; c < pkCount; c++)
                {
                    var paramName =
                        $"p{r.ToString(CultureInfo.InvariantCulture)}_{c.ToString(CultureInfo.InvariantCulture)}";
                    paramNames[c] = $"@{paramName}";
                    cmd.Parameters.Add(
                        PostgresParameterBinder.CreateProviderParameter(
                            pkColumns[c],
                            paramName,
                            row.PkValues[c]
                        )
                    );
                }

                var keyParamName = $"p{r.ToString(CultureInfo.InvariantCulture)}_k";
                paramNames[pkCount] = $"@{keyParamName}";
                cmd.Parameters.Add(
                    new NpgsqlParameter(keyParamName, NpgsqlDbType.Text) { Value = row.RecordKey }
                );

                rowTuples[r] = $"({string.Join(", ", paramNames)})";
            }

            cmd.CommandText = $"""
                UPDATE {qualifiedTable} t
                SET {setClause.SetSql}
                FROM (VALUES {string.Join(
                    ", ",
                    rowTuples
                )}) AS v({valuesAliasList}, __cohort_record_key)
                WHERE {whereClause}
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

    private static void AddClonedParameters(
        NpgsqlCommand cmd,
        IReadOnlyList<NpgsqlParameter> parameters
    )
    {
        for (var i = 0; i < parameters.Count; i++)
        {
            cmd.Parameters.Add(parameters[i].Clone());
        }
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

        var targetsByKey = new Dictionary<(string Schema, string Table), PhysicalTableTarget>(
            SchemaTableComparer.Instance
        )
        {
            [(owningTarget.Schema, owningTarget.TableName)] = owningTarget,
        };
        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            targetsByKey.TryAdd((ancestor.Schema, ancestor.TableName), ancestor);
        }

        var groupOrder = new List<(string Schema, string Table)>();
        var groupedAssignments = new Dictionary<
            (string Schema, string Table),
            List<(ColumnMetadata Column, ColumnAssignment Assignment)>
        >(SchemaTableComparer.Instance);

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
            var markerGroupIndex = groupOrder.FindIndex(k =>
                SchemaTableComparer.Instance.Equals(k, markerTableKey)
            );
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
