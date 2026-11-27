using System.Globalization;
using Cohort.Application;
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

internal sealed class PostgresAnonymiseBatchStore(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IHoldSqlContract holdSqlContract,
    IAnonymiseValueFactoryResolver factoryResolver,
    RetentionStepBatchExecutor stepExecutor
) : IAnonymiseBatchStore
{
    private const int MaxParametersPerValuesStatement = 30000;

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

        TimeZoneInfo? resolvedTimeZone = null;
        TimeZoneInfo GetTimeZone() =>
            resolvedTimeZone ??= item.TimeZone
                ?? TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);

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
                    GetTimeZone(),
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
                    GetTimeZone(),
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
        var eligibility = new EligibilityPredicate(
            WinSql: $"{quotedAnonymisedAt} IS NULL",
            LockedSql: $"t.{quotedAnonymisedAt} IS NULL"
        );

        var tablePlan = BuildSingleTableUpdatePlan(item, target, asOf);
        var perRowCount = tablePlan.PerRowFactorySlots.Count;
        int? batchSizeOverride =
            perRowCount > 0
                ? Math.Min(
                    options.BatchSize,
                    Math.Max(1, MaxParametersPerValuesStatement / (3 + perRowCount))
                )
                : null;

        var qualifiedTable = PostgresBatchSweepEngine.QualifyTable(target.Schema, target.TableName);
        var qualifiedRunRowsTable = PostgresBatchSweepEngine.QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunRowsTable
        );
        var pkColumns = target.PrimaryKeyColumns;
        var pkCount = pkColumns.Count;
        var quotedPkOnT = new string[pkCount];
        for (var i = 0; i < pkCount; i++)
        {
            quotedPkOnT[i] = $"t.{CohortHoldGuardSql.QuoteIdentifier(pkColumns[i].ColumnName)}";
        }

        var pkOnTList = string.Join(", ", quotedPkOnT);
        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );

        var originalValueSlots = new List<OriginalValueSelection>();
        for (var i = 0; i < tablePlan.PerRowFactorySlots.Count; i++)
        {
            var slot = tablePlan.PerRowFactorySlots[i];
            if (
                slot.FactoryMember.ExecutionMode
                == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
            )
            {
                originalValueSlots.Add(
                    new OriginalValueSelection(
                        slot.Column,
                        $"t.{CohortHoldGuardSql.QuoteIdentifier(slot.Column.ColumnName)}",
                        slot.FactoryMember.PerRowSlot
                    )
                );
            }
        }

        var originalSlotByFactorySlot = new Dictionary<int, int>(originalValueSlots.Count);
        for (var i = 0; i < originalValueSlots.Count; i++)
        {
            originalSlotByFactorySlot[originalValueSlots[i].PerRowSlot] = i;
        }

        var extraOriginalCols =
            originalValueSlots.Count > 0
                ? ", " + string.Join(", ", originalValueSlots.Select(o => o.SelectExpr))
                : string.Empty;

        var needsClassifyPath = tablePlan.HasAnyFactories || hasSteps;
        var classifySql = needsClassifyPath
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
                    {pkOnTList}{extraOriginalCols}
                FROM classified c
                LEFT JOIN {qualifiedTable} t
                  ON NOT c.__cohort_is_held
                 AND t.tableoid = c.row_tableoid
                 AND t.ctid = c.row_ctid;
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
                if (!needsClassifyPath)
                {
                    var builtSet = ColumnAssignmentSql.BuildSetClause(
                        tablePlan.StaticAssignmentPairs,
                        "ca",
                        timeZone
                    );

                    var fastUpdateSql = $"""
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
                            SET {builtSet.SetSql}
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
                        """;

                    await using var updateCmd = new NpgsqlCommand(
                        fastUpdateSql,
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
                    for (var i = 0; i < builtSet.Parameters.Count; i++)
                    {
                        updateCmd.Parameters.Add(builtSet.Parameters[i]);
                    }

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
                var unheldRows = new List<SingleTableUnheldRow>(s1.LockedCtids.Length);

                // Statement 2a: fresh READ COMMITTED snapshot over locked rows excluding held rows
                // and reading original column values for surviving PerRowWithOriginalValue slots.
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

                        if (reader.IsDBNull(4))
                        {
                            continue;
                        }

                        var rowTableOid = reader.GetString(1);
                        var rowCtid = reader.GetString(2);
                        var recordKey = reader.GetString(3);
                        var pkRow = new object[pkCount];
                        for (var i = 0; i < pkCount; i++)
                        {
                            pkRow[i] = reader.GetValue(4 + i);
                        }

                        var originalValues = new object?[originalValueSlots.Count];
                        for (var i = 0; i < originalValueSlots.Count; i++)
                        {
                            var ordinal = 4 + pkCount + i;
                            originalValues[i] = reader.IsDBNull(ordinal)
                                ? null
                                : ConvertOriginalValueFromProvider(
                                    originalValueSlots[i].Column,
                                    reader.GetValue(ordinal)
                                );
                        }

                        unheldRows.Add(
                            new SingleTableUnheldRow(
                                rowTableOid,
                                rowCtid,
                                recordKey,
                                pkRow,
                                originalValues
                            )
                        );
                    }
                }

                if (unheldRows.Count == 0)
                {
                    return new BatchMutationResult(0, held);
                }

                IReadOnlyList<LoadedRetentionEntity>? loadedEntities = null;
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
                            target.ConcreteClrType ?? entity.EntityType,
                            keyedPkRows,
                            ct
                        )
                        .ConfigureAwait(false);
                }

                var resolvedStaticAssignments = ResolveTableStaticAssignments(
                    entity.EntityType,
                    tablePlan,
                    asOf,
                    scopedTenantId
                );

                string[] confirmedKeys;
                if (tablePlan.PerRowFactorySlots.Count == 0)
                {
                    confirmedKeys = await ExecuteSingleTableStaticUpdateAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            qualifiedTable,
                            qualifiedRunRowsTable,
                            runId,
                            entity.EntityId,
                            unheldRows,
                            resolvedStaticAssignments,
                            timeZone,
                            ct
                        )
                        .ConfigureAwait(false);
                }
                else
                {
                    confirmedKeys = await ExecuteSingleTableValuesUpdateAsync(
                            unitOfWork.Connection,
                            unitOfWork.Transaction,
                            qualifiedTable,
                            qualifiedRunRowsTable,
                            runId,
                            entity,
                            scopedTenantId,
                            asOf,
                            timeZone,
                            unheldRows,
                            resolvedStaticAssignments,
                            tablePlan.PerRowFactorySlots,
                            originalSlotByFactorySlot,
                            ct
                        )
                        .ConfigureAwait(false);
                }

                if (hasSteps && confirmedKeys.Length > 0 && loadedEntities is { Count: > 0 })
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
                                    RetentionStrategy.Anonymise,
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
            cancellationToken,
            batchSizeOverride: batchSizeOverride
        );
    }

    private Task<EntitySweepCount> ExecuteTptEntityAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        Guid runId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        AnonymiseEntityWorkItem item,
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
                    RetentionStrategy.Anonymise,
                    scopedTenantId
                )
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
        var eligibility = new EligibilityPredicate(
            WinSql: $"{markerExpr} IS NULL",
            LockedSql: $"{markerExpr} IS NULL"
        );

        var tablePlans = BuildTptUpdatePlans(entity, hierarchy, item, asOf);
        var maxPerRowSlots = 0;
        var totalPerRowSlots = 0;
        var originalValueSlots = new List<OriginalValueSelection>();
        for (var t = 0; t < tablePlans.Count; t++)
        {
            var tp = tablePlans[t];
            if (tp.PerRowFactorySlots.Count > maxPerRowSlots)
            {
                maxPerRowSlots = tp.PerRowFactorySlots.Count;
            }

            totalPerRowSlots += tp.PerRowFactorySlots.Count;
            for (var s = 0; s < tp.PerRowFactorySlots.Count; s++)
            {
                var slot = tp.PerRowFactorySlots[s];
                if (
                    slot.FactoryMember.ExecutionMode
                    == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                )
                {
                    originalValueSlots.Add(
                        new OriginalValueSelection(
                            slot.Column,
                            $"{tp.TableAlias}.{CohortHoldGuardSql.QuoteIdentifier(slot.Column.ColumnName)}",
                            slot.FactoryMember.PerRowSlot
                        )
                    );
                }
            }
        }

        var originalSlotByFactorySlot = new Dictionary<int, int>(originalValueSlots.Count);
        for (var i = 0; i < originalValueSlots.Count; i++)
        {
            originalSlotByFactorySlot[originalValueSlots[i].PerRowSlot] = i;
        }

        var effectiveBatchSize = Math.Min(
            options.BatchSize,
            Math.Max(
                1,
                MaxParametersPerValuesStatement
                    / Math.Max(3, entity.PrimaryKeyColumns.Count + 1 + maxPerRowSlots)
            )
        );

        var pkCount = entity.PrimaryKeyColumns.Count;
        var hasSteps = stepExecutor.HasSteps(entity.EntityType);
        var activeHoldExists = holdSqlContract.ActiveHoldExistsPredicate(
            cohortSchema,
            "entityId",
            "locked.__cohort_record_key",
            "asOf"
        );
        var extraOriginalCols =
            originalValueSlots.Count > 0
                ? ", " + string.Join(", ", originalValueSlots.Select(o => o.SelectExpr))
                : string.Empty;
        var classifyAncestorJoins =
            originalValueSlots.Count > 0 ? plan.ClassifyLeftJoinClause : string.Empty;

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
                {plan.OwningPkOnTList}{extraOriginalCols}
            FROM classified c
            LEFT JOIN {plan.QualifiedOwningTable} t
              ON NOT c.__cohort_is_held
             AND t.tableoid = c.row_tableoid
             AND t.ctid = c.row_ctid
            {classifyAncestorJoins};
            """;

        return PostgresBatchSweepEngine.ExecuteTptEntityAsync(
            dbContext,
            lease,
            options,
            cohortSchema,
            entity,
            RetentionStrategy.Anonymise,
            plan,
            scopedTenantId,
            item.EffectiveCutoffUtc,
            item.EffectiveCutoffDate,
            eligibility,
            executeStatement2Async: async (unitOfWork, s1, ct) =>
            {
                long held = 0;
                var unheldRows = new List<TptClassifiedRow>(s1.LockedCtids.Length);

                // Statement 2a: fresh READ COMMITTED snapshot over locked TPT rows.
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

                        var originalValues = new object?[originalValueSlots.Count];
                        for (var i = 0; i < originalValueSlots.Count; i++)
                        {
                            var ordinal = 2 + pkCount + i;
                            originalValues[i] = reader.IsDBNull(ordinal)
                                ? null
                                : ConvertOriginalValueFromProvider(
                                    originalValueSlots[i].Column,
                                    reader.GetValue(ordinal)
                                );
                        }

                        unheldRows.Add(
                            new TptClassifiedRow(recordKey, rowPkValues, originalValues)
                        );
                    }
                }

                if (unheldRows.Count == 0 || tablePlans.Count == 0)
                {
                    return new BatchMutationResult(0, held);
                }

                IReadOnlyList<LoadedRetentionEntity>? loadedEntities = null;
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
                var preparedRows = new TptPreparedRow[unheldRows.Count];
                for (var r = 0; r < unheldRows.Count; r++)
                {
                    var row = unheldRows[r];
                    var perRowValues =
                        totalPerRowSlots > 0
                            ? new object?[totalPerRowSlots]
                            : Array.Empty<object?>();
                    if (totalPerRowSlots > 0)
                    {
                        for (var t = 0; t < tablePlans.Count; t++)
                        {
                            var perRowSlots = tablePlans[t].PerRowFactorySlots;
                            for (var s = 0; s < perRowSlots.Count; s++)
                            {
                                var factoryMember = perRowSlots[s].FactoryMember;
                                var originalValue =
                                    factoryMember.ExecutionMode
                                    == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                                        ? row.OriginalValues[
                                            originalSlotByFactorySlot[factoryMember.PerRowSlot]
                                        ]
                                        : null;

                                perRowValues[factoryMember.PerRowSlot] =
                                    factoryMember.Factory.Create(
                                        new AnonymiseValueContext(
                                            entity.EntityType,
                                            factoryMember.Member.PropertyName,
                                            originalValue,
                                            asOf,
                                            scopedTenantId
                                        )
                                    );
                            }
                        }
                    }

                    preparedRows[r] = new TptPreparedRow(row.RecordKey, row.PkValues, perRowValues);
                }

                var confirmedRows = await PostgresBatchSweepEngine
                    .ExecuteMultiTableTptWithSavepointAsync(
                        unitOfWork,
                        tablePlans.Count,
                        preparedRows,
                        static row => row.RecordKey,
                        (tableIndex, candidateRows, innerCt) =>
                            UpdateTptTableByPrimaryKeyValuesAsync(
                                unitOfWork.Connection,
                                unitOfWork.Transaction,
                                tablePlans[tableIndex].Target,
                                candidateRows,
                                resolvedStaticByTable[tableIndex],
                                tablePlans[tableIndex].PerRowFactorySlots,
                                timeZone,
                                innerCt
                            ),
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

                    if (hasSteps && loadedEntities is { Count: > 0 })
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
                                        RetentionStrategy.Anonymise,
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
            cancellationToken,
            batchSizeOverride: effectiveBatchSize
        );
    }

    private static async Task<string[]> ExecuteSingleTableStaticUpdateAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string qualifiedTable,
        string qualifiedRunRowsTable,
        Guid runId,
        Guid entityId,
        IReadOnlyList<SingleTableUnheldRow> unheldRows,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> staticAssignments,
        TimeZoneInfo timeZone,
        CancellationToken cancellationToken
    )
    {
        var builtSet = ColumnAssignmentSql.BuildSetClause(staticAssignments, "ca", timeZone);
        var unheldOids = new string[unheldRows.Count];
        var unheldCtids = new string[unheldRows.Count];
        var unheldKeys = new string[unheldRows.Count];
        for (var i = 0; i < unheldRows.Count; i++)
        {
            unheldOids[i] = unheldRows[i].TableOid;
            unheldCtids[i] = unheldRows[i].Ctid;
            unheldKeys[i] = unheldRows[i].RecordKey;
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
                SET {builtSet.SetSql}
                FROM rows_to_update v
                WHERE t.tableoid = v.row_tableoid
                  AND t.ctid = v.row_ctid
                RETURNING v.__cohort_record_key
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
            """;

        await using var updateCmd = new NpgsqlCommand(sql, connection, transaction);
        updateCmd.Parameters.Add(
            new NpgsqlParameter("unheldTableOids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = unheldOids,
            }
        );
        updateCmd.Parameters.Add(
            new NpgsqlParameter("unheldCtids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = unheldCtids,
            }
        );
        updateCmd.Parameters.Add(
            new NpgsqlParameter("unheldKeys", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = unheldKeys,
            }
        );
        updateCmd.Parameters.Add(new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId });
        updateCmd.Parameters.Add(
            new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entityId }
        );
        for (var i = 0; i < builtSet.Parameters.Count; i++)
        {
            updateCmd.Parameters.Add(builtSet.Parameters[i]);
        }

        await using var reader = await updateCmd
            .ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            ? reader.GetFieldValue<string[]>(0)
            : [];
    }

    private static async Task<string[]> ExecuteSingleTableValuesUpdateAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string qualifiedTable,
        string qualifiedRunRowsTable,
        Guid runId,
        RetainedEntityMetadata entity,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        IReadOnlyList<SingleTableUnheldRow> unheldRows,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> staticAssignments,
        IReadOnlyList<ColumnUpdateSlot.PerRowFactorySlot> perRowSlots,
        Dictionary<int, int> originalSlotByFactorySlot,
        CancellationToken cancellationToken
    )
    {
        var perRowCount = perRowSlots.Count;
        var valueAliases = new List<string>(3 + perRowCount)
        {
            "row_tableoid",
            "row_ctid",
            "__cohort_record_key",
        };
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
            valueAliases.Add(alias);
            var quotedCol = CohortHoldGuardSql.QuoteIdentifier(perRowSlots[p].Column.ColumnName);
            setClauses.Add($"{quotedCol} = v.{alias}");
        }

        var rowTuples = new string[unheldRows.Count];
        await using var updateCmd = new NpgsqlCommand
        {
            Connection = connection,
            Transaction = transaction,
        };

        for (var r = 0; r < unheldRows.Count; r++)
        {
            var row = unheldRows[r];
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
                var factoryMember = slot.FactoryMember;
                var originalValue =
                    factoryMember.ExecutionMode
                    == AnonymiseFactoryExecutionMode.PerRowWithOriginalValue
                        ? row.OriginalValues[originalSlotByFactorySlot[factoryMember.PerRowSlot]]
                        : null;

                var generatedValue = factoryMember.Factory.Create(
                    new AnonymiseValueContext(
                        entity.EntityType,
                        factoryMember.Member.PropertyName,
                        originalValue,
                        asOf,
                        scopedTenantId
                    )
                );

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

        updateCmd.Parameters.Add(new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId });
        updateCmd.Parameters.Add(
            new NpgsqlParameter("entityId", NpgsqlDbType.Uuid) { Value = entity.EntityId }
        );
        if (builtStaticSet is not null)
        {
            for (var i = 0; i < builtStaticSet.Parameters.Count; i++)
            {
                updateCmd.Parameters.Add(builtStaticSet.Parameters[i]);
            }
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
        IReadOnlyList<TptPreparedRow> rows,
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> staticAssignments,
        IReadOnlyList<ColumnUpdateSlot.PerRowFactorySlot> perRowSlots,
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

        await using var cmd = new NpgsqlCommand
        {
            Connection = connection,
            Transaction = transaction,
        };

        var rowTuples = new string[rows.Count];
        for (var r = 0; r < rows.Count; r++)
        {
            var row = rows[r];
            var rStr = r.ToString(CultureInfo.InvariantCulture);
            var tupleParts = new string[pkCount + 1 + perRowCount];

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
                var generatedValue = row.PerRowValues[slot.FactoryMember.PerRowSlot];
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
            for (var i = 0; i < builtStaticSet.Parameters.Count; i++)
            {
                cmd.Parameters.Add(builtStaticSet.Parameters[i]);
            }
        }

        cmd.CommandText = $"""
            UPDATE {qualifiedTable} t
            SET {string.Join(", ", setClauses)}
            FROM (VALUES {string.Join(", ", rowTuples)}) AS v({string.Join(", ", valueColAliases)})
            WHERE {string.Join(" AND ", joinParts)}
            RETURNING v.__cohort_record_key;
            """;

        var confirmedKeys = new HashSet<string>(StringComparer.Ordinal);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            confirmedKeys.Add(reader.GetString(0));
        }

        return confirmedKeys;
    }

    private TableUpdatePlan BuildSingleTableUpdatePlan(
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

    private List<TableUpdatePlan> BuildTptUpdatePlans(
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

    private List<TableUpdatePlan> BuildDeduplicatedTablePlans(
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

            var staticSlots = new List<ColumnUpdateSlot.StaticAssignment>();
            var staticFactorySlots = new List<ColumnUpdateSlot.StaticFactorySlot>();
            var perRowFactorySlots = new List<ColumnUpdateSlot.PerRowFactorySlot>();

            for (var i = 0; i < rawEntries.Count; i++)
            {
                if (lastIndexByColumn[rawEntries[i].Column.ColumnName] != i)
                {
                    continue;
                }

                var entry = rawEntries[i];
                if (entry.Assignment is not null)
                {
                    staticSlots.Add(
                        new ColumnUpdateSlot.StaticAssignment(entry.Column, entry.Assignment)
                    );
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
                            new ColumnUpdateSlot.StaticFactorySlot(
                                entry.Column,
                                new ResolvedFactoryMember(member, factory, mode, PerRowSlot: -1)
                            )
                        );
                    }
                    else
                    {
                        perRowFactorySlots.Add(
                            new ColumnUpdateSlot.PerRowFactorySlot(
                                entry.Column,
                                new ResolvedFactoryMember(
                                    member,
                                    factory,
                                    mode,
                                    PerRowSlot: perRowSlotCounter++
                                )
                            )
                        );
                    }
                }
            }

            if (
                staticSlots.Count == 0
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
                    staticSlots,
                    staticFactorySlots,
                    perRowFactorySlots
                )
            );
        }

        return plans;
    }

    private IAnonymiseValueFactory ResolveFactory(AnonymiseEntityWorkItem item, Type factoryType)
    {
        if (
            item.ResolvedFactories is not null
            && item.ResolvedFactories.TryGetValue(factoryType, out var preResolved)
        )
        {
            return preResolved;
        }

        return factoryResolver.Resolve(factoryType);
    }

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
            return tablePlan.StaticAssignmentPairs;
        }

        var result = new List<(ColumnMetadata Column, ColumnAssignment Assignment)>(
            tablePlan.StaticAssignments.Count + tablePlan.StaticFactorySlots.Count
        );
        for (var i = 0; i < tablePlan.StaticAssignments.Count; i++)
        {
            var slot = tablePlan.StaticAssignments[i];
            result.Add((slot.Column, slot.Assignment));
        }

        for (var i = 0; i < tablePlan.StaticFactorySlots.Count; i++)
        {
            var slot = tablePlan.StaticFactorySlots[i];
            var value = slot.FactoryMember.Factory.Create(
                new AnonymiseValueContext(
                    entityType,
                    slot.FactoryMember.Member.PropertyName,
                    OriginalValue: null,
                    asOf,
                    scopedTenantId
                )
            );
            result.Add(
                (
                    slot.Column,
                    new ColumnAssignment.Set(slot.FactoryMember.Member.PropertyName, value)
                )
            );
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
        AnonymiseMemberMetadata Member,
        IAnonymiseValueFactory Factory,
        AnonymiseFactoryExecutionMode ExecutionMode,
        int PerRowSlot
    );

    private abstract record ColumnUpdateSlot(ColumnMetadata Column)
    {
        public sealed record StaticAssignment(ColumnMetadata Column, ColumnAssignment Assignment)
            : ColumnUpdateSlot(Column);

        public sealed record StaticFactorySlot(
            ColumnMetadata Column,
            ResolvedFactoryMember FactoryMember
        ) : ColumnUpdateSlot(Column);

        public sealed record PerRowFactorySlot(
            ColumnMetadata Column,
            ResolvedFactoryMember FactoryMember
        ) : ColumnUpdateSlot(Column);
    }

    private sealed record TableUpdatePlan(
        PhysicalTableTarget Target,
        string TableAlias,
        IReadOnlyList<ColumnUpdateSlot.StaticAssignment> StaticAssignments,
        IReadOnlyList<ColumnUpdateSlot.StaticFactorySlot> StaticFactorySlots,
        IReadOnlyList<ColumnUpdateSlot.PerRowFactorySlot> PerRowFactorySlots
    )
    {
        public bool HasAnyFactories => StaticFactorySlots.Count > 0 || PerRowFactorySlots.Count > 0;

        public IReadOnlyList<(
            ColumnMetadata Column,
            ColumnAssignment Assignment
        )> StaticAssignmentPairs { get; } =
            StaticAssignments.Select(static s => (s.Column, s.Assignment)).ToArray();
    }

    private readonly record struct OriginalValueSelection(
        ColumnMetadata Column,
        string SelectExpr,
        int PerRowSlot
    );

    private sealed record SingleTableUnheldRow(
        string TableOid,
        string Ctid,
        string RecordKey,
        object[] PkValues,
        object?[] OriginalValues
    );

    private sealed record TptClassifiedRow(
        string RecordKey,
        object[] PkValues,
        object?[] OriginalValues
    );

    private sealed record TptPreparedRow(
        string RecordKey,
        object[] PkValues,
        object?[] PerRowValues
    );
}
