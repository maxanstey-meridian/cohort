using Cohort.Application;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using NpgsqlTypes;
using CohortConnectionLease = Cohort.Infrastructure.Postgres.CohortConnectionLease;

namespace Cohort.Modules.Registry.Infrastructure;

/// <summary>
/// Verifies PostgreSQL server version, Cohort schema tables, and hold-guard triggers on first use.
/// Intentionally auto-installs missing hold-guard functions and triggers at runtime (under an
/// advisory lock) in addition to the migration API so hosts get zero-config safety and newly
/// attached leaf partitions (<c>ATTACH PARTITION</c>) are guarded automatically.
/// </summary>
internal sealed class PostgresCohortReadiness(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IRetentionExecutionScope executionScope,
    CohortReadinessCache? cache = null
) : ICohortReadiness
{
    private static readonly string[] _requiredFunctionNames =
    [
        CohortHoldGuardSql.KeyValueFunctionName,
        CohortHoldGuardSql.KeyTextFunctionName,
        CohortHoldGuardSql.DeleteGuardFunctionName,
        CohortHoldGuardSql.TruncateGuardFunctionName,
    ];

    private readonly CohortReadinessCache _cache = cache ?? new CohortReadinessCache();

    public async Task<IRetentionRegistry> EnsureReadyAsync(
        CancellationToken cancellationToken = default
    )
    {
        // Step A.0 (pre-DbContext, zero DB I/O): if IDbContextOptions is available, reject
        // non-PostgreSQL providers before constructing DbContext (minimal probe extensions may
        // not register EF Core's internal services).
        var contextOptions = dbContextAccessor.GetDbContextOptions();
        if (contextOptions is not null)
        {
            var (isNpgsqlOptions, describedOptionsProvider) = EfRetentionRegistry.InspectProvider(
                contextOptions
            );
            var providerErrors = CohortReadinessValidator.ValidateNonPostgresProvider(
                isNpgsqlOptions,
                describedOptionsProvider,
                options
            );
            if (providerErrors is not null)
            {
                throw new CohortReadinessException(providerErrors);
            }
        }

        var dbContext = dbContextAccessor.GetRequiredDbContext();

        // Step A (pre-SQL, zero DB I/O): inspect provider first so non-PostgreSQL providers never
        // touch GetDbConnection(), then check the singleton readiness cache before walking IModel.
        var (isNpgsql, describedProvider) = EfRetentionRegistry.InspectProvider(dbContext);
        ReadinessCacheKey? cacheKey = null;
        if (isNpgsql)
        {
            var model = dbContext.Model;
            var cohortSchema =
                model.FindAnnotation(CohortTableSchema.SchemaAnnotationKey)?.Value as string
                ?? CohortTableSchema.DefaultSchema;
            var connection = dbContext.Database.GetDbConnection();
            cacheKey = new ReadinessCacheKey(
                model,
                connection.DataSource,
                connection.Database,
                cohortSchema,
                options
            );

            if (_cache.TryGet(cacheKey.Value, out var cachedRegistry))
            {
                return cachedRegistry;
            }
        }

        var preSqlErrors = CohortReadinessValidator.Validate(
            options,
            isNpgsql,
            describedProvider,
            isNpgsql ? dbContext.Model : null
        );
        if (preSqlErrors.Count > 0)
        {
            throw new CohortReadinessException(preSqlErrors);
        }

        var registry = EfRetentionRegistry.Build(dbContext.Model, options);

        // Step B: verify PostgreSQL version, Cohort tables/columns, and hold-guard triggers.
        var canCache = false;
        await executionScope
            .RunAsync(
                new RetentionExecutionContext.System(RetentionSystemWork.Readiness),
                async () =>
                {
                    canCache = await VerifyAndInstallDatabaseObjectsAsync(
                            dbContext,
                            registry,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        if (canCache && cacheKey is { } resolvedKey)
        {
            _cache.Set(resolvedKey, registry);
        }

        return registry;
    }

    private async Task<bool> VerifyAndInstallDatabaseObjectsAsync(
        DbContext dbContext,
        EfRetentionRegistry registry,
        CancellationToken cancellationToken
    )
    {
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var npgsqlConnection = lease.Connection;

        var hasCallerTransaction = await PostgresUnitOfWork
            .HasActiveCallerTransactionAsync(dbContext, lease, cancellationToken)
            .ConfigureAwait(false);

        var existingTransaction =
            dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

        // Check server version from the opened connection before issuing any SQL.
        var serverVersion = npgsqlConnection.PostgreSqlVersion;
        if (serverVersion.Major < 15)
        {
            throw new CohortReadinessException([
                $"Cohort requires PostgreSQL 15 or newer, but connected server is PostgreSQL {serverVersion}.",
            ]);
        }

        await VerifyCohortTablesAsync(
                npgsqlConnection,
                existingTransaction,
                registry.CohortSchema,
                cancellationToken
            )
            .ConfigureAwait(false);

        var needsFunctions = await HasMissingHoldGuardFunctionsAsync(
                npgsqlConnection,
                existingTransaction,
                registry.CohortSchema,
                cancellationToken
            )
            .ConfigureAwait(false);

        var checkResult = await FindTargetsNeedingTriggersAsync(
                npgsqlConnection,
                existingTransaction,
                registry.CohortSchema,
                registry.Entities,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (options.TenancyMode == TenancyMode.MultiTenant)
        {
            await VerifyCrossTenancyRlsCascadesAsync(
                    npgsqlConnection,
                    existingTransaction,
                    registry.Entities,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        var hasPartitionedTables = checkResult.HasPartitionedTables;

        if (needsFunctions || checkResult.TargetsNeedingTriggers.Count > 0)
        {
            hasPartitionedTables |= await InstallMissingHoldGuardsAsync(
                    dbContext,
                    lease,
                    registry.CohortSchema,
                    registry.Entities,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        // Skip caching when readiness ran inside an active caller transaction so a subsequent
        // caller rollback cannot leave stale readiness cached, or when any retained table is
        // declaratively partitioned so newly attached partitions are auto-guarded on later calls.
        return !hasCallerTransaction && !hasPartitionedTables;
    }

    private static async Task VerifyCohortTablesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        CancellationToken cancellationToken
    )
    {
        var tableNames = CohortTableSchema.Tables.Select(t => t.Name).ToArray();
        var columnsByTable = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        await using (
            var cmd = new NpgsqlCommand(
                """
                SELECT c.relname, a.attname
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
                WHERE n.nspname = @cohortSchema
                  AND c.relname = ANY(@tableNames)
                  AND c.relkind IN ('r', 'p')
                  AND a.attnum > 0
                  AND NOT a.attisdropped;
                """,
                connection,
                transaction
            )
        )
        {
            cmd.Parameters.AddWithValue("cohortSchema", cohortSchema);
            cmd.Parameters.AddWithValue("tableNames", tableNames);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var tableName = reader.GetString(0);
                var columnName = reader.GetString(1);
                if (!columnsByTable.TryGetValue(tableName, out var cols))
                {
                    cols = new HashSet<string>(StringComparer.Ordinal);
                    columnsByTable[tableName] = cols;
                }

                cols.Add(columnName);
            }
        }

        var errors = new List<string>();
        foreach (var tableDef in CohortTableSchema.Tables)
        {
            if (!columnsByTable.TryGetValue(tableDef.Name, out var actualColumns))
            {
                errors.Add(
                    $"Cohort internal table '{cohortSchema}.{tableDef.Name}' does not exist in PostgreSQL."
                );
                continue;
            }

            foreach (var expectedColumn in tableDef.Columns)
            {
                if (!actualColumns.Contains(expectedColumn))
                {
                    errors.Add(
                        $"Cohort internal table '{cohortSchema}.{tableDef.Name}' is missing expected column '{expectedColumn}' in PostgreSQL."
                    );
                }
            }
        }

        if (errors.Count > 0)
        {
            throw new CohortReadinessException(errors);
        }
    }

    private static async Task<bool> HasMissingHoldGuardFunctionsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        CancellationToken cancellationToken
    )
    {
        var foundFunctions = new HashSet<string>(StringComparer.Ordinal);

        await using var cmd = new NpgsqlCommand(
            """
            SELECT p.proname
            FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = @cohortSchema
              AND p.proname = ANY(@functionNames);
            """,
            connection,
            transaction
        );
        cmd.Parameters.AddWithValue("cohortSchema", cohortSchema);
        cmd.Parameters.AddWithValue("functionNames", _requiredFunctionNames);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            foundFunctions.Add(reader.GetString(0));
        }

        return foundFunctions.Count < _requiredFunctionNames.Length;
    }

    private static async Task<(
        List<TriggerTarget> TargetsNeedingTriggers,
        bool HasPartitionedTables
    )> FindTargetsNeedingTriggersAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        IReadOnlyList<RetainedEntityMetadata> entities,
        CancellationToken cancellationToken
    )
    {
        var targets = new List<TriggerTarget>();
        foreach (var entity in entities)
        {
            foreach (var physicalTable in entity.PhysicalTables)
            {
                targets.Add(
                    new TriggerTarget(
                        physicalTable.Schema,
                        physicalTable.TableName,
                        entity.EntityId,
                        entity.EntityType
                    )
                );
            }
        }

        if (targets.Count == 0)
        {
            return ([], false);
        }

        var schemas = targets.Select(t => t.Schema).Distinct(StringComparer.Ordinal).ToArray();
        var tables = targets.Select(t => t.TableName).Distinct(StringComparer.Ordinal).ToArray();

        var tableInfo = new Dictionary<(string Schema, string Table), TableIdentity>();

        await using (
            var cmd = new NpgsqlCommand(
                """
                SELECT c.oid, n.nspname, c.relname, c.relkind::text
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = ANY(@schemas)
                  AND c.relname = ANY(@tables);
                """,
                connection,
                transaction
            )
        )
        {
            cmd.Parameters.AddWithValue("schemas", schemas);
            cmd.Parameters.AddWithValue("tables", tables);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var oid = reader.GetFieldValue<uint>(0);
                var key = (reader.GetString(1), reader.GetString(2));
                var relkind = reader.GetString(3);
                tableInfo[key] = new TableIdentity(oid, relkind);
            }
        }

        var missingTables = new List<string>();
        var partitionedParentOids = new HashSet<uint>();
        var nonPartitionedOids = new HashSet<uint>();

        foreach (var target in targets)
        {
            var key = (target.Schema, target.TableName);
            if (!tableInfo.TryGetValue(key, out var identity))
            {
                missingTables.Add(
                    $"Retained entity '{target.EntityType.Name}' table '{target.Schema}.{target.TableName}' does not exist in PostgreSQL."
                );
                continue;
            }

            if (string.Equals(identity.RelKind, "p", StringComparison.Ordinal))
            {
                partitionedParentOids.Add(identity.Oid);
            }
            else
            {
                nonPartitionedOids.Add(identity.Oid);
            }
        }

        if (missingTables.Count > 0)
        {
            throw new CohortReadinessException(missingTables);
        }

        var descendantsByParent = new Dictionary<uint, List<PartitionDescendant>>();
        if (partitionedParentOids.Count > 0)
        {
            var parentOidArray = partitionedParentOids.ToArray();
            await using var descendantCmd = new NpgsqlCommand(
                """
                WITH RECURSIVE partition_tree AS (
                    SELECT i.inhparent AS root_oid, c.oid AS child_oid, c.relkind::text AS relkind
                    FROM pg_catalog.pg_inherits i
                    JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
                    WHERE i.inhparent = ANY(@parentOids)
                    UNION ALL
                    SELECT pt.root_oid, c.oid AS child_oid, c.relkind::text AS relkind
                    FROM partition_tree pt
                    JOIN pg_catalog.pg_inherits i ON i.inhparent = pt.child_oid
                    JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
                    WHERE pt.relkind = 'p'
                )
                SELECT DISTINCT pt.root_oid, pt.child_oid, pt.relkind
                FROM partition_tree pt
                WHERE pt.relkind IN ('p', 'r');
                """,
                connection,
                transaction
            );
            descendantCmd.Parameters.Add(
                new NpgsqlParameter("parentOids", NpgsqlDbType.Array | NpgsqlDbType.Oid)
                {
                    Value = parentOidArray,
                }
            );

            await using var reader = await descendantCmd
                .ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var rootOid = reader.GetFieldValue<uint>(0);
                var childOid = reader.GetFieldValue<uint>(1);
                var childRelKind = reader.GetString(2);
                if (!descendantsByParent.TryGetValue(rootOid, out var descendants))
                {
                    descendants = [];
                    descendantsByParent[rootOid] = descendants;
                }

                descendants.Add(new PartitionDescendant(childOid, childRelKind));
            }
        }

        var checkedTableOids = new HashSet<uint>(nonPartitionedOids);
        foreach (var parentOid in partitionedParentOids)
        {
            checkedTableOids.Add(parentOid);
        }

        foreach (var descendants in descendantsByParent.Values)
        {
            foreach (var descendant in descendants)
            {
                checkedTableOids.Add(descendant.Oid);
            }
        }

        var triggersByOid = new Dictionary<uint, Dictionary<string, TriggerState>>();
        if (checkedTableOids.Count > 0)
        {
            await using var triggerCmd = new NpgsqlCommand(
                """
                SELECT t.tgrelid, t.tgname, t.tgenabled::text, fn.nspname, p.proname
                FROM pg_catalog.pg_trigger t
                JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
                JOIN pg_catalog.pg_namespace fn ON fn.oid = p.pronamespace
                WHERE t.tgrelid = ANY(@tableOids)
                  AND NOT t.tgisinternal;
                """,
                connection,
                transaction
            );
            triggerCmd.Parameters.Add(
                new NpgsqlParameter("tableOids", NpgsqlDbType.Array | NpgsqlDbType.Oid)
                {
                    Value = checkedTableOids.ToArray(),
                }
            );

            await using var reader = await triggerCmd
                .ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var relOid = reader.GetFieldValue<uint>(0);
                var triggerName = reader.GetString(1);
                var enabledState = reader.GetString(2);
                var functionSchema = reader.GetString(3);
                var functionName = reader.GetString(4);
                if (!triggersByOid.TryGetValue(relOid, out var triggers))
                {
                    triggers = new Dictionary<string, TriggerState>(StringComparer.Ordinal);
                    triggersByOid[relOid] = triggers;
                }

                triggers[triggerName] = new TriggerState(
                    enabledState,
                    functionSchema,
                    functionName
                );
            }
        }

        var missing = new List<TriggerTarget>();
        foreach (var target in targets)
        {
            var identity = tableInfo[(target.Schema, target.TableName)];
            var deleteTriggerName = CohortHoldGuardSql.DeleteTriggerName(target.EntityId);
            var truncateTriggerName = CohortHoldGuardSql.TruncateTriggerName(target.EntityId);

            if (string.Equals(identity.RelKind, "p", StringComparison.Ordinal))
            {
                var needsInstall = !HasActiveTrigger(
                    triggersByOid,
                    identity.Oid,
                    deleteTriggerName,
                    cohortSchema,
                    CohortHoldGuardSql.DeleteGuardFunctionName
                );

                if (
                    !needsInstall
                    && descendantsByParent.TryGetValue(identity.Oid, out var descendants)
                )
                {
                    foreach (var descendant in descendants)
                    {
                        var hasRequiredGuards = string.Equals(
                            descendant.RelKind,
                            "r",
                            StringComparison.Ordinal
                        )
                            ? HasActiveGuards(
                                triggersByOid,
                                descendant.Oid,
                                deleteTriggerName,
                                truncateTriggerName,
                                cohortSchema
                            )
                            : HasActiveTrigger(
                                triggersByOid,
                                descendant.Oid,
                                deleteTriggerName,
                                cohortSchema,
                                CohortHoldGuardSql.DeleteGuardFunctionName
                            );

                        if (!hasRequiredGuards)
                        {
                            needsInstall = true;
                            break;
                        }
                    }
                }

                if (needsInstall)
                {
                    missing.Add(target);
                }
            }
            else if (
                !HasActiveGuards(
                    triggersByOid,
                    identity.Oid,
                    deleteTriggerName,
                    truncateTriggerName,
                    cohortSchema
                )
            )
            {
                missing.Add(target);
            }
        }

        return (missing, partitionedParentOids.Count > 0);
    }

    private static bool HasActiveTrigger(
        Dictionary<uint, Dictionary<string, TriggerState>> triggersByOid,
        uint tableOid,
        string triggerName,
        string expectedFunctionSchema,
        string expectedFunctionName
    ) =>
        triggersByOid.TryGetValue(tableOid, out var triggers)
        && triggers.TryGetValue(triggerName, out var state)
        && !string.Equals(state.EnabledState, "D", StringComparison.Ordinal)
        && string.Equals(state.FunctionSchema, expectedFunctionSchema, StringComparison.Ordinal)
        && string.Equals(state.FunctionName, expectedFunctionName, StringComparison.Ordinal);

    private static bool HasActiveGuards(
        Dictionary<uint, Dictionary<string, TriggerState>> triggersByOid,
        uint tableOid,
        string deleteTriggerName,
        string truncateTriggerName,
        string cohortSchema
    ) =>
        HasActiveTrigger(
            triggersByOid,
            tableOid,
            deleteTriggerName,
            cohortSchema,
            CohortHoldGuardSql.DeleteGuardFunctionName
        )
        && HasActiveTrigger(
            triggersByOid,
            tableOid,
            truncateTriggerName,
            cohortSchema,
            CohortHoldGuardSql.TruncateGuardFunctionName
        );

    private async Task<bool> InstallMissingHoldGuardsAsync(
        DbContext dbContext,
        CohortConnectionLease lease,
        string cohortSchema,
        IReadOnlyList<RetainedEntityMetadata> entities,
        CancellationToken cancellationToken
    )
    {
        var currentTarget = $"{cohortSchema} hold-guard functions";

        await using var uow = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            await using (
                var lockCmd = new NpgsqlCommand(
                    "SELECT pg_advisory_xact_lock(hashtextextended(@lockKey, 0));",
                    uow.Connection,
                    uow.Transaction
                )
            )
            {
                lockCmd.Parameters.AddWithValue("lockKey", $"cohort:readiness:{cohortSchema}");
                await lockCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            var needsFunctions = await HasMissingHoldGuardFunctionsAsync(
                    uow.Connection,
                    uow.Transaction,
                    cohortSchema,
                    cancellationToken
                )
                .ConfigureAwait(false);

            var checkResult = await FindTargetsNeedingTriggersAsync(
                    uow.Connection,
                    uow.Transaction,
                    cohortSchema,
                    entities,
                    cancellationToken
                )
                .ConfigureAwait(false);

            var targetsNeedingTriggers = checkResult.TargetsNeedingTriggers;
            targetsNeedingTriggers.Sort(
                static (a, b) =>
                {
                    var cmp = StringComparer.Ordinal.Compare(a.Schema, b.Schema);
                    if (cmp != 0)
                    {
                        return cmp;
                    }

                    cmp = StringComparer.Ordinal.Compare(a.TableName, b.TableName);
                    if (cmp != 0)
                    {
                        return cmp;
                    }

                    return StringComparer.Ordinal.Compare(
                        a.EntityId.ToString("D"),
                        b.EntityId.ToString("D")
                    );
                }
            );

            if (needsFunctions)
            {
                var functionsSql = CohortHoldGuardSql.BuildCreateHoldGuardFunctionsSql(
                    cohortSchema
                );
                await PostgresUnitOfWork
                    .ExecuteNonQueryAsync(
                        uow.Connection,
                        uow.Transaction,
                        functionsSql,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            foreach (var target in targetsNeedingTriggers)
            {
                currentTarget = $"{target.Schema}.{target.TableName}";
                var triggerSql = CohortHoldGuardSql.BuildGuardHeldRowsSql(
                    target.TableName,
                    target.EntityId,
                    target.Schema,
                    cohortSchema
                );
                await PostgresUnitOfWork
                    .ExecuteNonQueryAsync(
                        uow.Connection,
                        uow.Transaction,
                        triggerSql,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            await uow.CommitAsync(cancellationToken).ConfigureAwait(false);
            return checkResult.HasPartitionedTables;
        }
        catch (PostgresException ex)
        {
            await uow.RollbackAsync(CancellationToken.None).ConfigureAwait(false);

            if (
                string.Equals(
                    ex.SqlState,
                    PostgresErrorCodes.InsufficientPrivilege,
                    StringComparison.Ordinal
                )
            )
            {
                throw new CohortReadinessException([
                    $"Insufficient PostgreSQL privileges to install Cohort hold-guard functions or triggers for '{currentTarget}': {ex.MessageText}",
                ]);
            }

            if (
                string.Equals(
                    ex.SqlState,
                    PostgresErrorCodes.LockNotAvailable,
                    StringComparison.Ordinal
                )
            )
            {
                throw new CohortReadinessException([
                    $"Timed out waiting for lock (lock_timeout={options.LockTimeout}) while installing Cohort hold-guard trigger on '{currentTarget}': {ex.MessageText}",
                ]);
            }

            throw new CohortReadinessException([
                $"Failed to install Cohort hold-guard objects for '{currentTarget}' (SQLSTATE {ex.SqlState}): {ex.MessageText}",
            ]);
        }
    }

    private static async Task VerifyCrossTenancyRlsCascadesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<RetainedEntityMetadata> entities,
        CancellationToken cancellationToken
    )
    {
        var hasTenantless = false;
        var hasTenanted = false;
        for (var i = 0; i < entities.Count; i++)
        {
            if (entities[i].IsTenantless)
            {
                hasTenantless = true;
            }
            else
            {
                hasTenanted = true;
            }

            if (hasTenantless && hasTenanted)
            {
                break;
            }
        }

        if (!hasTenantless || !hasTenanted)
        {
            return;
        }

        var edgesByParentRoot =
            new Dictionary<(string Schema, string Table), List<CascadeRlsEdge>>();
        await using (
            var cmd = new NpgsqlCommand(
                """
                WITH RECURSIVE table_roots AS (
                    SELECT
                        c.oid AS rel_oid,
                        c.oid AS root_oid
                    FROM pg_catalog.pg_class c
                    WHERE c.relkind IN ('r', 'p')
                      AND NOT EXISTS (
                          SELECT 1
                          FROM pg_catalog.pg_inherits i
                          JOIN pg_catalog.pg_class p
                            ON p.oid = i.inhparent
                          WHERE i.inhrelid = c.oid
                            AND p.relkind = 'p'
                      )
                    UNION ALL
                    SELECT
                        i.inhrelid AS rel_oid,
                        tr.root_oid AS root_oid
                    FROM pg_catalog.pg_inherits i
                    JOIN pg_catalog.pg_class p
                      ON p.oid = i.inhparent
                    JOIN table_roots tr
                      ON tr.rel_oid = i.inhparent
                    WHERE p.relkind = 'p'
                )
                SELECT
                    child_ns.nspname::text AS child_schema,
                    child_cls.relname::text AS child_table,
                    child_root_ns.nspname::text AS child_root_schema,
                    child_root_cls.relname::text AS child_root_table,
                    (
                        SELECT array_agg(a.attname::text ORDER BY u.ord)
                        FROM unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
                        JOIN pg_catalog.pg_attribute a
                          ON a.attrelid = con.conrelid
                         AND a.attnum = u.attnum
                    ) AS child_cols,
                    parent_ns.nspname::text AS parent_schema,
                    parent_cls.relname::text AS parent_table,
                    parent_root_ns.nspname::text AS parent_root_schema,
                    parent_root_cls.relname::text AS parent_root_table,
                    (
                        SELECT array_agg(a.attname::text ORDER BY u.ord)
                        FROM unnest(con.confkey) WITH ORDINALITY AS u(attnum, ord)
                        JOIN pg_catalog.pg_attribute a
                          ON a.attrelid = con.confrelid
                         AND a.attnum = u.attnum
                    ) AS parent_cols,
                    COALESCE(
                        CASE
                            WHEN child_root_cls.relrowsecurity
                                THEN child_root_ns.nspname::text || '.' || child_root_cls.relname::text
                        END,
                        CASE
                            WHEN child_cls.relrowsecurity
                                THEN child_ns.nspname::text || '.' || child_cls.relname::text
                        END,
                        (
                            SELECT pc_ns.nspname::text || '.' || pc.relname::text
                            FROM table_roots pt
                            JOIN pg_catalog.pg_class pc
                              ON pc.oid = pt.rel_oid
                            JOIN pg_catalog.pg_namespace pc_ns
                              ON pc_ns.oid = pc.relnamespace
                            WHERE pt.root_oid = child_root_cls.oid
                              AND pc.relrowsecurity
                            ORDER BY pc_ns.nspname, pc.relname
                            LIMIT 1
                        )
                    ) AS rls_table_name
                FROM pg_catalog.pg_constraint con
                JOIN pg_catalog.pg_class child_cls
                  ON child_cls.oid = con.conrelid
                JOIN pg_catalog.pg_namespace child_ns
                  ON child_ns.oid = child_cls.relnamespace
                LEFT JOIN table_roots child_tr
                  ON child_tr.rel_oid = con.conrelid
                JOIN pg_catalog.pg_class child_root_cls
                  ON child_root_cls.oid = COALESCE(child_tr.root_oid, con.conrelid)
                JOIN pg_catalog.pg_namespace child_root_ns
                  ON child_root_ns.oid = child_root_cls.relnamespace
                JOIN pg_catalog.pg_class parent_cls
                  ON parent_cls.oid = con.confrelid
                JOIN pg_catalog.pg_namespace parent_ns
                  ON parent_ns.oid = parent_cls.relnamespace
                LEFT JOIN table_roots parent_tr
                  ON parent_tr.rel_oid = con.confrelid
                JOIN pg_catalog.pg_class parent_root_cls
                  ON parent_root_cls.oid = COALESCE(parent_tr.root_oid, con.confrelid)
                JOIN pg_catalog.pg_namespace parent_root_ns
                  ON parent_root_ns.oid = parent_root_cls.relnamespace
                WHERE con.contype = 'f'
                  AND con.conparentid = 0
                  AND con.confdeltype = 'c'
                  AND child_ns.nspname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY con.oid;
                """,
                connection,
                transaction
            )
        )
        {
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
                .ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var edge = new CascadeRlsEdge(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetString(3),
                    reader.GetFieldValue<string[]>(4),
                    reader.GetString(5),
                    reader.GetString(6),
                    reader.GetString(7),
                    reader.GetString(8),
                    reader.GetFieldValue<string[]>(9),
                    reader.IsDBNull(10) ? null : reader.GetString(10)
                );

                var parentRoot = (edge.ParentRootSchema, edge.ParentRootTable);
                if (!edgesByParentRoot.TryGetValue(parentRoot, out var list))
                {
                    list = [];
                    edgesByParentRoot[parentRoot] = list;
                }

                list.Add(edge);
            }
        }

        if (edgesByParentRoot.Count == 0)
        {
            return;
        }

        var ownersByTable =
            new Dictionary<(string Schema, string Table), List<RetainedEntityMetadata>>();
        foreach (var entity in entities)
        {
            var seenOwned = new HashSet<(string Schema, string Table)>();
            foreach (var ownedTable in entity.EnumerateOwnedTables())
            {
                if (!seenOwned.Add(ownedTable))
                {
                    continue;
                }

                if (!ownersByTable.TryGetValue(ownedTable, out var owners))
                {
                    owners = [];
                    ownersByTable[ownedTable] = owners;
                }

                owners.Add(entity);
            }
        }

        var violations =
            new List<(
                string ParentName,
                bool ParentTenantless,
                string ChildName,
                bool ChildTenantless,
                string RlsTableName
            )>();
        var seenPairs = new HashSet<(Guid ParentId, Guid ChildId)>();

        foreach (var parentEntity in entities)
        {
            var tptLinks = parentEntity.TptHierarchy?.InheritanceLinks ?? [];
            var queue = new Queue<((string Schema, string Table) Table, string? FirstRlsTable)>();
            var visited = new HashSet<((string Schema, string Table) Table, bool HasRls)>();

            var seenStartTables = new HashSet<(string Schema, string Table)>();
            foreach (var physicalTable in parentEntity.PhysicalTables)
            {
                var startTable = (physicalTable.Schema, physicalTable.TableName);
                if (seenStartTables.Add(startTable))
                {
                    queue.Enqueue((startTable, null));
                }
            }

            while (queue.Count > 0)
            {
                var (currentTable, firstRlsTable) = queue.Dequeue();
                if (!edgesByParentRoot.TryGetValue(currentTable, out var outgoing))
                {
                    continue;
                }

                foreach (var edge in outgoing)
                {
                    if (MatchesAnyTptInheritanceLink(tptLinks, edge))
                    {
                        continue;
                    }

                    var nextTable = (edge.ChildRootSchema, edge.ChildRootTable);
                    var nextRlsTable = firstRlsTable ?? edge.RlsTableName;

                    if (
                        nextRlsTable is not null
                        && ownersByTable.TryGetValue(nextTable, out var targetEntities)
                    )
                    {
                        foreach (var childEntity in targetEntities)
                        {
                            if (
                                childEntity.EntityId != parentEntity.EntityId
                                && childEntity.IsTenantless != parentEntity.IsTenantless
                                && seenPairs.Add((parentEntity.EntityId, childEntity.EntityId))
                            )
                            {
                                violations.Add(
                                    (
                                        parentEntity.EntityType.Name,
                                        parentEntity.IsTenantless,
                                        childEntity.EntityType.Name,
                                        childEntity.IsTenantless,
                                        nextRlsTable
                                    )
                                );
                            }
                        }
                    }

                    if (visited.Add((nextTable, nextRlsTable is not null)))
                    {
                        queue.Enqueue((nextTable, nextRlsTable));
                    }
                }
            }
        }

        if (violations.Count == 0)
        {
            return;
        }

        violations.Sort(
            static (a, b) =>
            {
                var cmp = StringComparer.Ordinal.Compare(a.ParentName, b.ParentName);
                if (cmp != 0)
                {
                    return cmp;
                }

                cmp = StringComparer.Ordinal.Compare(a.ChildName, b.ChildName);
                return cmp != 0
                    ? cmp
                    : StringComparer.Ordinal.Compare(a.RlsTableName, b.RlsTableName);
            }
        );

        var errors = new List<string>(violations.Count);
        foreach (var v in violations)
        {
            var parentKind = v.ParentTenantless ? "[RetentionTenantless]" : "tenanted";
            var childKind = v.ChildTenantless ? "[RetentionTenantless]" : "tenanted";
            errors.Add(
                $"MultiTenant readiness refused cross-tenancy ON DELETE CASCADE from {parentKind} entity '{v.ParentName}' to {childKind} entity '{v.ChildName}' across RLS-enabled table '{v.RlsTableName}'."
            );
        }

        throw new CohortReadinessException(errors);
    }

    private static bool MatchesAnyTptInheritanceLink(
        IReadOnlyList<TptInheritanceLink> links,
        CascadeRlsEdge edge
    )
    {
        for (var i = 0; i < links.Count; i++)
        {
            var link = links[i];
            if (
                (edge.ChildSchema, edge.ChildTable) == (link.ChildSchema, link.ChildTable)
                && (edge.ParentSchema, edge.ParentTable) == (link.ParentSchema, link.ParentTable)
                && edge.ChildColumns.SequenceEqual(link.ChildPkColumns, StringComparer.Ordinal)
                && edge.ParentColumns.SequenceEqual(link.ParentPkColumns, StringComparer.Ordinal)
            )
            {
                return true;
            }
        }

        return false;
    }

    private readonly record struct TriggerState(
        string EnabledState,
        string FunctionSchema,
        string FunctionName
    );

    private readonly record struct TriggerTarget(
        string Schema,
        string TableName,
        Guid EntityId,
        Type EntityType
    );

    private readonly record struct TableIdentity(uint Oid, string RelKind);

    private readonly record struct PartitionDescendant(uint Oid, string RelKind);

    private sealed record CascadeRlsEdge(
        string ChildSchema,
        string ChildTable,
        string ChildRootSchema,
        string ChildRootTable,
        IReadOnlyList<string> ChildColumns,
        string ParentSchema,
        string ParentTable,
        string ParentRootSchema,
        string ParentRootTable,
        IReadOnlyList<string> ParentColumns,
        string? RlsTableName
    );
}
