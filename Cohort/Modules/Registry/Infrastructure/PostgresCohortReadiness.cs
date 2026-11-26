using System.Globalization;
using Cohort.Application;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Application;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;

namespace Cohort.Modules.Registry.Infrastructure;

internal sealed class PostgresCohortReadiness(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options,
    IRetentionExecutionScope executionScope
) : ICohortReadiness
{
    private static readonly string[] _requiredFunctionNames =
    [
        CohortHoldGuardSql.KeyValueFunctionName,
        CohortHoldGuardSql.KeyTextFunctionName,
        CohortHoldGuardSql.DeleteGuardFunctionName,
        CohortHoldGuardSql.TruncateGuardFunctionName,
    ];

    private CacheKey? _cachedKey;
    private IRetentionRegistry? _cachedRegistry;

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

        // Step A (pre-SQL, zero DB I/O): validate options, provider, and EF Core model.
        var (isNpgsql, describedProvider) = EfRetentionRegistry.InspectProvider(dbContext);
        var modelSnapshot = isNpgsql
            ? EfRetentionRegistry.BuildReadinessSnapshot(dbContext.Model)
            : null;
        var preSqlErrors = CohortReadinessValidator.Validate(
            options,
            isNpgsql,
            describedProvider,
            modelSnapshot
        );
        if (preSqlErrors.Count > 0)
        {
            throw new CohortReadinessException(preSqlErrors);
        }

        var model = dbContext.Model;
        var registry = EfRetentionRegistry.Build(model, options);

        var connection = dbContext.Database.GetDbConnection();
        var cacheKey = new CacheKey(
            model,
            connection.DataSource,
            connection.Database,
            registry.CohortSchema
        );

        if (_cachedRegistry is not null && _cachedKey == cacheKey)
        {
            return _cachedRegistry;
        }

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

        if (canCache)
        {
            _cachedKey = cacheKey;
            _cachedRegistry = registry;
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

        // Covers EF Core transactions; raw NpgsqlTransaction / TransactionScope will be widened
        // in the Phase 4 runtime slice.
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

        var entitiesNeedingTriggers = await FindEntitiesNeedingTriggersAsync(
                npgsqlConnection,
                existingTransaction,
                registry.Entities,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (needsFunctions || entitiesNeedingTriggers.Count > 0)
        {
            await InstallMissingHoldGuardsAsync(
                    npgsqlConnection,
                    existingTransaction,
                    registry.CohortSchema,
                    needsFunctions,
                    entitiesNeedingTriggers,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        // Skip caching when readiness ran inside an active caller transaction so a subsequent
        // caller rollback cannot leave stale readiness cached in this DI scope.
        return existingTransaction is null;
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

    private static async Task<List<RetainedEntityMetadata>> FindEntitiesNeedingTriggersAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<RetainedEntityMetadata> entities,
        CancellationToken cancellationToken
    )
    {
        var plainEntities = entities
            .Where(e =>
                e.MappingKind == EntityMappingKind.Plain
                && e.TableName is not null
                && e.Schema is not null
            )
            .ToList();

        if (plainEntities.Count == 0)
        {
            return [];
        }

        var schemas = plainEntities
            .Select(e => e.Schema!)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        var tables = plainEntities
            .Select(e => e.TableName!)
            .Distinct(StringComparer.Ordinal)
            .ToArray();

        var tableInfo = new Dictionary<(string Schema, string Table), TableTriggerState>();

        await using (
            var cmd = new NpgsqlCommand(
                """
                SELECT n.nspname, c.relname, c.relkind::text, t.tgname, t.tgenabled::text
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_catalog.pg_trigger t
                    ON t.tgrelid = c.oid
                   AND NOT t.tgisinternal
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
                var key = (reader.GetString(0), reader.GetString(1));
                var relkind = reader.GetString(2);
                if (!tableInfo.TryGetValue(key, out var state))
                {
                    state = new TableTriggerState(relkind);
                    tableInfo[key] = state;
                }

                if (!reader.IsDBNull(3))
                {
                    var triggerName = reader.GetString(3);
                    var enabledState = reader.IsDBNull(4) ? "O" : reader.GetString(4);
                    state.Triggers[triggerName] = enabledState;
                }
            }
        }

        var missing = new List<RetainedEntityMetadata>();
        foreach (var entity in plainEntities)
        {
            var key = (entity.Schema!, entity.TableName!);
            if (tableInfo.TryGetValue(key, out var state))
            {
                // Skip declaratively partitioned tables so Phase 4 sweep-purge boundaries
                // are not pre-empted by PG 0A000 transition-table restrictions.
                if (string.Equals(state.RelKind, "p", StringComparison.Ordinal))
                {
                    continue;
                }

                var deleteTriggerName = CohortHoldGuardSql.DeleteTriggerName(entity.EntityId);
                var truncateTriggerName = CohortHoldGuardSql.TruncateTriggerName(entity.EntityId);

                var hasActiveDelete =
                    state.Triggers.TryGetValue(deleteTriggerName, out var deleteEnabled)
                    && !string.Equals(deleteEnabled, "D", StringComparison.Ordinal);
                var hasActiveTruncate =
                    state.Triggers.TryGetValue(truncateTriggerName, out var truncateEnabled)
                    && !string.Equals(truncateEnabled, "D", StringComparison.Ordinal);

                if (hasActiveDelete && hasActiveTruncate)
                {
                    continue;
                }
            }

            missing.Add(entity);
        }

        return missing;
    }

    private async Task InstallMissingHoldGuardsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? existingTransaction,
        string cohortSchema,
        bool needsFunctions,
        List<RetainedEntityMetadata> entitiesNeedingTriggers,
        CancellationToken cancellationToken
    )
    {
        var lockTimeoutMs = (long)options.LockTimeout.TotalMilliseconds;
        var currentTarget = $"{cohortSchema} hold-guard functions";

        NpgsqlTransaction? ownedTransaction = null;
        string? savepointName = null;
        string? previousLockTimeout = null;
        var savepointReleased = false;
        var transaction = existingTransaction;

        if (transaction is null)
        {
            ownedTransaction = await connection
                .BeginTransactionAsync(cancellationToken)
                .ConfigureAwait(false);
            transaction = ownedTransaction;
        }
        else
        {
            previousLockTimeout = await ReadLockTimeoutAsync(
                    connection,
                    transaction,
                    cancellationToken
                )
                .ConfigureAwait(false);

            savepointName =
                $"cohort_readiness_{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)}";
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"SAVEPOINT {savepointName};",
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        try
        {
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"SET LOCAL lock_timeout = '{lockTimeoutMs.ToString(CultureInfo.InvariantCulture)}ms';",
                    cancellationToken
                )
                .ConfigureAwait(false);

            if (needsFunctions)
            {
                var functionsSql = CohortHoldGuardSql.BuildCreateHoldGuardFunctionsSql(
                    cohortSchema
                );
                await ExecuteNonQueryAsync(connection, transaction, functionsSql, cancellationToken)
                    .ConfigureAwait(false);
            }

            foreach (var entity in entitiesNeedingTriggers)
            {
                currentTarget = $"{entity.Schema}.{entity.TableName}";
                var triggerSql = CohortHoldGuardSql.BuildGuardHeldRowsSql(
                    entity.TableName!,
                    entity.EntityId,
                    entity.Schema,
                    cohortSchema
                );
                await ExecuteNonQueryAsync(connection, transaction, triggerSql, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (ownedTransaction is not null)
            {
                await ownedTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            else if (savepointName is not null)
            {
                await ExecuteNonQueryAsync(
                        connection,
                        transaction,
                        $"RELEASE SAVEPOINT {savepointName};",
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                savepointReleased = true;
            }
        }
        catch (PostgresException ex)
        {
            if (!savepointReleased)
            {
                await RollbackInstallUnitAsync(
                        connection,
                        transaction,
                        ownedTransaction,
                        savepointName
                    )
                    .ConfigureAwait(false);
            }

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
        catch
        {
            if (!savepointReleased)
            {
                await RollbackInstallUnitAsync(
                        connection,
                        transaction,
                        ownedTransaction,
                        savepointName
                    )
                    .ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            // In PostgreSQL, ROLLBACK TO SAVEPOINT reverts SET LOCAL lock_timeout automatically,
            // whereas RELEASE SAVEPOINT leaves it active for the rest of the caller's transaction.
            if (savepointReleased && previousLockTimeout is not null)
            {
                await RestoreLockTimeoutAsync(connection, transaction, previousLockTimeout)
                    .ConfigureAwait(false);
            }

            if (ownedTransaction is not null)
            {
                await ownedTransaction.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static async Task<string> ReadLockTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT current_setting('lock_timeout');",
            connection,
            transaction
        );
        var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result as string ?? "0";
    }

    private static async Task RestoreLockTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string previousLockTimeout
    )
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT set_config('lock_timeout', @previousLockTimeout, true);",
            connection,
            transaction
        );
        cmd.Parameters.AddWithValue("previousLockTimeout", previousLockTimeout);
        await cmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
    }

    private static async Task RollbackInstallUnitAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        NpgsqlTransaction? ownedTransaction,
        string? savepointName
    )
    {
        if (ownedTransaction is not null)
        {
            await ownedTransaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            return;
        }

        if (savepointName is not null)
        {
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"ROLLBACK TO SAVEPOINT {savepointName};",
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"RELEASE SAVEPOINT {savepointName};",
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
    }

    private static async Task ExecuteNonQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string sql,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private readonly record struct CacheKey(
        IModel Model,
        string DataSource,
        string Database,
        string CohortSchema
    );

    private sealed class TableTriggerState(string relKind)
    {
        public string RelKind { get; } = relKind;

        public Dictionary<string, string> Triggers { get; } = new(StringComparer.Ordinal);
    }
}
