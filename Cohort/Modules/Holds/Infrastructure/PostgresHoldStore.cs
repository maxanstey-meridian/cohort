using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Holds.Application.Ports;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Holds.Infrastructure;

internal sealed class PostgresHoldStore(
    ICohortDbContextAccessor dbContextAccessor,
    IRetentionExecutionScope executionScope,
    CohortOptions options,
    IHoldSqlContract holdSqlContract
) : IHoldStore
{
    public async Task<PlaceHoldOutcome> PlaceAsync(
        string cohortSchema,
        RetainedEntityMetadata entity,
        PlaceHoldRequest request,
        DateTimeOffset createdAt,
        CancellationToken cancellationToken = default
    )
    {
        for (var i = 0; i < request.Row.KeyValues.Count; i++)
        {
            if (request.Row.KeyValues[i] is null)
            {
                return PlaceHoldOutcome.RowNotFound;
            }
        }

        var isTenanted =
            !entity.IsTenantless
            && entity.TenantColumn is not null
            && request.Row.TenantId is not null;

        RetentionExecutionContext executionContext = isTenanted
            ? new RetentionExecutionContext.Tenant(request.Row.TenantId!.Value)
            : new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass);

        var outcome = PlaceHoldOutcome.RowNotFound;

        await executionScope
            .RunAsync(
                executionContext,
                async () =>
                {
                    outcome = await PlaceInScopeAsync(
                            cohortSchema,
                            entity,
                            request,
                            createdAt,
                            isTenanted,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        return outcome;
    }

    public async Task RemoveAsync(
        string cohortSchema,
        Guid holdId,
        DateTimeOffset removedAt,
        CancellationToken cancellationToken = default
    )
    {
        await executionScope
            .RunAsync(
                new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass),
                async () =>
                {
                    var dbContext = dbContextAccessor.GetRequiredDbContext();
                    await using var lease = await CohortConnectionLease
                        .AcquireAsync(dbContext, cancellationToken)
                        .ConfigureAwait(false);

                    var existingTransaction =
                        dbContext.Database.CurrentTransaction?.GetDbTransaction()
                        as NpgsqlTransaction;

                    var qualifiedHoldsTable = holdSqlContract.QualifiedHoldsTable(cohortSchema);
                    await using var cmd = new NpgsqlCommand(
                        $"""
                        UPDATE {qualifiedHoldsTable}
                        SET removed_at = @now
                        WHERE hold_id = @holdId
                          AND removed_at IS NULL;
                        """,
                        lease.Connection,
                        existingTransaction
                    );
                    cmd.Parameters.AddWithValue("now", removedAt.ToUniversalTime());
                    cmd.Parameters.AddWithValue("holdId", holdId);

                    await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async Task<PlaceHoldOutcome> PlaceInScopeAsync(
        string cohortSchema,
        RetainedEntityMetadata entity,
        PlaceHoldRequest request,
        DateTimeOffset createdAt,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        var dbContext = dbContextAccessor.GetRequiredDbContext();
        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        var connection = lease.Connection;
        var existingTransaction =
            dbContext.Database.CurrentTransaction?.GetDbTransaction() as NpgsqlTransaction;

        NpgsqlTransaction? ownedTransaction = null;
        string? savepointName = null;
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
            savepointName =
                $"cohort_hold_{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)}";
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"SAVEPOINT {savepointName};",
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        var unitCompleted = false;
        try
        {
            string? previousLockTimeout = null;
            if (savepointName is not null)
            {
                previousLockTimeout = await ReadLockTimeoutAsync(
                        connection,
                        transaction,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            var lockTimeoutMs = (long)options.LockTimeout.TotalMilliseconds;
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"SET LOCAL lock_timeout = '{lockTimeoutMs.ToString(CultureInfo.InvariantCulture)}ms';",
                    cancellationToken
                )
                .ConfigureAwait(false);

            var recordKey = await LockRowAndComputeRecordKeyAsync(
                    connection,
                    transaction,
                    cohortSchema,
                    entity,
                    request.Row,
                    isTenanted,
                    cancellationToken
                )
                .ConfigureAwait(false);

            if (recordKey is null)
            {
                await RollbackUnitAsync(
                        connection,
                        transaction,
                        ownedTransaction,
                        savepointName,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                unitCompleted = true;
                return PlaceHoldOutcome.RowNotFound;
            }

            var inserted = await InsertHoldAsync(
                    connection,
                    transaction,
                    cohortSchema,
                    request,
                    recordKey,
                    createdAt,
                    cancellationToken
                )
                .ConfigureAwait(false);

            if (inserted == 0)
            {
                await RollbackUnitAsync(
                        connection,
                        transaction,
                        ownedTransaction,
                        savepointName,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                unitCompleted = true;
                return PlaceHoldOutcome.HoldIdInUse;
            }

            await CommitUnitAsync(
                    connection,
                    transaction,
                    ownedTransaction,
                    savepointName,
                    previousLockTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
            unitCompleted = true;
            return PlaceHoldOutcome.Placed;
        }
        catch
        {
            if (!unitCompleted)
            {
                await RollbackUnitAsync(
                        connection,
                        transaction,
                        ownedTransaction,
                        savepointName,
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            if (ownedTransaction is not null)
            {
                await ownedTransaction.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static async Task<string?> LockRowAndComputeRecordKeyAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string cohortSchema,
        RetainedEntityMetadata entity,
        RetainedRow row,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        var quotedCohortSchema = CohortHoldGuardSql.QuoteIdentifier(cohortSchema);
        var quotedTableSchema = CohortHoldGuardSql.QuoteIdentifier(entity.Schema!);
        var quotedTable = CohortHoldGuardSql.QuoteIdentifier(entity.TableName!);

        var keyValueExprs = new string[entity.PrimaryKeyColumns.Count];
        var predicates = new List<string>(entity.PrimaryKeyColumns.Count + (isTenanted ? 1 : 0));

        for (var i = 0; i < entity.PrimaryKeyColumns.Count; i++)
        {
            var quotedColumn = CohortHoldGuardSql.QuoteIdentifier(
                entity.PrimaryKeyColumns[i].ColumnName
            );
            keyValueExprs[i] =
                $"{quotedCohortSchema}.{CohortHoldGuardSql.KeyValueFunctionName}({quotedColumn})";
            predicates.Add($"{quotedColumn} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (isTenanted)
        {
            var quotedTenantColumn = CohortHoldGuardSql.QuoteIdentifier(
                entity.TenantColumn!.ColumnName
            );
            predicates.Add($"{quotedTenantColumn} = @tenantId");
        }

        var keyTextExpr =
            $"{quotedCohortSchema}.{CohortHoldGuardSql.KeyTextFunctionName}({string.Join(", ", keyValueExprs)})";
        var whereClause = string.Join(" AND ", predicates);

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT {keyTextExpr}
            FROM {quotedTableSchema}.{quotedTable}
            WHERE {whereClause}
            FOR UPDATE;
            """,
            connection,
            transaction
        );

        for (var i = 0; i < entity.PrimaryKeyColumns.Count; i++)
        {
            var convertedValue = ConvertColumnValue(entity.PrimaryKeyColumns[i], row.KeyValues[i]);
            cmd.Parameters.AddWithValue(
                $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                convertedValue
            );
        }

        if (isTenanted)
        {
            var convertedTenant = ConvertColumnValue(entity.TenantColumn!, row.TenantId!.Value);
            cmd.Parameters.AddWithValue("tenantId", convertedTenant);
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return reader.IsDBNull(0) ? null : reader.GetString(0);
    }

    private async Task<int> InsertHoldAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string cohortSchema,
        PlaceHoldRequest request,
        string recordKey,
        DateTimeOffset createdAt,
        CancellationToken cancellationToken
    )
    {
        var qualifiedHoldsTable = holdSqlContract.QualifiedHoldsTable(cohortSchema);

        await using var cmd = new NpgsqlCommand(
            $"""
            INSERT INTO {qualifiedHoldsTable}
                (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at)
            VALUES
                (@holdId, @entityId, @recordKey, @tenantId, @reason, @createdAt, @expiresAt)
            ON CONFLICT (hold_id) DO NOTHING;
            """,
            connection,
            transaction
        );

        cmd.Parameters.AddWithValue("holdId", request.HoldId);
        cmd.Parameters.AddWithValue("entityId", request.Row.EntityId);
        cmd.Parameters.AddWithValue("recordKey", recordKey);
        cmd.Parameters.Add(
            new NpgsqlParameter("tenantId", NpgsqlDbType.Uuid)
            {
                Value = request.Row.TenantId is { } tid ? tid : DBNull.Value,
            }
        );
        cmd.Parameters.AddWithValue("reason", request.Reason);
        cmd.Parameters.AddWithValue("createdAt", createdAt.ToUniversalTime());
        cmd.Parameters.Add(
            new NpgsqlParameter("expiresAt", NpgsqlDbType.TimestampTz)
            {
                Value = request.ExpiresAt is { } exp ? exp.ToUniversalTime() : DBNull.Value,
            }
        );

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static object ConvertColumnValue(ColumnMetadata column, object value)
    {
        if (column.ValueConverter is not { } converter)
        {
            return value;
        }

        if (converter.ModelClrType.IsInstanceOfType(value))
        {
            return converter.ConvertToProvider(value) ?? value;
        }

        if (converter.ProviderClrType.IsInstanceOfType(value))
        {
            return value;
        }

        return converter.ConvertToProvider(value) ?? value;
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

    private static async Task CommitUnitAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        NpgsqlTransaction? ownedTransaction,
        string? savepointName,
        string? previousLockTimeout,
        CancellationToken cancellationToken
    )
    {
        if (ownedTransaction is not null)
        {
            await ownedTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        if (savepointName is not null)
        {
            if (previousLockTimeout is not null)
            {
                await using var restoreCmd = new NpgsqlCommand(
                    "SELECT set_config('lock_timeout', @previousLockTimeout, true);",
                    connection,
                    transaction
                );
                restoreCmd.Parameters.AddWithValue("previousLockTimeout", previousLockTimeout);
                await restoreCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"RELEASE SAVEPOINT {savepointName};",
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    private static async Task RollbackUnitAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        NpgsqlTransaction? ownedTransaction,
        string? savepointName,
        CancellationToken cancellationToken
    )
    {
        if (ownedTransaction is not null)
        {
            await ownedTransaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        if (savepointName is not null)
        {
            await ExecuteNonQueryAsync(
                    connection,
                    transaction,
                    $"ROLLBACK TO SAVEPOINT {savepointName}; RELEASE SAVEPOINT {savepointName};",
                    cancellationToken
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
}
