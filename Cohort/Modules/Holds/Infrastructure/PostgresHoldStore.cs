using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Holds.Application.Ports;
using Cohort.Modules.Holds.Contracts;
using Cohort.Modules.Registry.Contracts;
using Npgsql;
using NpgsqlTypes;
using CohortConnectionLease = Cohort.Infrastructure.Postgres.CohortConnectionLease;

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
                    await using var unitOfWork = await PostgresUnitOfWork
                        .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
                        .ConfigureAwait(false);

                    var qualifiedHoldsTable = holdSqlContract.QualifiedHoldsTable(cohortSchema);
                    await using var cmd = new NpgsqlCommand(
                        $"""
                        UPDATE {qualifiedHoldsTable}
                        SET removed_at = @now
                        WHERE hold_id = @holdId
                          AND removed_at IS NULL;
                        """,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    );
                    cmd.Parameters.AddWithValue("now", removedAt.ToUniversalTime());
                    cmd.Parameters.AddWithValue("holdId", holdId);

                    await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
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
        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);

        await EnsureTableIsNotPartitionedAsync(
                unitOfWork.Connection,
                unitOfWork.Transaction,
                entity,
                cancellationToken
            )
            .ConfigureAwait(false);

        var recordKey = await LockRowAndComputeRecordKeyAsync(
                unitOfWork.Connection,
                unitOfWork.Transaction,
                cohortSchema,
                entity,
                request.Row,
                isTenanted,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (recordKey is null)
        {
            await unitOfWork.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return PlaceHoldOutcome.RowNotFound;
        }

        var inserted = await InsertHoldAsync(
                unitOfWork.Connection,
                unitOfWork.Transaction,
                cohortSchema,
                request,
                recordKey,
                createdAt,
                cancellationToken
            )
            .ConfigureAwait(false);

        if (inserted == 0)
        {
            await unitOfWork.RollbackAsync(cancellationToken).ConfigureAwait(false);
            return PlaceHoldOutcome.HoldIdInUse;
        }

        await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
        return PlaceHoldOutcome.Placed;
    }

    private static async Task EnsureTableIsNotPartitionedAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        RetainedEntityMetadata entity,
        CancellationToken cancellationToken
    )
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT c.relkind::text
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = @schema
              AND c.relname = @table;
            """,
            connection,
            transaction
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("schema", NpgsqlDbType.Text) { Value = entity.Schema! }
        );
        cmd.Parameters.Add(
            new NpgsqlParameter("table", NpgsqlDbType.Text) { Value = entity.TableName! }
        );

        var relkind =
            await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string;
        if (string.Equals(relkind, "p", StringComparison.Ordinal))
        {
            throw new NotImplementedException("Not implemented: slice 'sweep-purge'");
        }
    }

    private static async Task<string?> LockRowAndComputeRecordKeyAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        RetainedEntityMetadata entity,
        RetainedRow row,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        var quotedTableSchema = CohortHoldGuardSql.QuoteIdentifier(entity.Schema!);
        var quotedTable = CohortHoldGuardSql.QuoteIdentifier(entity.TableName!);

        var quotedPkColumns = new string[entity.PrimaryKeyColumns.Count];
        var predicates = new List<string>(entity.PrimaryKeyColumns.Count + (isTenanted ? 1 : 0));

        for (var i = 0; i < entity.PrimaryKeyColumns.Count; i++)
        {
            var quotedColumn = CohortHoldGuardSql.QuoteIdentifier(
                entity.PrimaryKeyColumns[i].ColumnName
            );
            quotedPkColumns[i] = quotedColumn;
            predicates.Add($"{quotedColumn} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (isTenanted)
        {
            var quotedTenantColumn = CohortHoldGuardSql.QuoteIdentifier(
                entity.TenantColumn!.ColumnName
            );
            predicates.Add($"{quotedTenantColumn} = @tenantId");
        }

        var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkColumns);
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
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    entity.PrimaryKeyColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    row.KeyValues[i]
                )
            );
        }

        if (isTenanted)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(
                    entity.TenantColumn!,
                    row.TenantId!.Value
                )
            );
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
        NpgsqlTransaction? transaction,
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
}
