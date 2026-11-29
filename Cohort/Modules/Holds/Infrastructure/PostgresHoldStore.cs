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

/// <summary>
/// PostgreSQL adapter for placing and removing per-row legal holds: locks the target row via
/// <see cref="PostgresRowLocatorSql"/> before inserting into <c>retention_holds</c> and enforces
/// tenant-scoped removal in multi-tenant hosts.
/// </summary>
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
        Guid? tenantId,
        DateTimeOffset removedAt,
        CancellationToken cancellationToken = default
    )
    {
        var isMultiTenant = options.TenancyMode == TenancyMode.MultiTenant;
        RetentionExecutionContext executionContext =
            isMultiTenant && tenantId is { } scopedTenantId
                ? new RetentionExecutionContext.Tenant(scopedTenantId)
                : new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass);

        await executionScope
            .RunAsync(
                executionContext,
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
                    var tenantPredicate = isMultiTenant
                        ? tenantId is not null
                            ? "\n  AND tenant_id = @tenantId"
                            : "\n  AND tenant_id IS NULL"
                        : string.Empty;

                    await using var cmd = new NpgsqlCommand(
                        $"""
                        UPDATE {qualifiedHoldsTable}
                        SET removed_at = @now
                        WHERE hold_id = @holdId{tenantPredicate}
                          AND removed_at IS NULL;
                        """,
                        unitOfWork.Connection,
                        unitOfWork.Transaction
                    );
                    cmd.Parameters.AddWithValue("now", removedAt.ToUniversalTime());
                    cmd.Parameters.AddWithValue("holdId", holdId);
                    if (isMultiTenant && tenantId is { } boundTenantId)
                    {
                        cmd.Parameters.Add(
                            new NpgsqlParameter("tenantId", NpgsqlDbType.Uuid)
                            {
                                Value = boundTenantId,
                            }
                        );
                    }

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
        switch (entity.MappingKind)
        {
            case EntityMappingKind.Tpc:
                foreach (var target in entity.PhysicalTables)
                {
                    var key = await LockSingleTableRowAsync(
                            connection,
                            transaction,
                            cohortSchema,
                            target.Schema,
                            target.TableName,
                            target.PrimaryKeyColumns,
                            target.TenantColumn,
                            tphFilter: null,
                            row,
                            isTenanted,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (key is not null)
                    {
                        return key;
                    }
                }

                return null;

            case EntityMappingKind.Tpt:
                return await LockTptRowAsync(
                        connection,
                        transaction,
                        cohortSchema,
                        entity,
                        row,
                        isTenanted,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            default:
                if (entity.Schema is null || entity.TableName is null)
                {
                    return null;
                }

                return await LockSingleTableRowAsync(
                        connection,
                        transaction,
                        cohortSchema,
                        entity.Schema,
                        entity.TableName,
                        entity.PrimaryKeyColumns,
                        entity.TenantColumn,
                        entity.MappingKind == EntityMappingKind.Tph ? entity.TphFilter : null,
                        row,
                        isTenanted,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }
    }

    private static async Task<string?> LockSingleTableRowAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        string schema,
        string tableName,
        IReadOnlyList<ColumnMetadata> primaryKeyColumns,
        ColumnMetadata? tenantColumn,
        TphFilterMetadata? tphFilter,
        RetainedRow row,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        var quotedPkOnT = PostgresRowLocatorSql.BuildQuotedPkColumns(
            primaryKeyColumns,
            aliasPrefix: "t"
        );
        var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkOnT);

        await using var cmd = PostgresRowLocatorSql.BuildSingleTableRowLockCommand(
            connection,
            transaction,
            schema,
            tableName,
            primaryKeyColumns,
            row.KeyValues,
            selectClause: keyTextExpr,
            tenantColumn: isTenanted ? tenantColumn : null,
            tenantId: isTenanted ? row.TenantId : null,
            filterByTenant: isTenanted,
            projectTenantColumn: false,
            tphFilter
        );

        if (cmd is null)
        {
            return null;
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return reader.IsDBNull(0) ? null : reader.GetString(0);
    }

    private static async Task<string?> LockTptRowAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string cohortSchema,
        RetainedEntityMetadata entity,
        RetainedRow row,
        bool isTenanted,
        CancellationToken cancellationToken
    )
    {
        var quotedPkOnT = PostgresRowLocatorSql.BuildQuotedPkColumns(
            entity.PrimaryKeyColumns,
            aliasPrefix: "t"
        );
        var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(cohortSchema, quotedPkOnT);

        await using var cmd = PostgresRowLocatorSql.BuildTptRowLockCommand(
            connection,
            transaction,
            entity,
            row.KeyValues,
            selectClause: keyTextExpr,
            tenantId: isTenanted ? row.TenantId : null,
            filterByTenant: isTenanted,
            projectTenantColumn: false,
            out _
        );

        if (cmd is null)
        {
            return null;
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
