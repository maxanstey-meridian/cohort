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
        if (
            tphFilter is { MatchesAllRows: false } emptyFilter
            && emptyFilter.IncludedDiscriminatorValues.Count == 0
        )
        {
            return null;
        }

        var quotedTableSchema = CohortHoldGuardSql.QuoteIdentifier(schema);
        var quotedTable = CohortHoldGuardSql.QuoteIdentifier(tableName);

        var quotedPkColumns = new string[primaryKeyColumns.Count];
        var predicates = new List<string>(primaryKeyColumns.Count + 2);

        for (var i = 0; i < primaryKeyColumns.Count; i++)
        {
            var quotedColumn = CohortHoldGuardSql.QuoteIdentifier(primaryKeyColumns[i].ColumnName);
            quotedPkColumns[i] = quotedColumn;
            predicates.Add($"{quotedColumn} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        if (isTenanted && tenantColumn is not null)
        {
            var quotedTenantColumn = CohortHoldGuardSql.QuoteIdentifier(tenantColumn.ColumnName);
            predicates.Add($"{quotedTenantColumn} = @tenantId");
        }

        if (tphFilter is { MatchesAllRows: false } filter)
        {
            var quotedDiscColumn = CohortHoldGuardSql.QuoteIdentifier(
                filter.DiscriminatorColumn.ColumnName
            );
            var discParams = new string[filter.IncludedDiscriminatorValues.Count];
            for (var i = 0; i < filter.IncludedDiscriminatorValues.Count; i++)
            {
                discParams[i] = $"@disc{i.ToString(CultureInfo.InvariantCulture)}";
            }

            predicates.Add($"{quotedDiscColumn} IN ({string.Join(", ", discParams)})");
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

        for (var i = 0; i < primaryKeyColumns.Count; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    primaryKeyColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    row.KeyValues[i]
                )
            );
        }

        if (isTenanted && tenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(tenantColumn, row.TenantId!.Value)
            );
        }

        if (tphFilter is { MatchesAllRows: false } activeFilter)
        {
            for (var i = 0; i < activeFilter.IncludedDiscriminatorValues.Count; i++)
            {
                cmd.Parameters.Add(
                    PostgresParameterBinder.CreateTypedParameter(
                        activeFilter.DiscriminatorColumn,
                        $"disc{i.ToString(CultureInfo.InvariantCulture)}",
                        activeFilter.IncludedDiscriminatorValues[i]
                    )
                );
            }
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
        if (
            entity.TptHierarchy is not { } hierarchy
            || entity.Schema is null
            || entity.TableName is null
        )
        {
            return null;
        }

        var quotedOwningSchema = CohortHoldGuardSql.QuoteIdentifier(entity.Schema);
        var quotedOwningTable = CohortHoldGuardSql.QuoteIdentifier(entity.TableName);

        var pkCount = entity.PrimaryKeyColumns.Count;
        var quotedOwningPkColumns = new string[pkCount];
        var predicates = new List<string>(
            pkCount + (isTenanted ? 1 : 0) + hierarchy.ExcludedSubtypeTables.Count
        );

        for (var i = 0; i < pkCount; i++)
        {
            var qualifiedPk =
                $"t.{CohortHoldGuardSql.QuoteIdentifier(entity.PrimaryKeyColumns[i].ColumnName)}";
            quotedOwningPkColumns[i] = qualifiedPk;
            predicates.Add($"{qualifiedPk} = @pk{i.ToString(CultureInfo.InvariantCulture)}");
        }

        var joins = new List<string>(hierarchy.AncestorTables.Count);
        var lockTargets = new List<string>(1 + hierarchy.AncestorTables.Count) { "t" };

        for (var i = 0; i < hierarchy.AncestorTables.Count; i++)
        {
            var ancestor = hierarchy.AncestorTables[i];
            var alias = $"a{i.ToString(CultureInfo.InvariantCulture)}";
            lockTargets.Add(alias);

            var joinConditions = new string[pkCount];
            for (var k = 0; k < pkCount; k++)
            {
                var ancestorPk = CohortHoldGuardSql.QuoteIdentifier(
                    ancestor.PrimaryKeyColumns[k].ColumnName
                );
                joinConditions[k] = $"{alias}.{ancestorPk} = {quotedOwningPkColumns[k]}";
            }

            var quotedAncestorSchema = CohortHoldGuardSql.QuoteIdentifier(ancestor.Schema);
            var quotedAncestorTable = CohortHoldGuardSql.QuoteIdentifier(ancestor.TableName);
            joins.Add(
                $"JOIN {quotedAncestorSchema}.{quotedAncestorTable} {alias} ON {string.Join(" AND ", joinConditions)}"
            );
        }

        ColumnMetadata? boundTenantColumn = null;
        if (isTenanted)
        {
            string tenantAlias;
            if (hierarchy.TenantTableIndex is { } tenantIdx and >= 0)
            {
                tenantAlias = $"a{tenantIdx.ToString(CultureInfo.InvariantCulture)}";
                boundTenantColumn = hierarchy.AncestorTables[tenantIdx].TenantColumn
                    ?? entity.TenantColumn;
            }
            else
            {
                tenantAlias = "t";
                boundTenantColumn = entity.TenantColumn;
            }

            if (boundTenantColumn is not null)
            {
                var quotedTenantColumn = CohortHoldGuardSql.QuoteIdentifier(
                    boundTenantColumn.ColumnName
                );
                predicates.Add($"{tenantAlias}.{quotedTenantColumn} = @tenantId");
            }
        }

        for (var j = 0; j < hierarchy.ExcludedSubtypeTables.Count; j++)
        {
            var excluded = hierarchy.ExcludedSubtypeTables[j];
            var exAlias = $"ex{j.ToString(CultureInfo.InvariantCulture)}";

            var exConditions = new string[pkCount];
            for (var k = 0; k < pkCount; k++)
            {
                var excludedPk = CohortHoldGuardSql.QuoteIdentifier(
                    excluded.PrimaryKeyColumns[k].ColumnName
                );
                exConditions[k] = $"{exAlias}.{excludedPk} = {quotedOwningPkColumns[k]}";
            }

            var quotedExcludedSchema = CohortHoldGuardSql.QuoteIdentifier(excluded.Schema);
            var quotedExcludedTable = CohortHoldGuardSql.QuoteIdentifier(excluded.TableName);
            predicates.Add(
                $"NOT EXISTS (SELECT 1 FROM {quotedExcludedSchema}.{quotedExcludedTable} {exAlias} WHERE {string.Join(" AND ", exConditions)})"
            );
        }

        var keyTextExpr = CohortHoldGuardSql.BuildKeyTextExpression(
            cohortSchema,
            quotedOwningPkColumns
        );
        var joinClause = joins.Count > 0 ? "\n" + string.Join("\n", joins) : string.Empty;
        var whereClause = string.Join(" AND ", predicates);
        var forUpdateClause = $"FOR UPDATE OF {string.Join(", ", lockTargets)}";

        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT {keyTextExpr}
            FROM {quotedOwningSchema}.{quotedOwningTable} t{joinClause}
            WHERE {whereClause}
            {forUpdateClause};
            """,
            connection,
            transaction
        );

        for (var i = 0; i < pkCount; i++)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(
                    entity.PrimaryKeyColumns[i],
                    $"pk{i.ToString(CultureInfo.InvariantCulture)}",
                    row.KeyValues[i]
                )
            );
        }

        if (isTenanted && boundTenantColumn is not null)
        {
            cmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(
                    boundTenantColumn,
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
