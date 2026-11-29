using System.Diagnostics;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

/// <summary>
/// Writes run lifecycle rows (<c>retention_runs</c>) and per-entity summary counts
/// (<c>retention_run_entity_summaries</c>) to PostgreSQL, auto-committing single-row writes when
/// no caller transaction is active and enlisting via savepoints when one is.
/// </summary>
internal sealed class PostgresRetentionRunLedger(
    ICohortDbContextAccessor dbContextAccessor,
    CohortOptions options
) : IRetentionRunLedger
{
    public async Task<Guid> BeginRunAsync(
        string cohortSchema,
        Guid? tenantId,
        string runKind,
        DateTimeOffset startedAt,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentException.ThrowIfNullOrWhiteSpace(runKind);

        var runId = Guid.NewGuid();
        var runsTable = PostgresBatchSweepEngine.QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunsTable
        );

        await ExecuteSingleRowWriteAsync(
                async (connection, transaction, ct) =>
                {
                    await using var cmd = new NpgsqlCommand(
                        $"""
                        INSERT INTO {runsTable}
                            (run_id, tenant_id, run_kind, status, started_at, completed_at)
                        VALUES
                            (@runId, @tenantId, @runKind, 'running', @startedAt, NULL);
                        """,
                        connection,
                        transaction
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("tenantId", NpgsqlDbType.Uuid)
                        {
                            Value = tenantId is { } tid ? tid : DBNull.Value,
                        }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("runKind", NpgsqlDbType.Text) { Value = runKind }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("startedAt", NpgsqlDbType.TimestampTz)
                        {
                            Value = startedAt.ToUniversalTime(),
                        }
                    );

                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        return runId;
    }

    public async Task RecordEntitySummaryAsync(
        string cohortSchema,
        Guid runId,
        RetainedEntityMetadata entity,
        EntitySweepCount count,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);
        ArgumentNullException.ThrowIfNull(entity);
        ArgumentNullException.ThrowIfNull(count);

        var summariesTable = PostgresBatchSweepEngine.QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunEntitySummariesTable
        );
        var strategy = count.Strategy switch
        {
            RetentionStrategy.Purge => "purge",
            RetentionStrategy.SoftDelete => "soft_delete",
            RetentionStrategy.Anonymise => "anonymise",
            _ => throw new UnreachableException(
                $"Unsupported retention strategy '{count.Strategy}'."
            ),
        };

        await ExecuteSingleRowWriteAsync(
                async (connection, transaction, ct) =>
                {
                    await using var cmd = new NpgsqlCommand(
                        $"""
                        INSERT INTO {summariesTable}
                            (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
                        VALUES
                            (@runId, @entityId, @category, @strategy, @affected, @held, @blocked, @deferred, @nullAnchor);
                        """,
                        connection,
                        transaction
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("entityId", NpgsqlDbType.Uuid)
                        {
                            Value = entity.EntityId,
                        }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("category", NpgsqlDbType.Text)
                        {
                            Value = entity.Category,
                        }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("strategy", NpgsqlDbType.Text) { Value = strategy }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("affected", NpgsqlDbType.Bigint)
                        {
                            Value = count.Affected,
                        }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("held", NpgsqlDbType.Bigint) { Value = count.HeldCount }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("blocked", NpgsqlDbType.Bigint)
                        {
                            Value = count.BlockedCount,
                        }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("deferred", NpgsqlDbType.Bigint)
                        {
                            Value = count.DeferredCount,
                        }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("nullAnchor", NpgsqlDbType.Bigint)
                        {
                            Value = count.NullAnchorCount,
                        }
                    );

                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async Task CompleteRunAsync(
        string cohortSchema,
        Guid runId,
        DateTimeOffset completedAt,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        await UpdateRunStatusAsync(cohortSchema, runId, "completed", completedAt, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task FailRunAsync(
        string cohortSchema,
        Guid runId,
        DateTimeOffset failedAt,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cohortSchema);

        try
        {
            await UpdateRunStatusAsync(cohortSchema, runId, "failed", failedAt, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (PostgresException ex)
            when (string.Equals(
                    ex.SqlState,
                    PostgresErrorCodes.InFailedSqlTransaction,
                    StringComparison.Ordinal
                )
            )
        {
            // Best-effort: an outer caller transaction is already in 25P02 aborted state, so
            // status cannot be written without masking the original failure.
        }
    }

    private async Task UpdateRunStatusAsync(
        string cohortSchema,
        Guid runId,
        string status,
        DateTimeOffset completedAt,
        CancellationToken cancellationToken
    )
    {
        var runsTable = PostgresBatchSweepEngine.QualifyTable(
            cohortSchema,
            CohortTableSchema.RetentionRunsTable
        );

        await ExecuteSingleRowWriteAsync(
                async (connection, transaction, ct) =>
                {
                    await using var cmd = new NpgsqlCommand(
                        $"""
                        UPDATE {runsTable}
                        SET status = @status,
                            completed_at = @completedAt
                        WHERE run_id = @runId;
                        """,
                        connection,
                        transaction
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("status", NpgsqlDbType.Text) { Value = status }
                    );
                    cmd.Parameters.Add(
                        new NpgsqlParameter("completedAt", NpgsqlDbType.TimestampTz)
                        {
                            Value = completedAt.ToUniversalTime(),
                        }
                    );

                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async Task ExecuteSingleRowWriteAsync(
        Func<NpgsqlConnection, NpgsqlTransaction?, CancellationToken, Task> execute,
        CancellationToken cancellationToken
    )
    {
        var dbContext = dbContextAccessor.GetRequiredDbContext();

        await using var lease = await CohortConnectionLease
            .AcquireAsync(dbContext, cancellationToken)
            .ConfigureAwait(false);

        if (
            !await PostgresUnitOfWork
                .HasActiveCallerTransactionAsync(dbContext, lease, cancellationToken)
                .ConfigureAwait(false)
        )
        {
            await execute(lease.Connection, null, cancellationToken).ConfigureAwait(false);
            return;
        }

        await using var unitOfWork = await PostgresUnitOfWork
            .BeginAsync(dbContext, lease, options.LockTimeout, cancellationToken)
            .ConfigureAwait(false);
        await execute(unitOfWork.Connection, unitOfWork.Transaction, cancellationToken)
            .ConfigureAwait(false);
        await unitOfWork.CommitAsync(cancellationToken).ConfigureAwait(false);
    }
}
