using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Transactions;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Infrastructure;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Npgsql;
using NpgsqlTypes;
using Xunit;
using CohortConnectionLease = Cohort.Infrastructure.Postgres.CohortConnectionLease;
using DataIsolationLevel = System.Data.IsolationLevel;
using TxIsolationLevel = System.Transactions.IsolationLevel;

namespace Cohort.Tests.Infrastructure;

[Collection(PostgresCollection.Name)]
public sealed class PostgresUnitOfWorkTests(
    PostgresContainerFixture postgres,
    PgbouncerContainerFixture pgbouncer
) : IClassFixture<PgbouncerContainerFixture>
{
    private const string ScratchTableSql = """
        CREATE TABLE public.uow_items (
            id uuid PRIMARY KEY,
            label text NOT NULL
        );

        CREATE TABLE public.uow_composite (
            part_a int NOT NULL,
            part_b text NOT NULL,
            tenant_id uuid NOT NULL,
            due_at timestamptz NOT NULL,
            due_date date NOT NULL,
            PRIMARY KEY (part_a, part_b)
        );
        """;

    [Fact]
    public void BuildKeyTextExpression_ProducesCanonicalSchemaQualifiedSql()
    {
        var single = CohortHoldGuardSql.BuildKeyTextExpression("public", ["\"id\""]);
        single.Should().Be("\"public\".cohort_key_text(\"public\".cohort_key_value(\"id\"))");

        var composite = CohortHoldGuardSql.BuildKeyTextExpression(
            "my\"schema",
            ["t.\"part_a\"", "t.\"part_b\""]
        );
        composite
            .Should()
            .Be(
                "\"my\"\"schema\".cohort_key_text(\"my\"\"schema\".cohort_key_value(t.\"part_a\"), \"my\"\"schema\".cohort_key_value(t.\"part_b\"))"
            );

        var emptyAct = () => CohortHoldGuardSql.BuildKeyTextExpression("public", []);
        emptyAct.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task OwnedTransaction_CommitAndRollback_AndConnectionLifetime()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);

        var idCommitted = Guid.NewGuid();
        var idRolledBack = Guid.NewGuid();
        var idDisposed = Guid.NewGuid();

        // Closed connection -> Cohort opens and closes it.
        context.Database.GetDbConnection().State.Should().Be(ConnectionState.Closed);

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeTrue();
            lease.Connection.State.Should().Be(ConnectionState.Open);

            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeFalse();

            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromMilliseconds(250)
            );
            uow.HasCallerTransaction.Should().BeFalse();
            uow.Transaction.Should().NotBeNull();

            (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("250ms");

            await InsertItemAsync(uow.Connection, uow.Transaction, idCommitted, "committed");
            await uow.CommitAsync();

            // Double commit or rollback after commit throws.
            await FluentActions
                .Awaiting(() => uow.CommitAsync())
                .Should()
                .ThrowAsync<InvalidOperationException>();
            await FluentActions
                .Awaiting(() => uow.RollbackAsync())
                .Should()
                .ThrowAsync<InvalidOperationException>();
        }

        context.Database.GetDbConnection().State.Should().Be(ConnectionState.Closed);

        // Explicit rollback on an owned transaction discards the write.
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromSeconds(1)
            );
            await InsertItemAsync(uow.Connection, uow.Transaction, idRolledBack, "rolled-back");
            await uow.RollbackAsync();
            await uow.RollbackAsync(); // idempotent
        }

        // Uncommitted dispose rolls back automatically.
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromSeconds(1)
            );
            await InsertItemAsync(uow.Connection, uow.Transaction, idDisposed, "disposed");
        }

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(idCommitted).WhoseValue.Should().Be("committed");
        labels.Should().NotContainKey(idRolledBack);
        labels.Should().NotContainKey(idDisposed);
    }

    [Fact]
    public async Task CallerOpenConnectionWithoutTransaction_StaysOpenAndUsesOwnedTx()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
        await connection.OpenAsync();
        await using var context = CreateDbContext(connection);

        var itemId = Guid.NewGuid();

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeFalse();

            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromMilliseconds(300)
            );
            uow.HasCallerTransaction.Should().BeFalse();
            await InsertItemAsync(uow.Connection, uow.Transaction, itemId, "caller-open");
            await uow.CommitAsync();
        }

        // Caller opened the connection, so Cohort must leave it open.
        connection.State.Should().Be(ConnectionState.Open);

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(itemId);
    }

    [Theory]
    [InlineData(DataIsolationLevel.ReadCommitted)]
    [InlineData(DataIsolationLevel.ReadUncommitted)]
    public async Task EfBeginTransactionAsync_EnlistsRestoresLockTimeoutAndPreservesCallerCommitAndRollback(
        DataIsolationLevel isolationLevel
    )
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);

        var idCommitted = Guid.NewGuid();
        var idRolledBackUow = Guid.NewGuid();

        await using var efTx = await context.Database.BeginTransactionAsync(isolationLevel);
        var conn = (NpgsqlConnection)context.Database.GetDbConnection();
        var rawTx = (NpgsqlTransaction)context.Database.CurrentTransaction!.GetDbTransaction();

        await ExecuteNonQueryAsync(conn, rawTx, "SET LOCAL lock_timeout = '4200ms';");

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeTrue();

            // 1. Committed unit of work restores caller lock_timeout.
            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(150)
                )
            )
            {
                uow.HasCallerTransaction.Should().BeTrue();
                (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("150ms");
                await InsertItemAsync(uow.Connection, uow.Transaction, idCommitted, "ef-commit");
                await uow.CommitAsync();
            }

            (await ReadLockTimeoutAsync(conn, rawTx)).Should().Be("4200ms");

            // 2. Rolled-back unit of work discards its own write and restores caller lock_timeout.
            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(175)
                )
            )
            {
                (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("175ms");
                await InsertItemAsync(
                    uow.Connection,
                    uow.Transaction,
                    idRolledBackUow,
                    "ef-uow-rollback"
                );
                await uow.RollbackAsync();
            }

            (await ReadLockTimeoutAsync(conn, rawTx)).Should().Be("4200ms");
        }

        // Not visible externally until caller commits.
        (await ReadItemLabelsAsync(db.MigratorConnectionString)).Should().BeEmpty();

        await efTx.CommitAsync();

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(idCommitted);
        labels.Should().NotContainKey(idRolledBackUow);
    }

    [Fact]
    public async Task UseTransactionAsync_EnlistsAndPreservesCallerSavepointAndLockTimeout()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
        await connection.OpenAsync();
        await using var rawTx = await connection.BeginTransactionAsync();
        await ExecuteNonQueryAsync(connection, rawTx, "SET LOCAL lock_timeout = '3300ms';");

        var idBeforeSavepoint = Guid.NewGuid();
        var idInsideSavepoint = Guid.NewGuid();
        var idCohort = Guid.NewGuid();

        await InsertItemAsync(connection, rawTx, idBeforeSavepoint, "before-sp");
        await ExecuteNonQueryAsync(connection, rawTx, "SAVEPOINT caller_sp;");
        await InsertItemAsync(connection, rawTx, idInsideSavepoint, "inside-sp");

        await using var context = CreateDbContext(connection);
        await context.Database.UseTransactionAsync(rawTx);

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeTrue();

            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromMilliseconds(200)
            );
            uow.HasCallerTransaction.Should().BeTrue();
            (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("200ms");
            await InsertItemAsync(uow.Connection, uow.Transaction, idCohort, "cohort-row");
            await uow.CommitAsync();
        }

        (await ReadLockTimeoutAsync(connection, rawTx)).Should().Be("3300ms");

        // Caller can still roll back to its own savepoint untouched.
        await ExecuteNonQueryAsync(connection, rawTx, "ROLLBACK TO SAVEPOINT caller_sp;");
        await rawTx.CommitAsync();

        connection.State.Should().Be(ConnectionState.Open);

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(idBeforeSavepoint);
        labels.Should().NotContainKey(idInsideSavepoint);
        labels.Should().NotContainKey(idCohort);
    }

    [Fact]
    public async Task AmbientTransactionScope_CommitAndRollback_RestoreLockTimeout()
    {
        await using var db = await CreateTestDatabaseAsync();
        var idCommitted = Guid.NewGuid();
        var idRolledBack = Guid.NewGuid();

        // 1. Committed TransactionScope persists work and restores lock_timeout.
        using (
            var scope = new TransactionScope(
                TransactionScopeOption.Required,
                new TransactionOptions { IsolationLevel = TxIsolationLevel.ReadCommitted },
                TransactionScopeAsyncFlowOption.Enabled
            )
        )
        {
            await using var context = CreateDbContext(db.MigratorConnectionString);
            await using var lease = await CohortConnectionLease.AcquireAsync(context);

            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeTrue();

            await ExecuteNonQueryAsync(
                lease.Connection,
                null,
                "SET LOCAL lock_timeout = '2700ms';"
            );

            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(180)
                )
            )
            {
                uow.HasCallerTransaction.Should().BeTrue();
                uow.Transaction.Should().BeNull();
                (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("180ms");
                await InsertItemAsync(uow.Connection, uow.Transaction, idCommitted, "txscope-ok");
                await uow.CommitAsync();
            }

            (await ReadLockTimeoutAsync(lease.Connection, null)).Should().Be("2700ms");
            scope.Complete();
        }

        // 2. Aborted TransactionScope rolls back committed Cohort UoW work.
        using (
            var scope = new TransactionScope(
                TransactionScopeOption.Required,
                new TransactionOptions { IsolationLevel = TxIsolationLevel.ReadCommitted },
                TransactionScopeAsyncFlowOption.Enabled
            )
        )
        {
            await using var context = CreateDbContext(db.MigratorConnectionString);
            await using var lease = await CohortConnectionLease.AcquireAsync(context);

            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(180)
                )
            )
            {
                await InsertItemAsync(
                    uow.Connection,
                    uow.Transaction,
                    idRolledBack,
                    "txscope-abort"
                );
                await uow.CommitAsync();
            }
            // Do not call scope.Complete().
        }

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(idCommitted);
        labels.Should().NotContainKey(idRolledBack);
    }

    [Fact]
    public async Task RawNpgsqlTransaction_WithoutUseTransaction_EnlistsAndRestoresLockTimeout()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
        await connection.OpenAsync();
        await using var rawTx = await connection.BeginTransactionAsync();
        await ExecuteNonQueryAsync(connection, rawTx, "SET LOCAL lock_timeout = '5100ms';");

        // Deliberately do NOT call context.Database.UseTransactionAsync(rawTx).
        await using var context = CreateDbContext(connection);

        var idCohort = Guid.NewGuid();
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeTrue();

            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromMilliseconds(220)
            );
            uow.HasCallerTransaction.Should().BeTrue();
            uow.Transaction.Should().BeNull();
            (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("220ms");
            await InsertItemAsync(uow.Connection, uow.Transaction, idCohort, "raw-tx");
            await uow.CommitAsync();
        }

        (await ReadLockTimeoutAsync(connection, rawTx)).Should().Be("5100ms");

        // Roll back the raw caller transaction and confirm Cohort's write rolled back with it.
        await rawTx.RollbackAsync();

        connection.State.Should().Be(ConnectionState.Open);
        (await ReadItemLabelsAsync(db.MigratorConnectionString)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(DataIsolationLevel.RepeatableRead)]
    [InlineData(DataIsolationLevel.Serializable)]
    public async Task BeginAsync_RefusesUnsafeCallerIsolationLevel_WithoutCorruptingTransaction(
        DataIsolationLevel isolationLevel
    )
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);

        var idBefore = Guid.NewGuid();
        var idAfter = Guid.NewGuid();

        await using var efTx = await context.Database.BeginTransactionAsync(isolationLevel);
        var conn = (NpgsqlConnection)context.Database.GetDbConnection();
        var rawTx = (NpgsqlTransaction)context.Database.CurrentTransaction!.GetDbTransaction();

        await ExecuteNonQueryAsync(conn, rawTx, "SET LOCAL lock_timeout = '4200ms';");
        await InsertItemAsync(conn, rawTx, idBefore, "before-refusal");

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            var thrown = await FluentActions
                .Awaiting(() =>
                    PostgresUnitOfWork.BeginAsync(context, lease, TimeSpan.FromMilliseconds(150))
                )
                .Should()
                .ThrowAsync<InvalidOperationException>();
            thrown.Which.Message.Should().Contain("READ COMMITTED");
        }

        // Caller lock_timeout and transaction health remain intact, with no stray savepoint.
        (await ReadLockTimeoutAsync(conn, rawTx)).Should().Be("4200ms");
        await InsertItemAsync(conn, rawTx, idAfter, "after-refusal");
        await efTx.CommitAsync();

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(idBefore).WhoseValue.Should().Be("before-refusal");
        labels.Should().ContainKey(idAfter).WhoseValue.Should().Be("after-refusal");
    }

    [Fact]
    public async Task RollbackAsync_ToleratesAbortedOuterReadCommittedTransaction()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await using var efTx = await context.Database.BeginTransactionAsync(
            DataIsolationLevel.ReadCommitted
        );

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(1)
        );

        // Execute an aborting statement inside the READ COMMITTED caller transaction.
        var divEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var divCmd = new NpgsqlCommand(
                    "SELECT 1 / 0;",
                    uow.Connection,
                    uow.Transaction
                );
                await divCmd.ExecuteScalarAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        divEx.Which.SqlState.Should().Be(PostgresErrorCodes.DivisionByZero);

        // Confirm the transaction is currently in 25P02 aborted state before RollbackAsync.
        var abortedEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var probeCmd = new NpgsqlCommand(
                    "SELECT 1;",
                    uow.Connection,
                    uow.Transaction
                );
                await probeCmd.ExecuteScalarAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        abortedEx.Which.SqlState.Should().Be(PostgresErrorCodes.InFailedSqlTransaction);

        // RollbackAsync must tolerate 25P02 without throwing and recover the caller transaction.
        await FluentActions.Awaiting(() => uow.RollbackAsync()).Should().NotThrowAsync();

        await using (
            var afterCmd = new NpgsqlCommand(
                "SELECT 1;",
                (NpgsqlConnection)context.Database.GetDbConnection(),
                (NpgsqlTransaction)context.Database.CurrentTransaction!.GetDbTransaction()
            )
        )
        {
            var probe = await afterCmd.ExecuteScalarAsync();
            Convert.ToInt32(probe, CultureInfo.InvariantCulture).Should().Be(1);
        }

        await efTx.RollbackAsync();
    }

    [Fact]
    public async Task PgbouncerTransactionPooling_SupportsRepeatedUnitsOfWork()
    {
        var dbName = await pgbouncer.CreateDatabaseAsync();
        try
        {
            await pgbouncer.ExecuteSqlAsync(dbName, ScratchTableSql);
            var pgbouncerConnString = pgbouncer.BuildPgBouncerConnectionString(dbName);

            var insertedIds = new List<Guid>();
            for (var i = 0; i < 5; i++)
            {
                var id = Guid.NewGuid();
                insertedIds.Add(id);

                await using var context = CreateDbContext(pgbouncerConnString);
                await using var lease = await CohortConnectionLease.AcquireAsync(context);
                await using var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(500)
                );

                await InsertItemAsync(uow.Connection, uow.Transaction, id, $"pgbouncer-{i}");
                await uow.CommitAsync();
            }

            var labels = await ReadItemLabelsAsync(pgbouncer.BuildAdminConnectionString(dbName));
            labels.Keys.Should().BeEquivalentTo(insertedIds);
        }
        finally
        {
            await pgbouncer.DropDatabaseAsync(dbName);
        }
    }

    [Fact]
    public async Task BeginAsync_RejectsNegativeLockTimeout()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await using var lease = await CohortConnectionLease.AcquireAsync(context);

        await FluentActions
            .Awaiting(() =>
                PostgresUnitOfWork.BeginAsync(context, lease, TimeSpan.FromMilliseconds(-1))
            )
            .Should()
            .ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task ParameterBinder_BindsTypedParametersAndValueConvertersAgainstPostgres()
    {
        // Unit assertions for ConvertColumnValue and NpgsqlDbType mapping.
        var strongIdConverter = new ValueConverter<StrongTenantId, Guid>(
            v => v.Value,
            v => new StrongTenantId(v)
        );
        var upperStringConverter = new ValueConverter<string, string>(
            v => v.ToUpperInvariant(),
            v => v
        );

        var tenantCol = new ColumnMetadata(
            "tenant_id",
            typeof(StrongTenantId),
            "uuid",
            strongIdConverter
        );
        var tenantGuid = Guid.NewGuid();

        PostgresParameterBinder
            .ConvertColumnValue(tenantCol, new StrongTenantId(tenantGuid))
            .Should()
            .Be(tenantGuid);
        PostgresParameterBinder.ConvertColumnValue(tenantCol, tenantGuid).Should().Be(tenantGuid);

        var sameTypeCol = new ColumnMetadata("code", typeof(string), "text", upperStringConverter);
        PostgresParameterBinder.ConvertColumnValue(sameTypeCol, "abc").Should().Be("ABC");

        var prefixStringConverter = new ValueConverter<string, string>(
            v => "p:" + v,
            v => v.StartsWith("p:", StringComparison.Ordinal) ? v.Substring(2) : v
        );
        var prefixedCol = new ColumnMetadata(
            "prefixed_code",
            typeof(string),
            "text",
            prefixStringConverter
        );
        var typedPrefixedParam = PostgresParameterBinder.CreateTypedParameter(
            prefixedCol,
            "code",
            "abc"
        );
        typedPrefixedParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        typedPrefixedParam.Value.Should().Be("p:abc");

        var providerPrefixedParam = PostgresParameterBinder.CreateProviderParameter(
            prefixedCol,
            "lastPk0",
            "p:abc"
        );
        providerPrefixedParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        providerPrefixedParam.Value.Should().Be("p:abc");

        var tenantParam = PostgresParameterBinder.CreateTenantParameter(tenantCol, tenantGuid);
        tenantParam.ParameterName.Should().Be("tenantId");
        tenantParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        tenantParam.Value.Should().Be(tenantGuid);

        var tsCol = new ColumnMetadata(
            "due_at",
            typeof(DateTime),
            "timestamp without time zone",
            null
        );
        var cutoffTs = PostgresParameterBinder.CreateCutoffParameter(
            tsCol,
            new DateTimeOffset(2026, 3, 15, 12, 30, 0, TimeSpan.Zero),
            new DateOnly(2026, 3, 15)
        );
        cutoffTs.NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        ((DateTime)cutoffTs.Value!).Kind.Should().Be(DateTimeKind.Unspecified);

        var tstzCol = new ColumnMetadata(
            "due_at",
            typeof(DateTimeOffset),
            "timestamp with time zone",
            null
        );
        var cutoffTstz = PostgresParameterBinder.CreateCutoffParameter(
            tstzCol,
            new DateTimeOffset(2026, 3, 15, 14, 30, 0, TimeSpan.FromHours(2)),
            new DateOnly(2026, 3, 15)
        );
        cutoffTstz.NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);
        cutoffTstz.Value.Should().Be(new DateTimeOffset(2026, 3, 15, 12, 30, 0, TimeSpan.Zero));

        var dateCol = new ColumnMetadata("due_date", typeof(DateOnly), "date", null);
        var cutoffDate = PostgresParameterBinder.CreateCutoffParameter(
            dateCol,
            new DateTimeOffset(2026, 3, 15, 12, 0, 0, TimeSpan.Zero),
            new DateOnly(2026, 3, 15)
        );
        cutoffDate.NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        cutoffDate.Value.Should().Be(new DateOnly(2026, 3, 15));

        PostgresParameterBinder
            .CreateTypedParameter(new ColumnMetadata("j", typeof(string), "jsonb", null), "j", "{}")
            .NpgsqlDbType.Should()
            .Be(NpgsqlDbType.Jsonb);
        PostgresParameterBinder
            .CreateTypedParameter(
                new ColumnMetadata("b", typeof(byte[]), "bytea", null),
                "b",
                new byte[] { 1, 2 }
            )
            .NpgsqlDbType.Should()
            .Be(NpgsqlDbType.Bytea);
        PostgresParameterBinder
            .CreateTypedParameter(new ColumnMetadata("f", typeof(bool), "boolean", null), "f", true)
            .NpgsqlDbType.Should()
            .Be(NpgsqlDbType.Boolean);
        PostgresParameterBinder
            .CreateTypedParameter(
                new ColumnMetadata("n", typeof(decimal), "numeric", null),
                "n",
                12.34m
            )
            .NpgsqlDbType.Should()
            .Be(NpgsqlDbType.Numeric);

        // End-to-end PostgreSQL round-trip with composite PK + ValueConverter tenant + cutoffs.
        await using var db = await CreateTestDatabaseAsync();
        await using var conn = new NpgsqlConnection(db.MigratorConnectionString);
        await conn.OpenAsync();

        var partACol = new ColumnMetadata("part_a", typeof(int), "integer", null);
        var partBCol = new ColumnMetadata("part_b", typeof(string), "text", upperStringConverter);
        var dueAt = new DateTimeOffset(2026, 1, 10, 0, 0, 0, TimeSpan.Zero);
        var dueDate = new DateOnly(2026, 1, 10);

        await using (
            var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO public.uow_composite (part_a, part_b, tenant_id, due_at, due_date)
                VALUES (@pk0, @pk1, @tenantId, @dueAt, @dueDate);
                """,
                conn
            )
        )
        {
            insertCmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(partACol, "pk0", 42)
            );
            insertCmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(partBCol, "pk1", "alpha")
            );
            insertCmd.Parameters.Add(
                PostgresParameterBinder.CreateTenantParameter(tenantCol, tenantGuid)
            );
            insertCmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(tstzCol, "dueAt", dueAt)
            );
            insertCmd.Parameters.Add(
                PostgresParameterBinder.CreateTypedParameter(dateCol, "dueDate", dueDate)
            );
            await insertCmd.ExecuteNonQueryAsync();
        }

        await using var queryCmd = new NpgsqlCommand(
            """
            SELECT COUNT(*)
            FROM public.uow_composite
            WHERE part_a = @pk0
              AND part_b = @pk1
              AND tenant_id = @tenantId
              AND due_at <= @cutoff
              AND due_date <= @cutoffDate;
            """,
            conn
        );
        queryCmd.Parameters.Add(PostgresParameterBinder.CreateTypedParameter(partACol, "pk0", 42));
        queryCmd.Parameters.Add(
            PostgresParameterBinder.CreateTypedParameter(partBCol, "pk1", "alpha")
        );
        queryCmd.Parameters.Add(
            PostgresParameterBinder.CreateTenantParameter(tenantCol, tenantGuid)
        );
        queryCmd.Parameters.Add(
            PostgresParameterBinder.CreateCutoffParameter(tstzCol, dueAt, dueDate)
        );
        queryCmd.Parameters.Add(
            PostgresParameterBinder.CreateCutoffParameter(dateCol, dueAt, dueDate, "cutoffDate")
        );

        var matched = Convert.ToInt64(
            await queryCmd.ExecuteScalarAsync(),
            CultureInfo.InvariantCulture
        );
        matched.Should().Be(1);
    }

    [Fact]
    public async Task HasActiveCallerTransactionAsync_PreservesRawSqlBeginTransactionAndDetectsNoTxAndAbortedTx()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
        await connection.OpenAsync();
        await using var context = CreateDbContext(connection);

        // 1. No active transaction on caller-opened connection returns false.
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeFalse();
        }

        // 2. Raw SQL BEGIN transaction is detected as active and left intact for COMMIT.
        var itemId = Guid.NewGuid();
        await ExecuteNonQueryAsync(connection, null, "BEGIN;");
        await InsertItemAsync(connection, null, itemId, "raw-sql-begin");

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeTrue();
        }

        await ExecuteNonQueryAsync(connection, null, "COMMIT;");

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(itemId).WhoseValue.Should().Be("raw-sql-begin");

        // 3. Aborted transaction (25P02) is detected as active without throwing.
        await ExecuteNonQueryAsync(connection, null, "BEGIN;");
        await FluentActions
            .Awaiting(() => ExecuteNonQueryAsync(connection, null, "SELECT 1 / 0;"))
            .Should()
            .ThrowAsync<PostgresException>();

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            (await PostgresUnitOfWork.HasActiveCallerTransactionAsync(context, lease))
                .Should()
                .BeTrue();
        }

        await ExecuteNonQueryAsync(connection, null, "ROLLBACK;");
    }

    [Fact]
    public async Task RawSqlBeginTransaction_EnlistsViaSavepointRestoresLockTimeoutAndPreservesCallerCommitAndRollback()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
        await connection.OpenAsync();
        await using var context = CreateDbContext(connection);

        var idCaller = Guid.NewGuid();
        var idCommitted = Guid.NewGuid();
        var idRolledBack = Guid.NewGuid();
        var idCallerRolledBack = Guid.NewGuid();

        // 1. Caller commits raw SQL BEGIN transaction after UoW commit and UoW rollback.
        await ExecuteNonQueryAsync(connection, null, "BEGIN;");
        await ExecuteNonQueryAsync(connection, null, "SET LOCAL lock_timeout = '4300ms';");
        await InsertItemAsync(connection, null, idCaller, "raw-sql-caller");

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();

            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(160)
                )
            )
            {
                uow.HasCallerTransaction.Should().BeTrue();
                uow.Transaction.Should().BeNull();
                (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("160ms");
                await InsertItemAsync(
                    uow.Connection,
                    uow.Transaction,
                    idCommitted,
                    "raw-sql-uow-commit"
                );
                await uow.CommitAsync();
            }

            (await ReadLockTimeoutAsync(connection, null)).Should().Be("4300ms");

            // Not visible externally until caller commits.
            (await ReadItemLabelsAsync(db.MigratorConnectionString)).Should().BeEmpty();

            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromMilliseconds(185)
                )
            )
            {
                uow.HasCallerTransaction.Should().BeTrue();
                uow.Transaction.Should().BeNull();
                (await ReadLockTimeoutAsync(uow.Connection, uow.Transaction)).Should().Be("185ms");
                await InsertItemAsync(
                    uow.Connection,
                    uow.Transaction,
                    idRolledBack,
                    "raw-sql-uow-rollback"
                );
                await uow.RollbackAsync();
            }

            (await ReadLockTimeoutAsync(connection, null)).Should().Be("4300ms");
        }

        // Still uncommitted until caller issues COMMIT.
        (await ReadItemLabelsAsync(db.MigratorConnectionString)).Should().BeEmpty();

        await ExecuteNonQueryAsync(connection, null, "COMMIT;");

        var labels = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labels.Should().ContainKey(idCaller).WhoseValue.Should().Be("raw-sql-caller");
        labels.Should().ContainKey(idCommitted).WhoseValue.Should().Be("raw-sql-uow-commit");
        labels.Should().NotContainKey(idRolledBack);

        // 2. Caller rolls back raw SQL BEGIN transaction after UoW commit.
        await ExecuteNonQueryAsync(connection, null, "BEGIN;");

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            await using var uow = await PostgresUnitOfWork.BeginAsync(
                context,
                lease,
                TimeSpan.FromMilliseconds(160)
            );
            uow.HasCallerTransaction.Should().BeTrue();
            await InsertItemAsync(
                uow.Connection,
                uow.Transaction,
                idCallerRolledBack,
                "raw-sql-caller-rollback"
            );
            await uow.CommitAsync();
        }

        await ExecuteNonQueryAsync(connection, null, "ROLLBACK;");

        connection.State.Should().Be(ConnectionState.Open);
        var labelsAfterRollback = await ReadItemLabelsAsync(db.MigratorConnectionString);
        labelsAfterRollback.Should().NotContainKey(idCallerRolledBack);
    }

    [Fact]
    public void TryCreateErasureSubjectParameter_CoercesCompatibleTypesAndRejectsIncompatibleOnes()
    {
        var subjectGuid = Guid.Parse("11111111-2222-3333-4444-555555555555");
        var subjectGuidText = subjectGuid.ToString("D");

        var textCol = new ColumnMetadata("subject_text", typeof(string), "text", null);
        var uuidCol = new ColumnMetadata("subject_uuid", typeof(Guid), "uuid", null);
        var strongIdConverter = new ValueConverter<StrongTenantId, Guid>(
            v => v.Value,
            v => new StrongTenantId(v)
        );
        var strongIdCol = new ColumnMetadata(
            "subject_strong_uuid",
            typeof(StrongTenantId),
            "uuid",
            strongIdConverter
        );
        var upperStringConverter = new ValueConverter<string, string>(
            v => v.ToUpperInvariant(),
            v => v
        );
        var upperStringCol = new ColumnMetadata(
            "subject_upper",
            typeof(string),
            "text",
            upperStringConverter
        );
        var nullReturningConverter = new ValueConverter<string, string>(_ => null!, v => v);
        var nullReturningCol = new ColumnMetadata(
            "subject_null_conv",
            typeof(string),
            "text",
            nullReturningConverter
        );

        // Guid -> string
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(textCol, "p0", subjectGuid, null, out var pGuidToStr)
            .Should()
            .BeTrue();
        pGuidToStr!.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        pGuidToStr.Value.Should().Be(subjectGuidText);

        // UUID string -> Guid
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                uuidCol,
                "p1",
                subjectGuidText,
                null,
                out var pStrToGuid
            )
            .Should()
            .BeTrue();
        pStrToGuid!.NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        pStrToGuid.Value.Should().Be(subjectGuid);

        // UUID string -> ValueConverter<StrongTenantId, Guid>
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                strongIdCol,
                "p2",
                subjectGuidText,
                null,
                out var pStrToStrongGuid
            )
            .Should()
            .BeTrue();
        pStrToStrongGuid!.NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        pStrToStrongGuid.Value.Should().Be(subjectGuid);

        // StrongTenantId (model) and Guid (provider) -> ValueConverter<StrongTenantId, Guid>
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                strongIdCol,
                "p2a",
                new StrongTenantId(subjectGuid),
                null,
                out var pModelToStrongGuid
            )
            .Should()
            .BeTrue();
        pModelToStrongGuid!.Value.Should().Be(subjectGuid);

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                strongIdCol,
                "p2b",
                subjectGuid,
                null,
                out var pProviderToStrongGuid
            )
            .Should()
            .BeTrue();
        pProviderToStrongGuid!.Value.Should().Be(subjectGuid);

        // Non-UUID string -> Guid / ValueConverter<StrongTenantId, Guid> returns false
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(uuidCol, "p3", "usr_123", null, out var pBadGuid)
            .Should()
            .BeFalse();
        pBadGuid.Should().BeNull();

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                strongIdCol,
                "p4",
                "usr_123",
                null,
                out var pBadStrongGuid
            )
            .Should()
            .BeFalse();
        pBadStrongGuid.Should().BeNull();

        // Guid -> ValueConverter<string, string>
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                upperStringCol,
                "p5",
                subjectGuid,
                null,
                out var pGuidToUpper
            )
            .Should()
            .BeTrue();
        pGuidToUpper!.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        pGuidToUpper.Value.Should().Be(subjectGuidText.ToUpperInvariant());

        // Null-returning converter returns false instead of throwing
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                nullReturningCol,
                "p5n",
                "abc",
                null,
                out var pNullConv
            )
            .Should()
            .BeFalse();
        pNullConv.Should().BeNull();

        // Temporal coercion (direct and through ValueConverter)
        var dateCol = new ColumnMetadata("d", typeof(DateOnly), "date", null);
        var dto = new DateTimeOffset(2026, 6, 15, 23, 30, 0, TimeSpan.Zero);
        var plusTwo = TimeZoneInfo.CreateCustomTimeZone(
            "UTC+2",
            TimeSpan.FromHours(2),
            "UTC+2",
            "UTC+2"
        );
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(dateCol, "p6", dto, plusTwo, out var pDate)
            .Should()
            .BeTrue();
        pDate!.NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        pDate.Value.Should().Be(new DateOnly(2026, 6, 16));

        var tsNoTzCol = new ColumnMetadata(
            "ts",
            typeof(DateTime),
            "timestamp without time zone",
            null
        );
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(tsNoTzCol, "p6a", dto, null, out var pTs)
            .Should()
            .BeTrue();
        pTs!.NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        ((DateTime)pTs.Value!).Kind.Should().Be(DateTimeKind.Unspecified);

        var dtToStringConverter = new ValueConverter<DateTime, string>(
            v => v.ToString("O", CultureInfo.InvariantCulture),
            v => DateTime.Parse(v, CultureInfo.InvariantCulture)
        );
        var dtConvertedCol = new ColumnMetadata(
            "dts",
            typeof(DateTime),
            "text",
            dtToStringConverter
        );
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(dtConvertedCol, "p6b", dto, null, out var pDtConv)
            .Should()
            .BeTrue();
        pDtConv!.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        pDtConv.Value.Should().Be(dto.UtcDateTime.ToString("O", CultureInfo.InvariantCulture));

        // Safe integer widening/narrowing and invariant integer string parsing
        var shortCol = new ColumnMetadata("s", typeof(short), "smallint", null);
        var intCol = new ColumnMetadata("i", typeof(int), "integer", null);
        var longCol = new ColumnMetadata("l", typeof(long), "bigint", null);

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(longCol, "p7a", (short)7, null, out var pShortToLong)
            .Should()
            .BeTrue();
        pShortToLong!.NpgsqlDbType.Should().Be(NpgsqlDbType.Bigint);
        pShortToLong.Value.Should().Be(7L);

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(shortCol, "p7b", 42L, null, out var pLongToShort)
            .Should()
            .BeTrue();
        pLongToShort!.NpgsqlDbType.Should().Be(NpgsqlDbType.Smallint);
        pLongToShort.Value.Should().Be((short)42);

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                shortCol,
                "p7c",
                (int)short.MaxValue + 1,
                null,
                out var pIntOverflowShort
            )
            .Should()
            .BeFalse();
        pIntOverflowShort.Should().BeNull();

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                intCol,
                "p7d",
                (long)int.MaxValue + 1,
                null,
                out var pLongOverflowInt
            )
            .Should()
            .BeFalse();
        pLongOverflowInt.Should().BeNull();

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(intCol, "p7e", "-123", null, out var pStrToInt)
            .Should()
            .BeTrue();
        pStrToInt!.NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);
        pStrToInt.Value.Should().Be(-123);

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(intCol, "p7f", "not-an-int", null, out var pBadInt)
            .Should()
            .BeFalse();
        pBadInt.Should().BeNull();

        var intToStringConverter = new ValueConverter<int, string>(
            v => $"id:{v}",
            v =>
                int.Parse(
                    v.Replace("id:", string.Empty, StringComparison.Ordinal),
                    CultureInfo.InvariantCulture
                )
        );
        var intConvertedCol = new ColumnMetadata("ic", typeof(int), "text", intToStringConverter);
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(intConvertedCol, "p7g", 99L, null, out var pIntConv)
            .Should()
            .BeTrue();
        pIntConv!.Value.Should().Be("id:99");

        // Arbitrary IFormattable values (int, decimal, DateTime) are NOT coerced to string;
        // only explicit string -> string and Guid -> string ("D") bind against string columns.
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(textCol, "p8a", 42, null, out var pIntToStr)
            .Should()
            .BeFalse();
        pIntToStr.Should().BeNull();

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                upperStringCol,
                "p8b",
                12.5m,
                null,
                out var pDecToUpper
            )
            .Should()
            .BeFalse();
        pDecToUpper.Should().BeNull();

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(
                textCol,
                "p8c",
                new DateTime(2026, 6, 15, 0, 0, 0, DateTimeKind.Utc),
                null,
                out var pDateToStr
            )
            .Should()
            .BeFalse();
        pDateToStr.Should().BeNull();

        // Incompatible values return false without throwing
        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(uuidCol, "p9a", 42, null, out var pIntToGuid)
            .Should()
            .BeFalse();
        pIntToGuid.Should().BeNull();

        PostgresParameterBinder
            .TryCreateErasureSubjectParameter(textCol, "p9b", new object(), null, out var pObjToStr)
            .Should()
            .BeFalse();
        pObjToStr.Should().BeNull();
    }

    [Fact]
    public async Task PostgresRetentionRunLedger_AutoCommitsWithoutCallerTx_EnlistsInCallerTx_AndRejectsInvalidStrategy()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using (var setupConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await setupConn.OpenAsync();
            await ExecuteNonQueryAsync(
                setupConn,
                null,
                """
                CREATE TABLE public.retention_runs (
                    run_id uuid PRIMARY KEY,
                    tenant_id uuid NULL,
                    run_kind text NOT NULL,
                    status text NOT NULL,
                    started_at timestamptz NOT NULL,
                    completed_at timestamptz NULL
                );

                CREATE TABLE public.retention_run_entity_summaries (
                    run_id uuid NOT NULL,
                    entity_id uuid NOT NULL,
                    category text NOT NULL,
                    strategy text NOT NULL,
                    affected bigint NOT NULL,
                    held bigint NOT NULL,
                    blocked bigint NOT NULL,
                    deferred bigint NOT NULL,
                    null_anchor bigint NOT NULL
                );
                """
            );
        }

        var entityId = Guid.NewGuid();
        var tenantId = Guid.NewGuid();
        var entity = new RetainedEntityMetadata(
            EntityType: typeof(StrongTenantId),
            EntityId: entityId,
            Category: "ledger-test",
            TableName: "uow_items",
            Schema: "public",
            PrimaryKeyColumns: [new ColumnMetadata("id", typeof(Guid), "uuid", null)],
            AnchorColumn: new ColumnMetadata("due_at", typeof(DateTimeOffset), "timestamptz", null),
            TenantColumn: null,
            IsTenantless: true,
            MappingKind: EntityMappingKind.Plain,
            PhysicalTables: [],
            TphFilter: null,
            TptHierarchy: null,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        var sweepCount = new EntitySweepCount(
            EntityType: typeof(StrongTenantId),
            Category: "ledger-test",
            TenantId: tenantId,
            Strategy: RetentionStrategy.SoftDelete,
            Affected: 3,
            HeldCount: 1,
            SkippedCount: 0,
            NullAnchorCount: 0,
            RetainedCount: 4,
            DeferredCount: 1,
            BlockedCount: 2
        );

        var now = new DateTimeOffset(2026, 6, 15, 10, 0, 0, TimeSpan.Zero);

        // 1. Auto-commit path (no active caller transaction): commits without BEGIN/COMMIT.
        var capture = new StatementLogCapture(postgres);
        var capturedConnString = capture.BuildCapturedConnectionString(db.MigratorConnectionString);
        Guid completedRunId;
        Guid failedRunId;
        var cohortOptions = new CohortOptionsBuilder().Build();

        await using (var autoCommitContext = CreateDbContext(capturedConnString))
        {
            var ledger = new PostgresRetentionRunLedger(
                new FixedDbContextAccessor(autoCommitContext),
                cohortOptions
            );

            completedRunId = await ledger.BeginRunAsync("public", tenantId, "sweep", now);
            await ledger.RecordEntitySummaryAsync("public", completedRunId, entity, sweepCount);
            await ledger.CompleteRunAsync("public", completedRunId, now.AddMinutes(1));

            failedRunId = await ledger.BeginRunAsync("public", null, "erasure", now.AddMinutes(2));
            await ledger.FailRunAsync("public", failedRunId, now.AddMinutes(3));
        }

        var statements = await capture.ReadStatementsAsync();
        statements.Should().Contain(s => s.Contains("INSERT INTO \"public\".\"retention_runs\""));
        statements
            .Should()
            .Contain(s => s.Contains("INSERT INTO \"public\".\"retention_run_entity_summaries\""));
        statements.Should().Contain(s => s.Contains("UPDATE \"public\".\"retention_runs\""));
        statements
            .Should()
            .NotContain(s =>
                s.TrimStart().StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase)
                || s.TrimStart().StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase)
                || s.TrimStart().StartsWith("SAVEPOINT", StringComparison.OrdinalIgnoreCase)
                || s.Contains("SET LOCAL lock_timeout", StringComparison.OrdinalIgnoreCase)
            );

        var committedRuns = await ReadRunStatusesAsync(db.MigratorConnectionString);
        committedRuns.Should().ContainKey(completedRunId).WhoseValue.Should().Be("completed");
        committedRuns.Should().ContainKey(failedRunId).WhoseValue.Should().Be("failed");

        var summaryStrategies = await ReadSummaryStrategiesAsync(db.MigratorConnectionString);
        summaryStrategies.Should().ContainKey(completedRunId).WhoseValue.Should().Be("soft_delete");

        // 2. Active caller transaction: enlists and rolls back with caller, or commits with caller.
        Guid rolledBackRunId;
        await using (var txContext = CreateDbContext(db.MigratorConnectionString))
        {
            var ledger = new PostgresRetentionRunLedger(
                new FixedDbContextAccessor(txContext),
                cohortOptions
            );

            await using var efTx = await txContext.Database.BeginTransactionAsync();
            rolledBackRunId = await ledger.BeginRunAsync("public", tenantId, "sweep", now);
            await ledger.RecordEntitySummaryAsync("public", rolledBackRunId, entity, sweepCount);
            await ledger.CompleteRunAsync("public", rolledBackRunId, now.AddMinutes(1));

            (await ReadRunStatusesAsync(db.MigratorConnectionString))
                .Should()
                .NotContainKey(rolledBackRunId);

            await efTx.RollbackAsync();
        }

        (await ReadRunStatusesAsync(db.MigratorConnectionString))
            .Should()
            .NotContainKey(rolledBackRunId);
        (await ReadSummaryStrategiesAsync(db.MigratorConnectionString))
            .Should()
            .NotContainKey(rolledBackRunId);

        Guid callerCommittedRunId;
        var shortLockOptions = new CohortOptionsBuilder()
            .LockTimeout(TimeSpan.FromMilliseconds(50))
            .Build();
        await using (var txContext = CreateDbContext(db.MigratorConnectionString))
        {
            var ledger = new PostgresRetentionRunLedger(
                new FixedDbContextAccessor(txContext),
                shortLockOptions
            );

            await using var efTx = await txContext.Database.BeginTransactionAsync();
            var callerConn = (NpgsqlConnection)txContext.Database.GetDbConnection();
            var callerTx = (NpgsqlTransaction)efTx.GetDbTransaction();
            await ExecuteNonQueryAsync(callerConn, callerTx, "SET LOCAL lock_timeout = '500ms';");

            // Hold a row lock on completedRunId from a separate connection so CompleteRunAsync hits
            // options.LockTimeout inside a savepoint, restoring caller lock_timeout and keeping
            // efTx healthy (not 25P02 aborted).
            await using (var blockerConn = new NpgsqlConnection(db.MigratorConnectionString))
            {
                await blockerConn.OpenAsync();
                await using var blockerTx = await blockerConn.BeginTransactionAsync();
                await using (
                    var lockCmd = new NpgsqlCommand(
                        "SELECT 1 FROM public.retention_runs WHERE run_id = @runId FOR UPDATE;",
                        blockerConn,
                        blockerTx
                    )
                )
                {
                    lockCmd.Parameters.Add(
                        new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = completedRunId }
                    );
                    await lockCmd.ExecuteScalarAsync();
                }

                var lockEx = await FluentActions
                    .Awaiting(() =>
                        ledger.CompleteRunAsync("public", completedRunId, now.AddMinutes(1))
                    )
                    .Should()
                    .ThrowAsync<PostgresException>();
                lockEx.Which.SqlState.Should().Be(PostgresErrorCodes.LockNotAvailable);

                await blockerTx.RollbackAsync();
            }

            (await ReadLockTimeoutAsync(callerConn, callerTx)).Should().Be("500ms");

            callerCommittedRunId = await ledger.BeginRunAsync("public", tenantId, "sweep", now);
            await ledger.FailRunAsync("public", callerCommittedRunId, now.AddMinutes(1));
            await efTx.CommitAsync();
        }

        (await ReadRunStatusesAsync(db.MigratorConnectionString))
            .Should()
            .ContainKey(callerCommittedRunId)
            .WhoseValue.Should()
            .Be("failed");

        // 3. Undefined RetentionStrategy enum value throws UnreachableException.
        await using (var invalidContext = CreateDbContext(db.MigratorConnectionString))
        {
            var ledger = new PostgresRetentionRunLedger(
                new FixedDbContextAccessor(invalidContext),
                cohortOptions
            );
            var invalidCount = sweepCount with { Strategy = (RetentionStrategy)999 };

            await FluentActions
                .Awaiting(() =>
                    ledger.RecordEntitySummaryAsync("public", completedRunId, entity, invalidCount)
                )
                .Should()
                .ThrowAsync<UnreachableException>();
        }
    }

    [Fact]
    public void TptSqlPlanBuilder_TryResolveTptTable_ResolvesOwningAncestorOwnedDescendantAndMissing()
    {
        var pkCol = new ColumnMetadata("id", typeof(Guid), "uuid", null);
        var anchorCol = new ColumnMetadata("due_at", typeof(DateTimeOffset), "timestamptz", null);
        var ancestor = new PhysicalTableTarget("public", "base_items", [pkCol], anchorCol, null);
        var descendant = new PhysicalTableTarget("public", "child_items", [pkCol], null, null);
        var hierarchy = new TptHierarchyMetadata(
            AncestorTables: [ancestor],
            OwnedDescendantTables: [descendant],
            ExcludedSubtypeTables: [],
            InheritanceLinks: [],
            AnchorTableIndex: 0,
            TenantTableIndex: null
        );
        var entity = new RetainedEntityMetadata(
            EntityType: typeof(StrongTenantId),
            EntityId: Guid.NewGuid(),
            Category: "tpt-test",
            TableName: "mid_items",
            Schema: "public",
            PrimaryKeyColumns: [pkCol],
            AnchorColumn: anchorCol,
            TenantColumn: null,
            IsTenantless: true,
            MappingKind: EntityMappingKind.Tpt,
            PhysicalTables: [ancestor, descendant],
            TphFilter: null,
            TptHierarchy: hierarchy,
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        TptSqlPlanBuilder
            .TryResolveTptTable(
                entity,
                hierarchy,
                "public",
                "mid_items",
                out var ownRole,
                out var ownIdx,
                out var ownAlias
            )
            .Should()
            .BeTrue();
        ownRole.Should().Be(TptTableRole.Owning);
        ownIdx.Should().Be(-1);
        ownAlias.Should().Be("t");

        TptSqlPlanBuilder
            .TryResolveTptTable(
                entity,
                hierarchy,
                "public",
                "base_items",
                out var ancRole,
                out var ancIdx,
                out var ancAlias
            )
            .Should()
            .BeTrue();
        ancRole.Should().Be(TptTableRole.Ancestor);
        ancIdx.Should().Be(0);
        ancAlias.Should().Be("a0");

        TptSqlPlanBuilder
            .TryResolveTptTable(
                entity,
                hierarchy,
                "public",
                "child_items",
                out var descRole,
                out var descIdx,
                out var descAlias
            )
            .Should()
            .BeTrue();
        descRole.Should().Be(TptTableRole.OwnedDescendant);
        descIdx.Should().Be(0);
        descAlias.Should().Be("d0");

        TptSqlPlanBuilder
            .TryResolveTptTable(
                entity,
                hierarchy,
                "public",
                "other_items",
                out _,
                out var missIdx,
                out var missAlias
            )
            .Should()
            .BeFalse();
        missIdx.Should().Be(-1);
        missAlias.Should().BeEmpty();

        // ResolveTptTableAlias excludes OwnedDescendant; ResolveTptSubjectTableAlias accepts it.
        FluentActions
            .Invoking(() =>
                TptSqlPlanBuilder.ResolveTptTableAlias(entity, hierarchy, "public", "child_items")
            )
            .Should()
            .Throw<InvalidOperationException>();

        TptSqlPlanBuilder
            .ResolveTptSubjectTableAlias(
                entity,
                hierarchy,
                "public",
                "child_items",
                out var ownedDescendantIdx
            )
            .Should()
            .Be("d0");
        ownedDescendantIdx.Should().Be(0);
    }

    [Fact]
    public void ConvertProviderValueToModel_HandlesNullTemporalEnumsAndValueConverters()
    {
        var tsCol = new ColumnMetadata(
            "occurred_at",
            typeof(DateTime),
            "timestamp without time zone",
            null
        );
        var tstzCol = new ColumnMetadata(
            "occurred_at",
            typeof(DateTime),
            "timestamp with time zone",
            null
        );

        PostgresParameterBinder.ConvertProviderValueToModel(tsCol, null).Should().BeNull();
        PostgresParameterBinder.ConvertProviderValueToModel(tsCol, DBNull.Value).Should().BeNull();

        var utcInput = new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Utc);
        var tsResult = (DateTime)
            PostgresParameterBinder.ConvertProviderValueToModel(tsCol, utcInput)!;
        tsResult.Kind.Should().Be(DateTimeKind.Unspecified);
        tsResult.Should().Be(new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Unspecified));

        var unspecifiedInput = new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Unspecified);
        var tstzResult = (DateTime)
            PostgresParameterBinder.ConvertProviderValueToModel(tstzCol, unspecifiedInput)!;
        tstzResult.Kind.Should().Be(DateTimeKind.Utc);
        tstzResult.Should().Be(utcInput);

        var dtoInput = new DateTimeOffset(2026, 3, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var coercedTs = (DateTime)
            PostgresParameterBinder.ConvertProviderValueToModel(tsCol, dtoInput)!;
        coercedTs.Kind.Should().Be(DateTimeKind.Unspecified);
        coercedTs.Should().Be(new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Unspecified));

        var coercedTstz = (DateTime)
            PostgresParameterBinder.ConvertProviderValueToModel(tstzCol, dtoInput)!;
        coercedTstz.Kind.Should().Be(DateTimeKind.Utc);
        coercedTstz.Should().Be(utcInput);

        var enumCol = new ColumnMetadata("status", typeof(SampleStatus), "integer", null);
        PostgresParameterBinder
            .ConvertProviderValueToModel(enumCol, 2)
            .Should()
            .Be(SampleStatus.Archived);
        PostgresParameterBinder
            .ConvertProviderValueToModel(enumCol, SampleStatus.Active)
            .Should()
            .Be(SampleStatus.Active);

        var strongIdConverter = new ValueConverter<StrongTenantId, Guid>(
            v => v.Value,
            v => new StrongTenantId(v)
        );
        var strongIdCol = new ColumnMetadata(
            "tenant_id",
            typeof(StrongTenantId),
            "uuid",
            strongIdConverter
        );
        var id = Guid.NewGuid();
        PostgresParameterBinder
            .ConvertProviderValueToModel(strongIdCol, id)
            .Should()
            .Be(new StrongTenantId(id));

        var enumStringConverter = new ValueConverter<SampleStatus, string>(
            v => v.ToString(),
            v => Enum.Parse<SampleStatus>(v)
        );
        var enumStringCol = new ColumnMetadata(
            "status_name",
            typeof(SampleStatus),
            "text",
            enumStringConverter
        );
        PostgresParameterBinder
            .ConvertProviderValueToModel(enumStringCol, "Archived")
            .Should()
            .Be(SampleStatus.Archived);

        var wrappedDateConverter = new ValueConverter<DateOnly, DateTime>(
            d => d.ToDateTime(TimeOnly.MinValue, DateTimeKind.Unspecified),
            dt => DateOnly.FromDateTime(dt)
        );
        var wrappedDateCol = new ColumnMetadata(
            "due_on",
            typeof(DateOnly),
            "timestamp without time zone",
            wrappedDateConverter
        );
        PostgresParameterBinder
            .ConvertProviderValueToModel(wrappedDateCol, dtoInput)
            .Should()
            .Be(new DateOnly(2026, 3, 15));

        var shiftedDateTimeConverter = new ValueConverter<DateTime, DateTimeOffset>(
            dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
            dto => DateTime.SpecifyKind(dto.UtcDateTime.AddHours(2), DateTimeKind.Unspecified)
        );
        var shiftedTstzCol = new ColumnMetadata(
            "shifted_at",
            typeof(DateTime),
            "timestamp with time zone",
            shiftedDateTimeConverter
        );
        var shiftedResult = (DateTime)
            PostgresParameterBinder.ConvertProviderValueToModel(shiftedTstzCol, utcInput)!;
        shiftedResult.Kind.Should().Be(DateTimeKind.Unspecified);
        shiftedResult.Should().Be(new DateTime(2026, 3, 15, 14, 30, 0, DateTimeKind.Unspecified));

        var collidingDateConverter = new ValueConverter<DateOnly, DateTime>(
            d => d.AddDays(-1).ToDateTime(TimeOnly.MinValue, DateTimeKind.Unspecified),
            dt => DateOnly.FromDateTime(dt).AddDays(1)
        );
        var collidingDateCol = new ColumnMetadata(
            "colliding_date",
            typeof(DateOnly),
            "timestamp without time zone",
            collidingDateConverter
        );
        PostgresParameterBinder
            .ConvertProviderValueToModel(collidingDateCol, new DateOnly(2026, 3, 15))
            .Should()
            .Be(new DateOnly(2026, 3, 16));

        var collidingTimeConverter = new ValueConverter<TimeOnly, TimeSpan>(
            t => t.ToTimeSpan() - TimeSpan.FromMinutes(15),
            ts => TimeOnly.FromTimeSpan(ts + TimeSpan.FromMinutes(15))
        );
        var collidingTimeCol = new ColumnMetadata(
            "colliding_time",
            typeof(TimeOnly),
            "interval",
            collidingTimeConverter
        );
        PostgresParameterBinder
            .ConvertProviderValueToModel(collidingTimeCol, new TimeOnly(9, 0))
            .Should()
            .Be(new TimeOnly(9, 15));

        var collidingIntConverter = new ValueConverter<int, long>(
            v => v - 10L,
            v => (int)(v + 10L)
        );
        var collidingIntCol = new ColumnMetadata(
            "colliding_int",
            typeof(int),
            "bigint",
            collidingIntConverter
        );
        PostgresParameterBinder.ConvertProviderValueToModel(collidingIntCol, 32).Should().Be(42);

        var longCol = new ColumnMetadata("seq", typeof(long), "bigint", null);
        PostgresParameterBinder.ConvertProviderValueToModel(longCol, 42).Should().Be(42L);
    }

    [Fact]
    public void PostgresRowLocatorSql_BuildsSingleTableAndTptLockCommandsWithOptionalTenantProjection()
    {
        using var conn = new NpgsqlConnection();
        var pkCol = new ColumnMetadata("id", typeof(int), "integer", null);
        var tenantCol = new ColumnMetadata("tenant_id", typeof(Guid), "uuid", null);
        var discCol = new ColumnMetadata("kind", typeof(string), "text", null);

        var emptyTph = new TphFilterMetadata(discCol, MatchesAllRows: false, []);
        PostgresRowLocatorSql
            .BuildSingleTableRowLockCommand(
                conn,
                transaction: null,
                "public",
                "items",
                [pkCol],
                [7],
                selectClause: "t.tableoid::text, t.ctid::text",
                tenantColumn: tenantCol,
                tenantId: null,
                filterByTenant: false,
                projectTenantColumn: true,
                tphFilter: emptyTph
            )
            .Should()
            .BeNull();

        var activeTph = new TphFilterMetadata(discCol, MatchesAllRows: false, ["alpha", "beta"]);
        using var singleCmd = PostgresRowLocatorSql.BuildSingleTableRowLockCommand(
            conn,
            transaction: null,
            "public",
            "items",
            [pkCol],
            [7],
            selectClause: "t.tableoid::text, t.ctid::text",
            tenantColumn: tenantCol,
            tenantId: null,
            filterByTenant: false,
            projectTenantColumn: true,
            tphFilter: activeTph
        );

        singleCmd.Should().NotBeNull();
        singleCmd!
            .CommandText.Should()
            .Contain("SELECT t.tableoid::text, t.ctid::text, t.\"tenant_id\"")
            .And.Contain("FROM \"public\".\"items\" t")
            .And.Contain("t.\"id\" = @pk0")
            .And.Contain("t.\"kind\" IN (@disc0, @disc1)")
            .And.NotContain("@tenantId")
            .And.Contain("FOR UPDATE OF t;");
        singleCmd
            .Parameters.Select(p => p.ParameterName)
            .Should()
            .BeEquivalentTo(["pk0", "disc0", "disc1"]);

        var anchorCol = new ColumnMetadata(
            "created_at",
            typeof(DateTimeOffset),
            "timestamptz",
            null
        );
        var ancestor = new PhysicalTableTarget(
            "public",
            "base_items",
            [pkCol],
            anchorCol,
            tenantCol
        );
        var excluded = new PhysicalTableTarget("public", "sub_items", [pkCol], anchorCol, null);
        var tptEntity = new RetainedEntityMetadata(
            EntityType: typeof(object),
            EntityId: Guid.NewGuid(),
            Category: "audit",
            TableName: "child_items",
            Schema: "public",
            PrimaryKeyColumns: [pkCol],
            AnchorColumn: anchorCol,
            TenantColumn: tenantCol,
            IsTenantless: false,
            MappingKind: EntityMappingKind.Tpt,
            PhysicalTables: [ancestor],
            TphFilter: null,
            TptHierarchy: new TptHierarchyMetadata(
                AncestorTables: [ancestor],
                OwnedDescendantTables: [],
                ExcludedSubtypeTables: [excluded],
                InheritanceLinks: [],
                AnchorTableIndex: 0,
                TenantTableIndex: 0
            ),
            MappedProperties: new Dictionary<string, MappedPropertyMetadata>(),
            AnonymiseMembers: [],
            AnonymisedAtPropertyName: null,
            ErasureSubjectColumns: []
        );

        using var tptCmd = PostgresRowLocatorSql.BuildTptRowLockCommand(
            conn,
            transaction: null,
            tptEntity,
            [7],
            selectClause: "t.tableoid::text, t.ctid::text",
            tenantId: null,
            filterByTenant: false,
            projectTenantColumn: true,
            out var resolvedTenantCol
        );

        resolvedTenantCol.Should().Be(tenantCol);
        tptCmd.Should().NotBeNull();
        tptCmd!
            .CommandText.Should()
            .Contain("SELECT t.tableoid::text, t.ctid::text, a0.\"tenant_id\"")
            .And.Contain("FROM \"public\".\"child_items\" t")
            .And.Contain("JOIN \"public\".\"base_items\" a0 ON a0.\"id\" = t.\"id\"")
            .And.Contain(
                "NOT EXISTS (SELECT 1 FROM \"public\".\"sub_items\" ex0 WHERE ex0.\"id\" = t.\"id\")"
            )
            .And.NotContain("@tenantId")
            .And.Contain("FOR UPDATE OF t, a0;");
        tptCmd.Parameters.Select(p => p.ParameterName).Should().BeEquivalentTo(["pk0"]);

        var nonTptEntity = tptEntity with { TptHierarchy = null };
        PostgresRowLocatorSql
            .BuildTptRowLockCommand(
                conn,
                transaction: null,
                nonTptEntity,
                [7],
                selectClause: "t.tableoid::text, t.ctid::text",
                tenantId: null,
                filterByTenant: false,
                projectTenantColumn: false,
                out var missingTenantCol
            )
            .Should()
            .BeNull();
        missingTenantCol.Should().BeNull();
    }

    [Fact]
    public void TryConvertProviderTenantId_HandlesRawGuidStringGuidStrongIdConverterAndNulls()
    {
        var guid = Guid.NewGuid();
        var rawGuidCol = new ColumnMetadata("tenant_id", typeof(Guid), "uuid", null);
        var stringGuidCol = new ColumnMetadata("tenant_id", typeof(string), "text", null);
        var strongIdConverter = new ValueConverter<StrongTenantId, Guid>(
            v => v.Value,
            v => new StrongTenantId(v)
        );
        var strongIdCol = new ColumnMetadata(
            "tenant_id",
            typeof(StrongTenantId),
            "uuid",
            strongIdConverter
        );

        PostgresParameterBinder.TryConvertProviderTenantId(rawGuidCol, null).Should().BeNull();
        PostgresParameterBinder
            .TryConvertProviderTenantId(rawGuidCol, DBNull.Value)
            .Should()
            .BeNull();
        PostgresParameterBinder.TryConvertProviderTenantId(rawGuidCol, guid).Should().Be(guid);
        PostgresParameterBinder
            .TryConvertProviderTenantId(rawGuidCol, guid.ToString("D"))
            .Should()
            .Be(guid);
        PostgresParameterBinder
            .TryConvertProviderTenantId(stringGuidCol, guid.ToString("D"))
            .Should()
            .Be(guid);
        PostgresParameterBinder.TryConvertProviderTenantId(strongIdCol, guid).Should().Be(guid);

        var invalidAct = () =>
            PostgresParameterBinder.TryConvertProviderTenantId(stringGuidCol, "not-a-guid");
        invalidAct.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData("", "")]
    [InlineData("   ", "")]
    [InlineData("jsonb[]", "jsonb[]")]
    [InlineData("uuid[]", "uuid[]")]
    [InlineData("  jsonb[]  ", "jsonb[]")]
    [InlineData("jsonb ARRAY", "jsonb ARRAY")]
    [InlineData("text array", "text array")]
    [InlineData("pg_catalog.uuid", "uuid")]
    [InlineData("public.citext", "citext")]
    [InlineData("\"public\".\"citext\"", "citext")]
    [InlineData("\"my.schema\".\"citext\"", "citext")]
    [InlineData("\"public\".\"bpchar\"(8)", "bpchar")]
    [InlineData("extensions.citext", "citext")]
    [InlineData("timestamp(6) with time zone", "timestamp with time zone")]
    [InlineData("timestamp (6)   with   time zone", "timestamp with time zone")]
    [InlineData("timestamp(3) without time zone", "timestamp without time zone")]
    [InlineData("time(6) with time zone", "time with time zone")]
    [InlineData("character varying(128)", "character varying")]
    [InlineData("bpchar(8)", "bpchar")]
    [InlineData("char(4)", "char")]
    [InlineData("varchar(10", "varchar(10")]
    [InlineData("array", "array")]
    public void NormalizeScalarStoreType_NormalizesBuiltInsAndPreservesArrays(
        string storeType,
        string expected
    )
    {
        PostgresParameterBinder.NormalizeScalarStoreType(storeType).Should().Be(expected);
    }

    [Theory]
    [InlineData("my_uuid_status")]
    [InlineData("public.json_format_kind")]
    [InlineData("custom_citext_label")]
    [InlineData("event_timestamp_tag")]
    [InlineData("event_timestamptz_tag")]
    [InlineData("varchar_custom")]
    [InlineData("char_status")]
    [InlineData("jsonb[]")]
    [InlineData("uuid[]")]
    [InlineData("jsonb array")]
    public void ParameterBinder_DoesNotMisclassifyCustomOrArrayStoreTypesAsBuiltInScalars(
        string storeType
    )
    {
        var guidText = Guid.NewGuid().ToString("D");
        var col = new ColumnMetadata("col", typeof(string), storeType, null);

        var param = PostgresParameterBinder.CreateTypedParameter(col, "p", guidText);
        param.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        param.Value.Should().Be(guidText);

        PostgresParameterBinder.IsTimestampWithTimeZone(storeType).Should().BeFalse();
        PostgresParameterBinder.IsTimestampWithoutTimeZone(storeType).Should().BeFalse();
    }

    [Theory]
    [InlineData("time with time zone")]
    [InlineData("time(6) with time zone")]
    [InlineData("pg_catalog.timetz")]
    [InlineData("event_timestamp_tag")]
    [InlineData("event_timestamptz_tag")]
    [InlineData("timestamp[]")]
    [InlineData("timestamptz[]")]
    public void ParameterBinder_DoesNotMatchNonTimestampTypesAsTimestamps(string storeType)
    {
        PostgresParameterBinder.IsTimestampWithTimeZone(storeType).Should().BeFalse();
        PostgresParameterBinder.IsTimestampWithoutTimeZone(storeType).Should().BeFalse();
    }

    [Theory]
    [InlineData("pg_catalog.citext", NpgsqlDbType.Citext)]
    [InlineData("public.citext", NpgsqlDbType.Citext)]
    [InlineData("\"public\".\"citext\"", NpgsqlDbType.Citext)]
    [InlineData("extensions.citext", NpgsqlDbType.Citext)]
    [InlineData("character varying(128)", NpgsqlDbType.Varchar)]
    [InlineData("pg_catalog.varchar(64)", NpgsqlDbType.Varchar)]
    [InlineData("bpchar(8)", NpgsqlDbType.Char)]
    [InlineData("pg_catalog.bpchar(8)", NpgsqlDbType.Char)]
    [InlineData("char(4)", NpgsqlDbType.Char)]
    [InlineData("character(4)", NpgsqlDbType.Char)]
    [InlineData("jsonb", NpgsqlDbType.Jsonb)]
    [InlineData("pg_catalog.jsonb", NpgsqlDbType.Jsonb)]
    [InlineData("json", NpgsqlDbType.Json)]
    [InlineData("pg_catalog.json", NpgsqlDbType.Json)]
    public void ParameterBinder_BindsExactNormalizedStringStoreTypes(
        string storeType,
        NpgsqlDbType expectedDbType
    )
    {
        var col = new ColumnMetadata("col", typeof(string), storeType, null);
        var param = PostgresParameterBinder.CreateTypedParameter(col, "p", "{}");

        param.NpgsqlDbType.Should().Be(expectedDbType);
        param.Value.Should().Be("{}");
    }

    [Fact]
    public void ParameterBinder_BindsExactNormalizedUuidAndTimestampStoreTypes()
    {
        var guid = Guid.NewGuid();
        var uuidCol = new ColumnMetadata("id", typeof(string), "pg_catalog.uuid", null);
        var uuidParam = PostgresParameterBinder.CreateTypedParameter(
            uuidCol,
            "p",
            guid.ToString("D")
        );
        uuidParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        uuidParam.Value.Should().Be(guid);

        var nonGuidUuidParam = PostgresParameterBinder.CreateTypedParameter(
            uuidCol,
            "p",
            "not-a-guid"
        );
        nonGuidUuidParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        nonGuidUuidParam.Value.Should().Be("not-a-guid");

        PostgresParameterBinder
            .IsTimestampWithTimeZone("timestamp(6) with time zone")
            .Should()
            .BeTrue();
        PostgresParameterBinder
            .IsTimestampWithoutTimeZone("timestamp(6) with time zone")
            .Should()
            .BeFalse();
        PostgresParameterBinder.IsTimestampWithTimeZone("pg_catalog.timestamptz").Should().BeTrue();

        PostgresParameterBinder
            .IsTimestampWithoutTimeZone("timestamp(3) without time zone")
            .Should()
            .BeTrue();
        PostgresParameterBinder
            .IsTimestampWithTimeZone("timestamp(3) without time zone")
            .Should()
            .BeFalse();
        PostgresParameterBinder
            .IsTimestampWithoutTimeZone("pg_catalog.timestamp(3)")
            .Should()
            .BeTrue();

        var tstzCol = new ColumnMetadata(
            "ts",
            typeof(DateTime),
            "timestamp(6) with time zone",
            null
        );
        var tstzParam = PostgresParameterBinder.CreateTypedParameter(
            tstzCol,
            "p",
            new DateTime(2026, 3, 15, 12, 0, 0, DateTimeKind.Utc)
        );
        tstzParam.NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);

        var tsCol = new ColumnMetadata(
            "ts",
            typeof(DateTime),
            "timestamp(3) without time zone",
            null
        );
        var tsParam = PostgresParameterBinder.CreateTypedParameter(
            tsCol,
            "p",
            new DateTime(2026, 3, 15, 12, 0, 0, DateTimeKind.Utc)
        );
        tsParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        ((DateTime)tsParam.Value!).Kind.Should().Be(DateTimeKind.Unspecified);
    }

    [Fact]
    public async Task CommitAsync_ThrowsObjectDisposedException_AndRollbackIsNoOpAfterDispose()
    {
        await using var db = await CreateTestDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await using var lease = await CohortConnectionLease.AcquireAsync(context);

        var uow = await PostgresUnitOfWork.BeginAsync(context, lease, TimeSpan.FromSeconds(1));
        await uow.DisposeAsync();
        await uow.DisposeAsync(); // idempotent

        await FluentActions
            .Awaiting(() => uow.CommitAsync())
            .Should()
            .ThrowAsync<ObjectDisposedException>();

        await FluentActions.Awaiting(() => uow.RollbackAsync()).Should().NotThrowAsync();
    }

    private async Task<TestPostgresDatabase> CreateTestDatabaseAsync()
    {
        var db = await postgres.CreateDatabaseAsync();
        await using var conn = new NpgsqlConnection(db.MigratorConnectionString);
        await conn.OpenAsync();
        await ExecuteNonQueryAsync(conn, null, ScratchTableSql);
        return db;
    }

    private static ScratchDbContext CreateDbContext(string connectionString)
    {
        var options = new DbContextOptionsBuilder<ScratchDbContext>()
            .UseNpgsql(connectionString)
            .Options;
        return new ScratchDbContext(options);
    }

    private static ScratchDbContext CreateDbContext(NpgsqlConnection connection)
    {
        var options = new DbContextOptionsBuilder<ScratchDbContext>().UseNpgsql(connection).Options;
        return new ScratchDbContext(options);
    }

    private static async Task InsertItemAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        Guid id,
        string label
    )
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO public.uow_items (id, label) VALUES (@id, @label);",
            connection,
            transaction
        );
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("label", label);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<Dictionary<Guid, string>> ReadItemLabelsAsync(string connectionString)
    {
        var result = new Dictionary<Guid, string>();
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT id, label FROM public.uow_items;", conn);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            result[reader.GetGuid(0)] = reader.GetString(1);
        }

        return result;
    }

    private static async Task<string> ReadLockTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction
    )
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT current_setting('lock_timeout');",
            connection,
            transaction
        );
        var value = await cmd.ExecuteScalarAsync();
        return value as string ?? string.Empty;
    }

    private static async Task ExecuteNonQueryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql
    )
    {
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<Dictionary<Guid, string>> ReadRunStatusesAsync(
        string connectionString
    )
    {
        var result = new Dictionary<Guid, string>();
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT run_id, status FROM public.retention_runs;",
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            result[reader.GetGuid(0)] = reader.GetString(1);
        }

        return result;
    }

    private static async Task<Dictionary<Guid, string>> ReadSummaryStrategiesAsync(
        string connectionString
    )
    {
        var result = new Dictionary<Guid, string>();
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT run_id, strategy FROM public.retention_run_entity_summaries;",
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            result[reader.GetGuid(0)] = reader.GetString(1);
        }

        return result;
    }

    private sealed class FixedDbContextAccessor(DbContext dbContext) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => dbContext;

        public IDbContextOptions? GetDbContextOptions() => null;

        public DbContext? TryGetDbContext() => dbContext;
    }

    private sealed class ScratchDbContext(DbContextOptions<ScratchDbContext> options)
        : DbContext(options);

    private readonly record struct StrongTenantId(Guid Value);

    private enum SampleStatus
    {
        Active = 1,
        Archived = 2,
    }
}
