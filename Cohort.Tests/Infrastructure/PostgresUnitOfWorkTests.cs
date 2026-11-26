using System.Data;
using System.Globalization;
using System.Transactions;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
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
    [InlineData(DataIsolationLevel.RepeatableRead)]
    [InlineData(DataIsolationLevel.Serializable)]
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

    [Fact]
    public async Task RollbackAsync_ToleratesAbortedOuterSerializableTransaction()
    {
        await using var db = await CreateTestDatabaseAsync();
        var rowId = Guid.NewGuid();

        await using (var seedConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await seedConn.OpenAsync();
            await InsertItemAsync(seedConn, null, rowId, "initial");
        }

        await using var context = CreateDbContext(db.MigratorConnectionString);
        await using var serializableTx = await context.Database.BeginTransactionAsync(
            DataIsolationLevel.Serializable
        );

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(1)
        );

        // Read the row inside the SERIALIZABLE transaction.
        await using (
            var readCmd = new NpgsqlCommand(
                "SELECT label FROM public.uow_items WHERE id = @id;",
                uow.Connection,
                uow.Transaction
            )
        )
        {
            readCmd.Parameters.AddWithValue("id", rowId);
            await readCmd.ExecuteScalarAsync();
        }

        // Concurrent transaction updates and commits the same row.
        await using (var otherConn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await otherConn.OpenAsync();
            await using var updateCmd = new NpgsqlCommand(
                "UPDATE public.uow_items SET label = 'concurrent' WHERE id = @id;",
                otherConn
            );
            updateCmd.Parameters.AddWithValue("id", rowId);
            await updateCmd.ExecuteNonQueryAsync();
        }

        // Updating the row in the SERIALIZABLE transaction triggers 40001 and aborts the tx.
        var serializationEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var updateCmd = new NpgsqlCommand(
                    "UPDATE public.uow_items SET label = 'conflict' WHERE id = @id;",
                    uow.Connection,
                    uow.Transaction
                );
                updateCmd.Parameters.AddWithValue("id", rowId);
                await updateCmd.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();

        serializationEx.Which.SqlState.Should().Be(PostgresErrorCodes.SerializationFailure);

        // RollbackAsync must tolerate 25P02 without masking the original 40001.
        await FluentActions.Awaiting(() => uow.RollbackAsync()).Should().NotThrowAsync();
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

    private sealed class ScratchDbContext(DbContextOptions<ScratchDbContext> options)
        : DbContext(options);

    private readonly record struct StrongTenantId(Guid Value);
}
