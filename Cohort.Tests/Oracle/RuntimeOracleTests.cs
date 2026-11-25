using System.Data;
using System.Globalization;
using System.Reflection;
using System.Transactions;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NSubstitute;
using Xunit;
using DataIsolationLevel = System.Data.IsolationLevel;
using TxIsolationLevel = System.Transactions.IsolationLevel;

namespace Cohort.Tests;

[Collection(PostgresCollection.Name)]
public sealed class RuntimeOracleTests(
    PostgresContainerFixture postgres,
    PgbouncerContainerFixture pgbouncer
) : IClassFixture<PgbouncerContainerFixture>
{
    private const string RuntimeSchemaSql = """
        CREATE TABLE public.runtime_records (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL,
            subject_id uuid NOT NULL,
            due_at timestamptz NOT NULL,
            label text NOT NULL
        );

        CREATE TABLE public.runtime_tenantless_records (
            id uuid PRIMARY KEY,
            due_at timestamptz NOT NULL,
            label text NOT NULL
        );
        """;

    private const string TenantlessSchemaSql = """
        CREATE TABLE public.runtime_tenantless_records (
            id uuid PRIMARY KEY,
            due_at timestamptz NOT NULL,
            label text NOT NULL
        );
        """;

    private const string OwnedTxFailureTriggerSql = """
        CREATE OR REPLACE FUNCTION public.abort_on_fail_label_delete() RETURNS trigger AS $$
        BEGIN
            IF OLD.label = 'fail-me' THEN
                RAISE EXCEPTION 'injected batch failure for the owned-tx oracle row' USING ERRCODE = 'CH900';
            END IF;
            RETURN OLD;
        END;
        $$ LANGUAGE plpgsql;

        CREATE TRIGGER trg_abort_fail_label_delete
        BEFORE DELETE ON public.runtime_records
        FOR EACH ROW EXECUTE FUNCTION public.abort_on_fail_label_delete();
        """;

    private static readonly string[] _executionContextCaseNames = ["Tenant", "System"];

    [Fact]
    public void Api_Enum_Retention_System_Work_Readiness()
    {
        string[] expectedMembers = ["Readiness", "TenantlessPass"];

        Enum.GetNames<RetentionSystemWork>()
            .Should()
            .BeEquivalentTo(expectedMembers, "the locked enum exposes exactly these members");
        Enum.GetNames<RetentionSystemWork>()
            .Should()
            .Contain("Readiness", "Readiness names startup or runtime readiness validation work");
    }

    [Fact]
    public void Api_Enum_Retention_System_Work_Tenantless_Pass()
    {
        string[] expectedMembers = ["Readiness", "TenantlessPass"];

        Enum.GetNames<RetentionSystemWork>()
            .Should()
            .BeEquivalentTo(expectedMembers, "the locked enum exposes exactly these members");
        Enum.GetNames<RetentionSystemWork>()
            .Should()
            .Contain(
                "TenantlessPass",
                "TenantlessPass names a retention sweep pass over entities marked with RetentionTenantless"
            );
    }

    [Fact]
    public async Task Api_Ext_Retention_Execution_Scope_Unisolated()
    {
        IRetentionExecutionScope scope = RetentionExecutionScope.Unisolated;
        scope
            .Should()
            .NotBeNull("Unisolated is the built-in default IRetentionExecutionScope instance");

        var workRuns = 0;
        await scope.RunAsync(
            new RetentionExecutionContext.System(RetentionSystemWork.Readiness),
            () =>
            {
                workRuns++;
                return Task.CompletedTask;
            }
        );

        workRuns
            .Should()
            .Be(
                1,
                "the default scope runs the work delegate directly with no added session or row-level-security isolation"
            );
    }

    [Fact]
    public async Task Api_Port_Retention_Execution_Scope_Run_Async()
    {
        var scope = RetentionExecutionScope.Unisolated;
        var workRuns = 0;
        var workGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var runTask = scope.RunAsync(
            new RetentionExecutionContext.Tenant(Guid.NewGuid()),
            async () =>
            {
                workRuns++;
                await workGate.Task;
            }
        );

        runTask
            .IsCompleted.Should()
            .BeFalse("the returned task completes when the work completes, not before");

        workGate.SetResult();
        await runTask;

        workRuns
            .Should()
            .Be(
                1,
                "the work delegate executes exactly once inside the requested execution context"
            );
    }

    [Fact]
    public void Api_Type_Retention_Execution_Context_System()
    {
        typeof(RetentionExecutionContext)
            .IsAbstract.Should()
            .BeTrue("the execution context is a closed public abstract record");
        typeof(RetentionExecutionContext)
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Should()
            .BeEmpty("the abstract record is closed to external construction");

        var cases = typeof(RetentionExecutionContext).GetNestedTypes(
            BindingFlags.Public | BindingFlags.NonPublic
        );
        cases
            .Select(caseType => caseType.Name)
            .Should()
            .BeEquivalentTo(
                _executionContextCaseNames,
                "the only cases are the nested sealed records Tenant and System"
            );
        cases.Should().OnlyContain(caseType => caseType.IsSealed);

        RetentionExecutionContext.System context = new(RetentionSystemWork.TenantlessPass);
        context
            .Work.Should()
            .Be(
                RetentionSystemWork.TenantlessPass,
                "the System case carries the supplied RetentionSystemWork value"
            );
    }

    [Fact]
    public void Api_Type_Retention_Execution_Context_Tenant()
    {
        typeof(RetentionExecutionContext)
            .IsAbstract.Should()
            .BeTrue("the execution context is a closed public abstract record");

        var cases = typeof(RetentionExecutionContext).GetNestedTypes(
            BindingFlags.Public | BindingFlags.NonPublic
        );
        cases
            .Select(caseType => caseType.Name)
            .Should()
            .BeEquivalentTo(
                _executionContextCaseNames,
                "the abstract record exposes only the Tenant and System cases"
            );

        var tenantId = Guid.NewGuid();
        RetentionExecutionContext.Tenant context = new(tenantId);
        context
            .TenantId.Should()
            .Be(tenantId, "the Tenant case carries the supplied tenant identifier");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Caller_Tx_Begin_Read_Committed() =>
        await ProveSweepEnlistsInCallerEfTransactionAsync(DataIsolationLevel.ReadCommitted);

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Caller_Tx_Begin_Repeatable_Read() =>
        await ProveSweepEnlistsInCallerEfTransactionAsync(DataIsolationLevel.RepeatableRead);

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Caller_Tx_Begin_Serializable() =>
        await ProveSweepEnlistsInCallerEfTransactionAsync(DataIsolationLevel.Serializable);

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Caller_Tx_Raw_Connection()
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var committedRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (committedRowId, Guid.NewGuid(), Guid.NewGuid(), "committed")
        );

        // The host opens an NpgsqlTransaction directly on the connection and never enlists
        // through the EF Core transaction API; Cohort executes inside the caller-owned
        // transaction and leaves commit and rollback to the caller.
        await using (var connection = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await connection.OpenAsync();
            await using var callerTransaction = await connection.BeginTransactionAsync();

            await using (
                var provider = BuildCohort(o => o.UseNpgsql(connection), o => o.SingleTenant())
            )
            await using (var scope = provider.CreateAsyncScope())
            {
                var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
                context
                    .Database.CurrentTransaction.Should()
                    .BeNull("the host did not enlist through the EF Core transaction API");

                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord))
                    .Affected.Should()
                    .Be(1, "the sweep executes inside the caller-owned NpgsqlTransaction");

                (await CountTenantRowsAsync(connection, callerTransaction))
                    .Should()
                    .Be(0, "the retirement joins the caller transaction");
                (await RowExistsAsync(db.AdminConnectionString, committedRowId))
                    .Should()
                    .BeTrue("the retirement is uncommitted while the caller transaction is open");

                await callerTransaction.CommitAsync();
            }
        }

        (await RowExistsAsync(db.AdminConnectionString, committedRowId))
            .Should()
            .BeFalse("the caller's commit makes the retirement durable");

        var rolledBackRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rolledBackRowId, Guid.NewGuid(), Guid.NewGuid(), "rolled-back")
        );

        await using (var connection = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await connection.OpenAsync();
            await using var callerTransaction = await connection.BeginTransactionAsync();

            await using (
                var provider = BuildCohort(o => o.UseNpgsql(connection), o => o.SingleTenant())
            )
            await using (var scope = provider.CreateAsyncScope())
            {
                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord)).Affected.Should().Be(1);

                (await CountTenantRowsAsync(connection, callerTransaction)).Should().Be(0);

                await callerTransaction.RollbackAsync();
            }
        }

        (await RowExistsAsync(db.AdminConnectionString, rolledBackRowId))
            .Should()
            .BeTrue("rollback stays with the caller, so the row survives");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Caller_Tx_Transaction_Scope()
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var committedRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (committedRowId, Guid.NewGuid(), Guid.NewGuid(), "committed")
        );

        using (
            var ambient = new TransactionScope(
                TransactionScopeOption.Required,
                new TransactionOptions { IsolationLevel = TxIsolationLevel.ReadCommitted },
                TransactionScopeAsyncFlowOption.Enabled
            )
        )
        {
            await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
            await connection.OpenAsync();

            await using (
                var provider = BuildCohort(o => o.UseNpgsql(connection), o => o.SingleTenant())
            )
            await using (var scope = provider.CreateAsyncScope())
            {
                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord))
                    .Affected.Should()
                    .Be(1, "the sweep executes inside the ambient TransactionScope");

                (await CountTenantRowsAsync(connection, transaction: null))
                    .Should()
                    .Be(0, "the retirement joins the ambient transaction");
                (await RowExistsAsync(db.AdminConnectionString, committedRowId))
                    .Should()
                    .BeTrue("changes commit only when the ambient scope completes successfully");

                ambient.Complete();
            }
        }

        (await RowExistsAsync(db.AdminConnectionString, committedRowId))
            .Should()
            .BeFalse("the completed ambient scope made the retirement durable");

        var rolledBackRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rolledBackRowId, Guid.NewGuid(), Guid.NewGuid(), "rolled-back")
        );

        using (
            var ambient = new TransactionScope(
                TransactionScopeOption.Required,
                new TransactionOptions { IsolationLevel = TxIsolationLevel.ReadCommitted },
                TransactionScopeAsyncFlowOption.Enabled
            )
        )
        {
            await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
            await connection.OpenAsync();

            await using (
                var provider = BuildCohort(o => o.UseNpgsql(connection), o => o.SingleTenant())
            )
            await using (var scope = provider.CreateAsyncScope())
            {
                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord)).Affected.Should().Be(1);

                (await CountTenantRowsAsync(connection, transaction: null)).Should().Be(0);
            }

            // Completing nothing: disposing without Complete rolls the ambient scope back.
        }

        (await RowExistsAsync(db.AdminConnectionString, rolledBackRowId))
            .Should()
            .BeTrue("the incompletely completed scope rolled back, so the row survives");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Caller_Tx_Use_Transaction()
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var committedRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (committedRowId, Guid.NewGuid(), Guid.NewGuid(), "committed")
        );

        await using (var connection = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await connection.OpenAsync();
            await using var callerTransaction = await connection.BeginTransactionAsync();

            await using (
                var provider = BuildCohort(o => o.UseNpgsql(connection), o => o.SingleTenant())
            )
            await using (var scope = provider.CreateAsyncScope())
            {
                var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
                await context.Database.UseTransactionAsync(callerTransaction);

                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord))
                    .Affected.Should()
                    .Be(1, "the sweep executes inside the enlisted external DbTransaction");

                (await CountTenantRowsAsync(connection, callerTransaction))
                    .Should()
                    .Be(0, "the retirement joins the enlisted external transaction");
                (await RowExistsAsync(db.AdminConnectionString, committedRowId))
                    .Should()
                    .BeTrue("the retirement is uncommitted while the caller transaction is open");

                await callerTransaction.CommitAsync();
            }
        }

        (await RowExistsAsync(db.AdminConnectionString, committedRowId))
            .Should()
            .BeFalse("the caller's commit makes the retirement durable");

        var rolledBackRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rolledBackRowId, Guid.NewGuid(), Guid.NewGuid(), "rolled-back")
        );

        await using (var connection = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await connection.OpenAsync();
            await using var callerTransaction = await connection.BeginTransactionAsync();

            await using (
                var provider = BuildCohort(o => o.UseNpgsql(connection), o => o.SingleTenant())
            )
            await using (var scope = provider.CreateAsyncScope())
            {
                var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
                await context.Database.UseTransactionAsync(callerTransaction);

                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord)).Affected.Should().Be(1);

                (await CountTenantRowsAsync(connection, callerTransaction)).Should().Be(0);

                await callerTransaction.RollbackAsync();
            }
        }

        (await RowExistsAsync(db.AdminConnectionString, rolledBackRowId))
            .Should()
            .BeTrue("rollback stays with the caller, so the row survives");
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Lock_For_No_Key_Update() =>
        await ProveLockContentionAsync(RowLockMode.ForNoKeyUpdate);

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Lock_For_Share() =>
        await ProveLockContentionAsync(RowLockMode.ForShare);

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Lock_For_Update() =>
        await ProveLockContentionAsync(RowLockMode.ForUpdate);

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Owned_Tx()
    {
        await using var db = await CreateRuntimeDatabaseAsync(extraSql: OwnedTxFailureTriggerSql);
        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o =>
            {
                o.SingleTenant();
                o.BatchSize(1000);
            }
        );

        // Half one: Cohort opens and commits its own transaction per batch, so retired rows
        // are durable once the batch commits.
        var committedIds = new[] { Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid() };
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            committedIds
                .Select(id => (id, Guid.NewGuid(), Guid.NewGuid(), "owned-commit"))
                .ToArray()
        );

        await using (var scope = provider.CreateAsyncScope())
        {
            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var result = await sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
            );
            CountFor(result, typeof(RuntimeTenantRecord))
                .Affected.Should()
                .Be(3, "Cohort retires the due rows in its own batch");
        }

        await AssertTenantRowsAsync(
            db.AdminConnectionString,
            committedIds.Select(PurgedRow).ToArray()
        );

        // Half two: a failed batch rolls back without leaving partial retirement behind.
        // The trigger aborts the batch when the middle row is deleted, so per-row auto-commit
        // would leave the first row retired while batch atomicity leaves all three in place.
        var firstRowId = Guid.NewGuid();
        var failingRowId = Guid.NewGuid();
        var thirdRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (firstRowId, Guid.NewGuid(), Guid.NewGuid(), "clean"),
            (failingRowId, Guid.NewGuid(), Guid.NewGuid(), "fail-me"),
            (thirdRowId, Guid.NewGuid(), Guid.NewGuid(), "clean")
        );

        await using (var scope = provider.CreateAsyncScope())
        {
            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            RetentionSweepResult? result = null;
            Exception? thrown = null;
            try
            {
                result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
            }
            catch (Exception error)
            {
                thrown = error;
            }

            thrown
                .Should()
                .NotBeOfType<NotImplementedException>(
                    "a NotImplementedException stub means Cohort opens and commits no transaction of its own, so the locked expect is unmet"
                );
            if (result is not null)
            {
                result
                    .EntityFailures.Should()
                    .NotBeEmpty("the failed batch is recorded, not silently swallowed");
            }
        }

        await AssertTenantRowsAsync(
            db.AdminConnectionString,
            PresentRow(firstRowId),
            PresentRow(failingRowId),
            PresentRow(thirdRowId)
        );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Pgbouncer_Transaction_Mode()
    {
        var databaseName = await pgbouncer.CreateDatabaseAsync();
        await pgbouncer.ExecuteSqlAsync(databaseName, RuntimeSchemaSql);

        var subjectId = Guid.NewGuid();
        var otherSubjectId = Guid.NewGuid();
        var firstSubjectRowId = Guid.NewGuid();
        var secondSubjectRowId = Guid.NewGuid();
        var otherRowId = Guid.NewGuid();

        await using (
            var adminConnection = new NpgsqlConnection(
                pgbouncer.BuildAdminConnectionString(databaseName)
            )
        )
        {
            await adminConnection.OpenAsync();
            await SeedTenantRowsAsync(
                adminConnection,
                (firstSubjectRowId, Guid.NewGuid(), subjectId, "pgbouncer-one"),
                (secondSubjectRowId, Guid.NewGuid(), subjectId, "pgbouncer-two"),
                (otherRowId, Guid.NewGuid(), otherSubjectId, "pgbouncer-other")
            );
        }

        // BatchSize(1) forces one transaction per retired row, so pooled server connections
        // rotate between batches and any session-pinned state would break the run.
        await using var provider = BuildCohort(
            o => o.UseNpgsql(pgbouncer.BuildPgBouncerConnectionString(databaseName)),
            o =>
            {
                o.SingleTenant();
                o.BatchSize(1);
            }
        );
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var erasure = scope.ServiceProvider.GetRequiredService<IRetentionErasure>();

        var erasureResult = await erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("runtime-pgbouncer-subject", subjectId)
            )
        );
        erasureResult
            .Complete.Should()
            .BeTrue("erasure batches complete through PgBouncer transaction pooling");
        erasureResult
            .Counts.Should()
            .Contain(
                count => count.EntityType == typeof(RuntimeTenantRecord) && count.Affected == 2,
                "both subject rows erase through the transaction-pooling proxy"
            );

        var sweepResult = await sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
        );
        CountFor(sweepResult, typeof(RuntimeTenantRecord))
            .Affected.Should()
            .Be(1, "the remaining batch retires through the proxy as connections rotate");

        var judge = new TablePostStateJudge(pgbouncer.BuildAdminConnectionString(databaseName));
        var judgeResult = await judge.VerifyAsync(
            "public",
            "runtime_records",
            [PurgedRow(firstSubjectRowId), PurgedRow(secondSubjectRowId), PurgedRow(otherRowId)],
            strictRowCount: true
        );
        judgeResult.IsMatch.Should().BeTrue(judgeResult.FormatDiagnostics());
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Rls_System_Role()
    {
        const string rlsSql = """
            ALTER TABLE public.runtime_tenantless_records ENABLE ROW LEVEL SECURITY;
            CREATE POLICY runtime_system_role_only ON public.runtime_tenantless_records
                USING (current_user = 'cohort_app_system');
            GRANT DELETE ON public.runtime_tenantless_records TO cohort_app_system;
            """;
        await using var db = await CreateRuntimeDatabaseAsync(
            extraSql: rlsSql,
            tenantlessTableOnly: true
        );

        var rowIds = new[] { Guid.NewGuid(), Guid.NewGuid() };
        await SeedTenantlessRowsAsync(db.AdminConnectionString, rowIds);

        var recordingScope = new RecordingExecutionScope();
        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.SystemRoleConnectionString),
            o => o.SingleTenant(),
            services => services.AddScoped<IRetentionExecutionScope>(_ => recordingScope)
        );
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
        );
        CountFor(result, typeof(RuntimeTenantlessRecord))
            .Affected.Should()
            .Be(
                2,
                "the tenantless pass retires rows that only the system role can see through RLS"
            );

        recordingScope
            .Contexts.OfType<RetentionExecutionContext.System>()
            .Should()
            .Contain(
                system => system.Work == RetentionSystemWork.TenantlessPass,
                "the tenantless pass executes inside the registered scope with RetentionExecutionContext.System(work)"
            );
        recordingScope
            .WorkRunCount.Should()
            .Be(1, "the system work delegate runs exactly once inside the scope");

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var judgeResult = await judge.VerifyAsync(
            "public",
            "runtime_tenantless_records",
            rowIds.Select(PurgedRow).ToArray(),
            strictRowCount: true
        );
        judgeResult.IsMatch.Should().BeTrue(judgeResult.FormatDiagnostics());
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Rls_Tenant_Role()
    {
        const string rlsSql = """
            ALTER TABLE public.runtime_records ENABLE ROW LEVEL SECURITY;
            CREATE POLICY runtime_tenant_isolation ON public.runtime_records
                USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
            """;
        await using var db = await CreateRuntimeDatabaseAsync(extraSql: rlsSql);

        var tenantAId = Guid.NewGuid();
        var tenantBId = Guid.NewGuid();
        var tenantARowIds = new[] { Guid.NewGuid(), Guid.NewGuid() };
        var tenantBRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (tenantARowIds[0], tenantAId, Guid.NewGuid(), "tenant-a-one"),
            (tenantARowIds[1], tenantAId, Guid.NewGuid(), "tenant-a-two"),
            (tenantBRowId, tenantBId, Guid.NewGuid(), "tenant-b")
        );

        var registeredScopes = new List<RecordingExecutionScope>();
        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.TenantRoleConnectionString),
            o => o.MultiTenant("TenantId"),
            services =>
                services.AddScoped<IRetentionExecutionScope>(sp =>
                {
                    var registered = new RecordingExecutionScope(
                        sp.GetRequiredService<RuntimeOracleDbContext>(),
                        tenantAId
                    );
                    registeredScopes.Add(registered);
                    return registered;
                })
        );
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(tenantAId), DateTimeOffset.UtcNow)
        );
        CountFor(result, typeof(RuntimeTenantRecord))
            .Affected.Should()
            .Be(2, "retirement touches only rows visible to the bound tenant");

        var bindingScope = registeredScopes.Should().ContainSingle().Subject;
        bindingScope
            .Contexts.OfType<RetentionExecutionContext.Tenant>()
            .Should()
            .Contain(
                tenant => tenant.TenantId == tenantAId,
                "the tenant sweep executes inside the registered scope with RetentionExecutionContext.Tenant(tenantId)"
            );
        bindingScope
            .WorkRunCount.Should()
            .Be(1, "the tenant sweep's work delegate runs exactly once inside the scope");

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var judgeResult = await judge.VerifyAsync(
            "public",
            "runtime_records",
            [PurgedRow(tenantARowIds[0]), PurgedRow(tenantARowIds[1]), PresentRow(tenantBRowId)],
            strictRowCount: true
        );
        judgeResult.IsMatch.Should().BeTrue(judgeResult.FormatDiagnostics());
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Cap_Runtime_Savepoint()
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var rowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rowId, Guid.NewGuid(), Guid.NewGuid(), "savepoint")
        );

        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o => o.SingleTenant()
        );
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
        await using var transaction = await context.Database.BeginTransactionAsync();
        var callerConnection = (NpgsqlConnection)context.Database.GetDbConnection();
        var callerTransaction = (NpgsqlTransaction)transaction.GetDbTransaction();

        await ExecuteSqlAsync(callerConnection, "SAVEPOINT cohort_oracle_sp;");

        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
        );
        CountFor(result, typeof(RuntimeTenantRecord))
            .Affected.Should()
            .Be(1, "the sweep retires the due row inside the caller transaction");

        (await CountTenantRowsAsync(callerConnection, callerTransaction))
            .Should()
            .Be(0, "the retirement is enlisted inside the caller transaction");

        // The active SAVEPOINT survives the sweep untouched: the caller can still roll back
        // to it, which undoes the sweep's retirement and keeps transaction boundaries with
        // the caller.
        await ExecuteSqlAsync(callerConnection, "ROLLBACK TO SAVEPOINT cohort_oracle_sp;");

        (await CountTenantRowsAsync(callerConnection, callerTransaction))
            .Should()
            .Be(
                1,
                "rolling the caller's savepoint back undoes the sweep's retirement, so the savepoint was neither released nor rolled back by Cohort"
            );

        await transaction.CommitAsync();

        await AssertTenantRowsAsync(db.AdminConnectionString, PresentRow(rowId));
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Execution_Scope()
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var tenantId = Guid.NewGuid();
        var rowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rowId, tenantId, Guid.NewGuid(), "scoped")
        );

        var recordingScope = new RecordingExecutionScope();
        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o => o.MultiTenant("TenantId"),
            services => services.AddScoped<IRetentionExecutionScope>(_ => recordingScope)
        );
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        await sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(tenantId), DateTimeOffset.UtcNow)
        );
        recordingScope
            .Contexts.OfType<RetentionExecutionContext.Tenant>()
            .Should()
            .Contain(
                tenant => tenant.TenantId == tenantId,
                "tenant-scoped work executes inside RunAsync with RetentionExecutionContext.Tenant(tenantId)"
            );
        recordingScope.WorkRunCount.Should().Be(1);

        await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
        recordingScope
            .Contexts.OfType<RetentionExecutionContext.System>()
            .Should()
            .Contain(
                system => system.Work == RetentionSystemWork.TenantlessPass,
                "readiness or tenantless work executes inside RunAsync with RetentionExecutionContext.System(work)"
            );
        recordingScope
            .WorkRunCount.Should()
            .Be(2, "each execution runs its work delegate exactly once inside the scope");

        await AssertTenantRowsAsync(db.AdminConnectionString, PurgedRow(rowId));

        // With no custom scope registered, AddCohort defaults to the built-in Unisolated scope.
        await using var defaultProvider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o => o.MultiTenant("TenantId")
        );
        await using var defaultScope = defaultProvider.CreateAsyncScope();
        defaultScope
            .ServiceProvider.GetRequiredService<IRetentionExecutionScope>()
            .Should()
            .BeSameAs(
                RetentionExecutionScope.Unisolated,
                "AddCohort defaults to RetentionExecutionScope.Unisolated when the host registers no custom scope"
            );
    }

    [Fact]
    [Trait("OracleStatus", "shortfall")]
    public async Task Ruling_Lock_Contention()
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var forUpdateRowId = Guid.NewGuid();
        var forNoKeyUpdateRowId = Guid.NewGuid();
        var forShareRowId = Guid.NewGuid();
        var forKeyShareRowId = Guid.NewGuid();
        var freeRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (forUpdateRowId, Guid.NewGuid(), Guid.NewGuid(), "for-update"),
            (forNoKeyUpdateRowId, Guid.NewGuid(), Guid.NewGuid(), "for-no-key-update"),
            (forShareRowId, Guid.NewGuid(), Guid.NewGuid(), "for-share"),
            (forKeyShareRowId, Guid.NewGuid(), Guid.NewGuid(), "for-key-share"),
            (freeRowId, Guid.NewGuid(), Guid.NewGuid(), "free")
        );

        var probes = new List<LockProbe>();
        try
        {
            foreach (
                var (rowId, lockMode) in new[]
                {
                    (forUpdateRowId, RowLockMode.ForUpdate),
                    (forNoKeyUpdateRowId, RowLockMode.ForNoKeyUpdate),
                    (forShareRowId, RowLockMode.ForShare),
                    (forKeyShareRowId, RowLockMode.ForKeyShare),
                }
            )
            {
                probes.Add(
                    await LockProbe.AcquireAsync(
                        db.AdminConnectionString,
                        "public.runtime_records",
                        "id = @id",
                        lockMode,
                        new Dictionary<string, object?> { ["id"] = rowId }
                    )
                );
            }

            await using var provider = BuildCohort(
                o => o.UseNpgsql(db.MigratorConnectionString),
                o =>
                {
                    o.SingleTenant();
                    o.BatchSize(1000);
                    o.LockTimeout(TimeSpan.FromSeconds(1));
                }
            );
            await using var scope = provider.CreateAsyncScope();
            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

            var result = await sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
            );
            var counts = CountFor(result, typeof(RuntimeTenantRecord));
            counts
                .Affected.Should()
                .Be(1, "the unlocked due row retires; contention never fails unrelated rows");
            counts
                .SkippedCount.Should()
                .Be(4, "each locked row is skipped and accounted, never silently lost");

            foreach (
                var rowId in new[]
                {
                    forUpdateRowId,
                    forNoKeyUpdateRowId,
                    forShareRowId,
                    forKeyShareRowId,
                }
            )
            {
                (await RowExistsAsync(db.AdminConnectionString, rowId))
                    .Should()
                    .BeTrue("the locked row survives while its host lock is held");
            }

            (await RowExistsAsync(db.AdminConnectionString, freeRowId)).Should().BeFalse();

            foreach (var probe in probes)
            {
                await probe.CommitAsync();
            }

            probes.Clear();
        }
        finally
        {
            foreach (var probe in probes)
            {
                await probe.DisposeAsync();
            }
        }

        // A later sweep retires the previously locked rows: contention never lost data.
        await using var secondProvider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o =>
            {
                o.SingleTenant();
                o.BatchSize(1000);
            }
        );
        await using var secondScope = secondProvider.CreateAsyncScope();
        var secondResult = await secondScope
            .ServiceProvider.GetRequiredService<IRetentionSweep>()
            .ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
        CountFor(secondResult, typeof(RuntimeTenantRecord))
            .Affected.Should()
            .Be(4, "the previously locked rows retire once the host locks are released");
    }

    private async Task<TestPostgresDatabase> CreateRuntimeDatabaseAsync(
        string? extraSql = null,
        bool tenantlessTableOnly = false
    )
    {
        var schemaSql = tenantlessTableOnly ? TenantlessSchemaSql : RuntimeSchemaSql;
        var templateName = await postgres.CreateTemplateDatabaseAsync(async connection =>
        {
            await ExecuteSqlAsync(connection, schemaSql);
            if (!string.IsNullOrWhiteSpace(extraSql))
            {
                await ExecuteSqlAsync(connection, extraSql);
            }
        });

        return await postgres.CreateDatabaseAsync(templateName);
    }

    private async Task ProveSweepEnlistsInCallerEfTransactionAsync(
        DataIsolationLevel isolationLevel
    )
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var committedRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (committedRowId, Guid.NewGuid(), Guid.NewGuid(), "committed")
        );

        // Scenario one: the caller commits, so the retirement becomes durable only at commit.
        await using (
            var provider = BuildCohort(
                o => o.UseNpgsql(db.MigratorConnectionString),
                o => o.SingleTenant()
            )
        )
        await using (var scope = provider.CreateAsyncScope())
        {
            var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
            await using var transaction = await context.Database.BeginTransactionAsync(
                isolationLevel
            );
            var callerConnection = (NpgsqlConnection)context.Database.GetDbConnection();
            var callerTransaction = (NpgsqlTransaction)transaction.GetDbTransaction();

            (
                await ScalarStringAsync(
                    callerConnection,
                    callerTransaction,
                    "SHOW transaction_isolation;"
                )
            )
                .Should()
                .Be(
                    IsolationLevelName(isolationLevel),
                    $"the caller transaction is opened at {IsolationLevelName(isolationLevel)} isolation"
                );

            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var result = await sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
            );
            CountFor(result, typeof(RuntimeTenantRecord))
                .Affected.Should()
                .Be(1, "the sweep retires the due row into the caller transaction");

            (await CountTenantRowsAsync(callerConnection, callerTransaction))
                .Should()
                .Be(0, "the retirement is enlisted inside the caller transaction");
            (await RowExistsAsync(db.AdminConnectionString, committedRowId))
                .Should()
                .BeTrue("retired rows become visible only when the caller commits");

            await transaction.CommitAsync();
        }

        (await RowExistsAsync(db.AdminConnectionString, committedRowId))
            .Should()
            .BeFalse("the caller's commit makes the retirement durable");

        // Scenario two: the caller rolls back, so the row survives.
        var rolledBackRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rolledBackRowId, Guid.NewGuid(), Guid.NewGuid(), "rolled-back")
        );

        await using (
            var provider = BuildCohort(
                o => o.UseNpgsql(db.MigratorConnectionString),
                o => o.SingleTenant()
            )
        )
        await using (var scope = provider.CreateAsyncScope())
        {
            var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
            await using var transaction = await context.Database.BeginTransactionAsync(
                isolationLevel
            );
            var callerConnection = (NpgsqlConnection)context.Database.GetDbConnection();
            var callerTransaction = (NpgsqlTransaction)transaction.GetDbTransaction();

            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var result = await sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
            );
            CountFor(result, typeof(RuntimeTenantRecord)).Affected.Should().Be(1);

            (await CountTenantRowsAsync(callerConnection, callerTransaction)).Should().Be(0);
            (await RowExistsAsync(db.AdminConnectionString, rolledBackRowId))
                .Should()
                .BeTrue("the retirement is uncommitted while the caller transaction is open");

            await transaction.RollbackAsync();
        }

        (await RowExistsAsync(db.AdminConnectionString, rolledBackRowId))
            .Should()
            .BeTrue("rollback stays with the caller, so the row survives");
    }

    private async Task ProveLockContentionAsync(RowLockMode lockMode)
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var lockedRowId = Guid.NewGuid();
        var firstFreeRowId = Guid.NewGuid();
        var secondFreeRowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (lockedRowId, Guid.NewGuid(), Guid.NewGuid(), "contended"),
            (firstFreeRowId, Guid.NewGuid(), Guid.NewGuid(), "free-one"),
            (secondFreeRowId, Guid.NewGuid(), Guid.NewGuid(), "free-two")
        );

        await using var probe = await LockProbe.AcquireAsync(
            db.AdminConnectionString,
            "public.runtime_records",
            "id = @id",
            lockMode,
            new Dictionary<string, object?> { ["id"] = lockedRowId }
        );

        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o =>
            {
                o.SingleTenant();
                o.BatchSize(1000);
                o.LockTimeout(TimeSpan.FromSeconds(1));
            }
        );
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
        );
        var counts = CountFor(result, typeof(RuntimeTenantRecord));
        counts
            .Affected.Should()
            .Be(2, "unrelated due rows retire; lock contention never fails unrelated rows");
        counts
            .SkippedCount.Should()
            .Be(1, "the locked row is skipped and accounted, never silently lost");

        (await RowExistsAsync(db.AdminConnectionString, lockedRowId))
            .Should()
            .BeTrue("the locked row is skipped while the host transaction holds its lock");
        (await RowExistsAsync(db.AdminConnectionString, firstFreeRowId)).Should().BeFalse();
        (await RowExistsAsync(db.AdminConnectionString, secondFreeRowId)).Should().BeFalse();

        await probe.CommitAsync();
        await using var secondScope = provider.CreateAsyncScope();
        var secondResult = await secondScope
            .ServiceProvider.GetRequiredService<IRetentionSweep>()
            .ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
        CountFor(secondResult, typeof(RuntimeTenantRecord))
            .Affected.Should()
            .Be(
                1,
                "the skipped row retires once the host lock is released, so no data was silently lost"
            );
        (await RowExistsAsync(db.AdminConnectionString, lockedRowId))
            .Should()
            .BeFalse("the previously locked row is retired after the lock is released");
    }

    private static EntitySweepCount CountFor(RetentionSweepResult result, Type entityType)
    {
        var counts = result.Counts.FirstOrDefault(count => count.EntityType == entityType);
        counts.Should().NotBeNull($"the sweep result reports counts for {entityType.Name}");
        return counts!;
    }

    private static string IsolationLevelName(DataIsolationLevel isolationLevel) =>
        isolationLevel switch
        {
            DataIsolationLevel.ReadCommitted => "read committed",
            DataIsolationLevel.RepeatableRead => "repeatable read",
            DataIsolationLevel.Serializable => "serializable",
            _ => throw new ArgumentOutOfRangeException(
                nameof(isolationLevel),
                isolationLevel,
                null
            ),
        };

    private static IRetentionRuleProvider RuleProviderForPurge()
    {
        var provider = Substitute.For<IRetentionRuleProvider>();
        provider
            .ResolveAsync(Arg.Any<RetentionResolutionContext>(), Arg.Any<CancellationToken>())
            .Returns(new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge));
        return provider;
    }

    private static ServiceProvider BuildCohort(
        Action<DbContextOptionsBuilder> configureDbContext,
        Action<CohortOptionsBuilder> configureOptions,
        Action<IServiceCollection>? registerExtra = null
    )
    {
        var services = new ServiceCollection();
        services.AddDbContext<RuntimeOracleDbContext>(configureDbContext);
        services.AddCohort<RuntimeOracleDbContext>(configureOptions);
        services.AddSingleton(RuleProviderForPurge());
        registerExtra?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static async Task<JudgeResult> JudgeRuntimeRecordsAsync(
        string adminConnectionString,
        IReadOnlyList<RowExpectation> expectations
    )
    {
        var judge = new TablePostStateJudge(adminConnectionString);
        return await judge.VerifyAsync(
            "public",
            "runtime_records",
            expectations,
            strictRowCount: true
        );
    }

    private static async Task AssertTenantRowsAsync(
        string adminConnectionString,
        params RowExpectation[] expectations
    )
    {
        var result = await JudgeRuntimeRecordsAsync(adminConnectionString, expectations);
        result.IsMatch.Should().BeTrue(result.FormatDiagnostics());
    }

    private static RowExpectation PresentRow(Guid id) =>
        RowExpectation.Present(
            new Dictionary<string, object?> { ["id"] = id },
            new Dictionary<string, object?>()
        );

    private static RowExpectation PurgedRow(Guid id) =>
        RowExpectation.Purged(new Dictionary<string, object?> { ["id"] = id });

    private static async Task<bool> RowExistsAsync(string adminConnectionString, Guid id)
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT COUNT(*) FROM public.runtime_records WHERE id = @id;",
            connection
        );
        command.Parameters.AddWithValue("id", id);
        var count = Convert.ToInt64(
            await command.ExecuteScalarAsync(),
            CultureInfo.InvariantCulture
        );
        return count > 0;
    }

    private static async Task<long> CountTenantRowsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction
    )
    {
        await using var command = new NpgsqlCommand(
            "SELECT COUNT(*) FROM public.runtime_records;",
            connection,
            transaction
        );
        var result = await command.ExecuteScalarAsync();
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private static async Task<string> ScalarStringAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql
    )
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private static async Task ExecuteSqlAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task SeedTenantRowsAsync(
        string adminConnectionString,
        params (Guid Id, Guid TenantId, Guid SubjectId, string Label)[] rows
    )
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();
        await SeedTenantRowsAsync(connection, rows);
    }

    private static async Task SeedTenantRowsAsync(
        NpgsqlConnection connection,
        params (Guid Id, Guid TenantId, Guid SubjectId, string Label)[] rows
    )
    {
        foreach (var row in rows)
        {
            await using var command = new NpgsqlCommand(
                """
                INSERT INTO public.runtime_records (id, tenant_id, subject_id, due_at, label)
                VALUES (@id, @tenantId, @subjectId, @dueAt, @label);
                """,
                connection
            );
            command.Parameters.AddWithValue("id", row.Id);
            command.Parameters.AddWithValue("tenantId", row.TenantId);
            command.Parameters.AddWithValue("subjectId", row.SubjectId);
            command.Parameters.AddWithValue("dueAt", DateTimeOffset.UtcNow.AddDays(-1));
            command.Parameters.AddWithValue("label", row.Label);
            await command.ExecuteNonQueryAsync();
        }
    }

    private static async Task SeedTenantlessRowsAsync(
        string adminConnectionString,
        IReadOnlyList<Guid> ids
    )
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();
        foreach (var id in ids)
        {
            await using var command = new NpgsqlCommand(
                """
                INSERT INTO public.runtime_tenantless_records (id, due_at, label)
                VALUES (@id, @dueAt, 'tenantless');
                """,
                connection
            );
            command.Parameters.AddWithValue("id", id);
            command.Parameters.AddWithValue("dueAt", DateTimeOffset.UtcNow.AddDays(-1));
            await command.ExecuteNonQueryAsync();
        }
    }

    [RetentionEntityId("5d3a9e6c-2f14-4b8a-9d07-6e1c2b3a4d01")]
    [Retain("runtime-oracle", "DueAt")]
    public sealed class RuntimeTenantRecord
    {
        public Guid Id { get; set; }

        [RetentionTenant]
        public Guid TenantId { get; set; }

        [ErasureSubject("runtime-pgbouncer-subject")]
        public Guid SubjectId { get; set; }

        public DateTimeOffset DueAt { get; set; }

        public string Label { get; set; } = string.Empty;
    }

    [RetentionEntityId("5d3a9e6c-2f14-4b8a-9d07-6e1c2b3a4d02")]
    [Retain("runtime-oracle-tenantless", "DueAt")]
    [RetentionTenantless]
    public sealed class RuntimeTenantlessRecord
    {
        public Guid Id { get; set; }

        public DateTimeOffset DueAt { get; set; }

        public string Label { get; set; } = string.Empty;
    }

    public sealed class RuntimeOracleDbContext(DbContextOptions<RuntimeOracleDbContext> options)
        : DbContext(options)
    {
        public DbSet<RuntimeTenantRecord> TenantRecords => Set<RuntimeTenantRecord>();

        public DbSet<RuntimeTenantlessRecord> TenantlessRecords => Set<RuntimeTenantlessRecord>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<RuntimeTenantRecord>(entity =>
            {
                entity.ToTable("runtime_records");
                entity.HasKey(record => record.Id);
                entity.Property(record => record.Id).HasColumnName("id");
                entity.Property(record => record.TenantId).HasColumnName("tenant_id");
                entity.Property(record => record.SubjectId).HasColumnName("subject_id");
                entity.Property(record => record.DueAt).HasColumnName("due_at");
                entity.Property(record => record.Label).HasColumnName("label");
            });

            modelBuilder.Entity<RuntimeTenantlessRecord>(entity =>
            {
                entity.ToTable("runtime_tenantless_records");
                entity.HasKey(record => record.Id);
                entity.Property(record => record.Id).HasColumnName("id");
                entity.Property(record => record.DueAt).HasColumnName("due_at");
                entity.Property(record => record.Label).HasColumnName("label");
            });
        }
    }

    private sealed class RecordingExecutionScope(
        RuntimeOracleDbContext? boundContext = null,
        Guid? boundTenantId = null
    ) : IRetentionExecutionScope
    {
        public List<RetentionExecutionContext> Contexts { get; } = [];

        public int WorkRunCount { get; private set; }

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(work);

            Contexts.Add(context);

            NpgsqlConnection? connection = null;
            if (boundContext is not null)
            {
                connection = (NpgsqlConnection)boundContext.Database.GetDbConnection();
                await connection.OpenAsync(cancellationToken);
            }

            if (connection is not null && boundTenantId is { } tenantId)
            {
                await using var binding = new NpgsqlCommand(
                    "SELECT set_config('app.tenant_id', @tenantId, false);",
                    connection
                );
                binding.Parameters.AddWithValue(
                    "tenantId",
                    tenantId.ToString("D", CultureInfo.InvariantCulture)
                );
                await binding.ExecuteScalarAsync(cancellationToken);
            }

            WorkRunCount++;
            try
            {
                await work();
            }
            finally
            {
                if (connection is not null && boundTenantId is not null)
                {
                    await using var reset = new NpgsqlCommand(
                        "SELECT set_config('app.tenant_id', '', false);",
                        connection
                    );
                    await reset.ExecuteScalarAsync(CancellationToken.None);
                }
            }
        }
    }
}
