using System.Data;
using System.Globalization;
using System.Reflection;
using System.Transactions;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using NSubstitute;
using Xunit;
using static Cohort.Tests.Support.TestCountHelpers;
using static Cohort.Tests.Support.TestSqlHelpers;
using DataIsolationLevel = System.Data.IsolationLevel;
using TxIsolationLevel = System.Transactions.IsolationLevel;

namespace Cohort.Tests.Oracle;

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

        CREATE TABLE public.retention_holds (
            hold_id uuid PRIMARY KEY,
            entity_id uuid NOT NULL,
            record_key text NOT NULL,
            tenant_id uuid NULL,
            reason text NOT NULL,
            created_at timestamptz NOT NULL,
            expires_at timestamptz NULL,
            removed_at timestamptz NULL
        );

        CREATE TABLE public.retention_runs (
            run_id uuid PRIMARY KEY,
            tenant_id uuid NULL,
            run_kind text NOT NULL,
            status text NOT NULL,
            started_at timestamptz NOT NULL,
            completed_at timestamptz NULL
        );

        CREATE TABLE public.retention_run_entity_summaries (
            run_id uuid NOT NULL REFERENCES public.retention_runs(run_id),
            entity_id uuid NOT NULL,
            category text NOT NULL,
            strategy text NOT NULL,
            affected bigint NOT NULL,
            held bigint NOT NULL,
            blocked bigint NOT NULL,
            deferred bigint NOT NULL,
            null_anchor bigint NOT NULL,
            PRIMARY KEY (run_id, entity_id)
        );

        CREATE TABLE public.retention_run_rows (
            run_id uuid NOT NULL REFERENCES public.retention_runs(run_id),
            entity_id uuid NOT NULL,
            record_key text NOT NULL,
            PRIMARY KEY (run_id, entity_id, record_key)
        );

        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cohort_app_tenant')
                AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cohort_app_system') THEN
                GRANT SELECT, INSERT, UPDATE, DELETE
                    ON public.retention_holds,
                       public.retention_runs,
                       public.retention_run_entity_summaries,
                       public.retention_run_rows
                    TO cohort_app_tenant, cohort_app_system;
            END IF;
        END $$;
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
        string[] expectedMembers = ["Readiness", "TenantlessPass", "TenantEnumeration"];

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
        string[] expectedMembers = ["Readiness", "TenantlessPass", "TenantEnumeration"];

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
    public async Task Api_Enum_Retention_System_Work_Tenant_Enumeration()
    {
        string[] expectedMembers = ["Readiness", "TenantlessPass", "TenantEnumeration"];

        Enum.GetNames<RetentionSystemWork>()
            .Should()
            .BeEquivalentTo(expectedMembers, "the locked enum exposes exactly these members");

        await using var db = await CreateRuntimeDatabaseAsync();
        var tenantId = Guid.NewGuid();
        var rowId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rowId, tenantId, Guid.NewGuid(), "tenant-enum")
        );

        var startUtc = new DateTimeOffset(2026, 6, 15, 2, 55, 0, TimeSpan.Zero);
        var clock = new ObservableFakeTimeProvider(startUtc);
        var tenantSource = Substitute.For<IRetentionTenantSource>();
        tenantSource
            .GetTenantsAsync(Arg.Any<CancellationToken>())
            .Returns([new TenantContext(tenantId)]);
        var recordingScope = new RecordingExecutionScope();

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddLogging();
        services.AddDbContext<RuntimeOracleDbContext>(o =>
            o.UseNpgsql(db.MigratorConnectionString)
        );
        services.AddCohort<RuntimeOracleDbContext>(o =>
            o.MultiTenant("TenantId").Schedule("0 3 * * *").TimeZone("UTC")
        );
        services.AddCohortWorker();
        services.AddSingleton<IRetentionRuleProvider>(RuleProviderForPurge());
        services.AddSingleton(tenantSource);
        services.AddSingleton<IRetentionExecutionScope>(recordingScope);

        await using var provider = services.BuildServiceProvider();
        var worker = provider.GetServices<IHostedService>().Single();
        using var lifetime = new CancellationTokenSource();
        await worker.StartAsync(lifetime.Token);
        try
        {
            await clock.WaitForTimerRegistrationAsync(1, TimeSpan.FromSeconds(30));
            var timersBeforeTick = clock.TimerRegistrations;
            clock.Advance(TimeSpan.FromMinutes(6));
            await clock.WaitForTimerRegistrationAsync(
                timersBeforeTick + 1,
                TimeSpan.FromSeconds(30)
            );
        }
        finally
        {
            await lifetime.CancelAsync();
            await worker.StopAsync(CancellationToken.None);
        }

        recordingScope
            .Contexts.OfType<RetentionExecutionContext.System>()
            .Should()
            .Contain(
                system => system.Work == RetentionSystemWork.TenantEnumeration,
                "worker tenant discovery must execute inside IRetentionExecutionScope with RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration)"
            );
        recordingScope
            .Contexts.IndexOf(
                new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration)
            )
            .Should()
            .BeLessThan(
                recordingScope.Contexts.IndexOf(new RetentionExecutionContext.Tenant(tenantId)),
                "tenant enumeration runs before the enumerated tenant sweep"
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
    public async Task Cap_Runtime_Caller_Tx_Begin_Read_Committed() =>
        await ProveSweepEnlistsInCallerEfTransactionAsync(DataIsolationLevel.ReadCommitted);

    [Fact]
    public async Task Cap_Runtime_Caller_Tx_Begin_Repeatable_Read() =>
        await ProveSweepRefusesCallerEfTransactionAsync(DataIsolationLevel.RepeatableRead);

    [Fact]
    public async Task Cap_Runtime_Caller_Tx_Begin_Serializable() =>
        await ProveSweepRefusesCallerEfTransactionAsync(DataIsolationLevel.Serializable);

    [Fact]
    public async Task Cap_Runtime_Caller_Tx_Raw_Connection() =>
        await ProveCallerTransactionAsync(
            async (db, shouldCommit, runAndAssertAsync) =>
            {
                // The host opens an NpgsqlTransaction directly on the connection and never enlists
                // through the EF Core transaction API; Cohort executes inside the caller-owned
                // transaction and leaves commit and rollback to the caller.
                await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
                await connection.OpenAsync();
                await using var callerTransaction = await connection.BeginTransactionAsync();

                await using var provider = BuildCohort(
                    o => o.UseNpgsql(connection),
                    o =>
                    {
                        o.SingleTenant();
                        o.LockTimeout(TimeSpan.FromSeconds(5));
                    }
                );
                await using var scope = provider.CreateAsyncScope();
                var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
                context
                    .Database.CurrentTransaction.Should()
                    .BeNull("the host did not enlist through the EF Core transaction API");

                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                await runAndAssertAsync(connection, callerTransaction, sweep);

                if (shouldCommit)
                {
                    await callerTransaction.CommitAsync();
                }
                else
                {
                    await callerTransaction.RollbackAsync();
                }
            }
        );

    [Fact]
    public async Task Cap_Runtime_Caller_Tx_Transaction_Scope() =>
        await ProveCallerTransactionAsync(
            async (db, shouldCommit, runAndAssertAsync) =>
            {
                using var ambient = new TransactionScope(
                    TransactionScopeOption.Required,
                    new TransactionOptions { IsolationLevel = TxIsolationLevel.ReadCommitted },
                    TransactionScopeAsyncFlowOption.Enabled
                );

                await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
                await connection.OpenAsync();

                await using var provider = BuildCohort(
                    o => o.UseNpgsql(connection),
                    o =>
                    {
                        o.SingleTenant();
                        o.LockTimeout(TimeSpan.FromSeconds(5));
                    }
                );
                await using var scope = provider.CreateAsyncScope();
                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                await runAndAssertAsync(connection, null, sweep);

                if (shouldCommit)
                {
                    ambient.Complete();
                }
            }
        );

    [Fact]
    public async Task Cap_Runtime_Caller_Tx_Use_Transaction() =>
        await ProveCallerTransactionAsync(
            async (db, shouldCommit, runAndAssertAsync) =>
            {
                await using var connection = new NpgsqlConnection(db.MigratorConnectionString);
                await connection.OpenAsync();
                await using var callerTransaction = await connection.BeginTransactionAsync();

                await using var provider = BuildCohort(
                    o => o.UseNpgsql(connection),
                    o =>
                    {
                        o.SingleTenant();
                        o.LockTimeout(TimeSpan.FromSeconds(5));
                    }
                );
                await using var scope = provider.CreateAsyncScope();
                var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
                await context.Database.UseTransactionAsync(callerTransaction);

                var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                await runAndAssertAsync(connection, callerTransaction, sweep);

                if (shouldCommit)
                {
                    await callerTransaction.CommitAsync();
                }
                else
                {
                    await callerTransaction.RollbackAsync();
                }
            }
        );

    [Fact]
    public async Task Cap_Runtime_Lock_For_No_Key_Update() =>
        await ProveLockContentionAsync(RowLockMode.ForNoKeyUpdate);

    [Fact]
    public async Task Cap_Runtime_Lock_For_Share() =>
        await ProveLockContentionAsync(RowLockMode.ForShare);

    [Fact]
    public async Task Cap_Runtime_Lock_For_Update() =>
        await ProveLockContentionAsync(RowLockMode.ForUpdate);

    [Fact]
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

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_records",
            committedIds.Select(PurgedRow).ToArray(),
            strictRowCount: true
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
            var act = () =>
                sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
            var thrown = (await act.Should().ThrowAsync<PostgresException>()).Which;
            thrown.SqlState.Should().Be("CH900");
        }

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_records",
            [PresentRow(firstRowId), PresentRow(failingRowId), PresentRow(thirdRowId)],
            strictRowCount: true
        );

        // Half three: multi-statement rollback proof using a throwing IRetentionStep after DELETE
        // and retention_run_rows INSERT have already executed in the same batch transaction.
        await using var multiStmtDb = await CreateRuntimeDatabaseAsync();
        var stepRowOneId = Guid.NewGuid();
        var stepRowTwoId = Guid.NewGuid();
        await SeedTenantRowsAsync(
            multiStmtDb.AdminConnectionString,
            (stepRowOneId, Guid.NewGuid(), Guid.NewGuid(), "step-one"),
            (stepRowTwoId, Guid.NewGuid(), Guid.NewGuid(), "step-two")
        );

        var stepCounter = new ThrowingStepCounter();
        await using var multiStmtProvider = BuildCohort(
            o => o.UseNpgsql(multiStmtDb.MigratorConnectionString),
            o =>
            {
                o.SingleTenant();
                o.BatchSize(1000);
            },
            services =>
            {
                services.AddSingleton(stepCounter);
                services.AddRetirementStep<RuntimeTenantRecord, ThrowingRuntimeTenantStep>();
            }
        );

        await using (var scope = multiStmtProvider.CreateAsyncScope())
        {
            var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var act = () =>
                sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
            await act.Should()
                .ThrowAsync<InvalidOperationException>()
                .WithMessage("injected multi-statement batch step failure");
        }

        stepCounter
            .Invocations.Should()
            .Be(
                2,
                "DELETE and retention_run_rows INSERT executed for the batch and the step ran once before throwing on the second row"
            );

        await AssertTableStateAsync(
            new TablePostStateJudge(multiStmtDb.AdminConnectionString),
            "public.runtime_records",
            [PresentRow(stepRowOneId), PresentRow(stepRowTwoId)],
            strictRowCount: true
        );
        (
            await TestSqlHelpers.CountRowsAsync(
                multiStmtDb.AdminConnectionString,
                "public.retention_run_rows"
            )
        )
            .Should()
            .Be(0, "rolling back the batch transaction must also roll back retention_run_rows");
        (
            await TestSqlHelpers.CountRowsAsync(
                multiStmtDb.AdminConnectionString,
                "public.retention_runs",
                "status = 'failed' AND completed_at IS NOT NULL"
            )
        )
            .Should()
            .Be(1, "the run ledger must record the unhandled batch failure as failed");
    }

    [Fact]
    public async Task Cap_Runtime_Pgbouncer_Transaction_Mode()
    {
        var databaseName = await pgbouncer.CreateDatabaseAsync();
        try
        {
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
                await InstallRuntimeHoldGuardsAsync(adminConnection);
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

            await AssertTableStateAsync(
                new TablePostStateJudge(pgbouncer.BuildAdminConnectionString(databaseName)),
                "public.runtime_records",
                [
                    PurgedRow(firstSubjectRowId),
                    PurgedRow(secondSubjectRowId),
                    PurgedRow(otherRowId),
                ],
                strictRowCount: true
            );
        }
        finally
        {
            await pgbouncer.DropDatabaseAsync(databaseName);
        }
    }

    [Fact]
    public async Task Cap_Runtime_Rls_System_Role()
    {
        const string rlsSql = """
            ALTER TABLE public.runtime_tenantless_records ENABLE ROW LEVEL SECURITY;
            CREATE POLICY runtime_system_role_only ON public.runtime_tenantless_records
                USING (current_user = 'cohort_app_system');
            GRANT UPDATE, DELETE ON public.runtime_tenantless_records TO cohort_app_system;
            """;
        await using var db = await CreateRuntimeDatabaseAsync(extraSql: rlsSql);

        var rowIds = new[] { Guid.NewGuid(), Guid.NewGuid() };
        await SeedTenantlessRowsAsync(db.AdminConnectionString, rowIds);

        var registeredScopes = new List<RecordingExecutionScope>();
        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.TenantRoleConnectionString),
            o => o.MultiTenant("TenantId"),
            services =>
                services.AddScoped<IRetentionExecutionScope>(sp =>
                {
                    var registered = new RecordingExecutionScope(
                        sp.GetRequiredService<RuntimeOracleDbContext>(),
                        db.SystemRoleConnectionString
                    );
                    registeredScopes.Add(registered);
                    return registered;
                })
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

        var recordingScope = registeredScopes.Should().ContainSingle().Subject;
        recordingScope
            .Contexts.OfType<RetentionExecutionContext.System>()
            .Should()
            .ContainSingle(
                system => system.Work == RetentionSystemWork.TenantlessPass,
                "the tenantless pass executes once inside the registered scope with RetentionExecutionContext.System(work)"
            );

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_tenantless_records",
            rowIds.Select(PurgedRow).ToArray(),
            strictRowCount: true
        );
    }

    [Fact]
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
                        sp.GetRequiredService<RuntimeOracleDbContext>()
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
            .ContainSingle(
                tenant => tenant.TenantId == tenantAId,
                "the tenant sweep executes once inside the registered scope with RetentionExecutionContext.Tenant(tenantId)"
            );

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_records",
            [PurgedRow(tenantARowIds[0]), PurgedRow(tenantARowIds[1]), PresentRow(tenantBRowId)],
            strictRowCount: true
        );
    }

    [Fact]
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

        await ExecuteSqlAsync(context, "SAVEPOINT cohort_oracle_sp;");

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
        await ExecuteSqlAsync(context, "ROLLBACK TO SAVEPOINT cohort_oracle_sp;");

        (await CountTenantRowsAsync(callerConnection, callerTransaction))
            .Should()
            .Be(
                1,
                "rolling the caller's savepoint back undoes the sweep's retirement, so the savepoint was neither released nor rolled back by Cohort"
            );

        await transaction.CommitAsync();

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_records",
            [PresentRow(rowId)],
            strictRowCount: true
        );
    }

    [Fact]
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
            .ContainSingle(
                tenant => tenant.TenantId == tenantId,
                "tenant-scoped work executes once inside RunAsync with RetentionExecutionContext.Tenant(tenantId)"
            );

        await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
        recordingScope
            .Contexts.OfType<RetentionExecutionContext.System>()
            .Should()
            .ContainSingle(
                system => system.Work == RetentionSystemWork.TenantlessPass,
                "readiness or tenantless work executes once inside RunAsync with RetentionExecutionContext.System(work)"
            );

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_records",
            [PurgedRow(rowId)],
            strictRowCount: true
        );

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

    private async Task<TestPostgresDatabase> CreateRuntimeDatabaseAsync(string? extraSql = null)
    {
        var templateName = await postgres.CreateTemplateDatabaseAsync(async connection =>
        {
            await ExecuteConnectionSqlAsync(connection, RuntimeSchemaSql);
            await InstallRuntimeHoldGuardsAsync(connection);
            if (!string.IsNullOrWhiteSpace(extraSql))
            {
                await ExecuteConnectionSqlAsync(connection, extraSql);
            }
        });

        return await postgres.CreateDatabaseAsync(templateName);
    }

    private static Task InstallRuntimeHoldGuardsAsync(NpgsqlConnection connection)
    {
        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder
            .CreateCohortHoldGuard("public")
            .GuardHeldRows(
                "runtime_records",
                Guid.Parse("5d3a9e6c-2f14-4b8a-9d07-6e1c2b3a4d01"),
                schema: "public",
                cohortSchema: "public"
            )
            .GuardHeldRows(
                "runtime_tenantless_records",
                Guid.Parse("5d3a9e6c-2f14-4b8a-9d07-6e1c2b3a4d02"),
                schema: "public",
                cohortSchema: "public"
            );
        return CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            connection,
            migrationBuilder.Operations
        );
    }

    private async Task ProveSweepEnlistsInCallerEfTransactionAsync(
        DataIsolationLevel isolationLevel
    ) =>
        await ProveCallerTransactionAsync(
            async (db, shouldCommit, runAndAssertAsync) =>
            {
                await using var provider = BuildCohort(
                    o => o.UseNpgsql(db.MigratorConnectionString),
                    o =>
                    {
                        o.SingleTenant();
                        o.LockTimeout(TimeSpan.FromSeconds(5));
                    }
                );
                await using var scope = provider.CreateAsyncScope();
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
                await runAndAssertAsync(callerConnection, callerTransaction, sweep);

                if (shouldCommit)
                {
                    await transaction.CommitAsync();
                }
                else
                {
                    await transaction.RollbackAsync();
                }
            }
        );

    private async Task ProveSweepRefusesCallerEfTransactionAsync(DataIsolationLevel isolationLevel)
    {
        await using var db = await CreateRuntimeDatabaseAsync();
        var rowId = Guid.NewGuid();
        var isolationName = IsolationLevelName(isolationLevel);
        await SeedTenantRowsAsync(
            db.AdminConnectionString,
            (rowId, Guid.NewGuid(), Guid.NewGuid(), $"refused-{isolationName}")
        );

        await using var provider = BuildCohort(
            o => o.UseNpgsql(db.MigratorConnectionString),
            o =>
            {
                o.SingleTenant();
                o.LockTimeout(TimeSpan.FromSeconds(5));
            }
        );
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<RuntimeOracleDbContext>();
        await using var transaction = await context.Database.BeginTransactionAsync(isolationLevel);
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
            .Be(isolationName, $"the caller transaction is opened at {isolationName} isolation");

        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var act = () => sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow));
        var thrown = (await act.Should().ThrowAsync<InvalidOperationException>()).Which;
        thrown
            .Message.Should()
            .Contain(isolationName, "the refusal must identify the unsafe isolation level")
            .And.Contain("READ COMMITTED");

        (
            await ScalarStringAsync(
                callerConnection,
                callerTransaction,
                "SHOW transaction_isolation;"
            )
        )
            .Should()
            .Be(isolationName, "refusing enlistment must leave the caller transaction intact");

        await transaction.RollbackAsync();

        await AssertTableStateAsync(
            new TablePostStateJudge(db.AdminConnectionString),
            "public.runtime_records",
            [PresentRow(rowId)],
            strictRowCount: true
        );
        (await TestSqlHelpers.CountRowsAsync(db.AdminConnectionString, "public.retention_runs"))
            .Should()
            .Be(0, "refusing enlistment must not write a run ledger row");
    }

    private async Task ProveCallerTransactionAsync(
        Func<
            TestPostgresDatabase,
            bool,
            Func<NpgsqlConnection, NpgsqlTransaction?, IRetentionSweep, Task>,
            Task
        > runInCallerTransaction
    )
    {
        await using var db = await CreateRuntimeDatabaseAsync();

        foreach (var (shouldCommit, label) in new[] { (true, "committed"), (false, "rolled-back") })
        {
            var rowId = Guid.NewGuid();
            await SeedTenantRowsAsync(
                db.AdminConnectionString,
                (rowId, Guid.NewGuid(), Guid.NewGuid(), label)
            );

            await runInCallerTransaction(db, shouldCommit, async (connection, transaction, sweep) =>
            {
                var preLockTimeout = await ScalarStringAsync(
                    connection,
                    transaction,
                    "SHOW lock_timeout;"
                );

                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(DateTimeOffset.UtcNow)
                );
                CountFor(result, typeof(RuntimeTenantRecord))
                    .Affected.Should()
                    .Be(1, "the sweep retires the due row inside the caller transaction");

                (await ScalarStringAsync(connection, transaction, "SHOW lock_timeout;"))
                    .Should()
                    .Be(
                        preLockTimeout,
                        "Cohort restores the caller transaction's lock_timeout after ExecuteAsync"
                    );

                (await CountTenantRowsAsync(connection, transaction))
                    .Should()
                    .Be(0, "the retirement joins the caller transaction");
                (await RowExistsAsync(db.AdminConnectionString, rowId))
                    .Should()
                    .BeTrue("the retirement is uncommitted while the caller transaction is open");
            });

            if (shouldCommit)
            {
                (await RowExistsAsync(db.AdminConnectionString, rowId))
                    .Should()
                    .BeFalse("the caller's commit makes the retirement durable");
            }
            else
            {
                (await RowExistsAsync(db.AdminConnectionString, rowId))
                    .Should()
                    .BeTrue("rollback stays with the caller, so the row survives");
            }
        }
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

    private static StaticRuleProvider RuleProviderForPurge() =>
        new(
            ("runtime-oracle", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "runtime-oracle-tenantless",
                new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
            )
        );

    private static ServiceProvider BuildCohort(
        Action<DbContextOptionsBuilder> configureDbContext,
        Action<CohortOptionsBuilder> configureOptions,
        Action<IServiceCollection>? registerExtra = null
    )
    {
        var services = new ServiceCollection();
        services.AddDbContext<RuntimeOracleDbContext>(configureDbContext);
        services.AddCohort<RuntimeOracleDbContext>(configureOptions);
        services.AddSingleton<IRetentionRuleProvider>(RuleProviderForPurge());
        registerExtra?.Invoke(services);
        return services.BuildServiceProvider();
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
        using var suppressAmbient = new TransactionScope(
            TransactionScopeOption.Suppress,
            TransactionScopeAsyncFlowOption.Enabled
        );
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

    private static async Task ExecuteConnectionSqlAsync(NpgsqlConnection connection, string sql)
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
            modelBuilder.ConfigureCohortTables();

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
        string? systemRoleConnectionString = null
    ) : IRetentionExecutionScope
    {
        public List<RetentionExecutionContext> Contexts { get; } = [];

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(work);

            Contexts.Add(context);

            if (
                boundContext is not null
                && context is RetentionExecutionContext.System
                && !string.IsNullOrWhiteSpace(systemRoleConnectionString)
            )
            {
                var originalConnectionString = boundContext.Database.GetConnectionString();
                var existingConnection = boundContext.Database.GetDbConnection();
                if (existingConnection.State != ConnectionState.Closed)
                {
                    await existingConnection.CloseAsync();
                }

                boundContext.Database.SetConnectionString(systemRoleConnectionString);
                try
                {
                    await work();
                }
                finally
                {
                    var elevatedConnection = boundContext.Database.GetDbConnection();
                    if (elevatedConnection.State != ConnectionState.Closed)
                    {
                        await elevatedConnection.CloseAsync();
                    }

                    boundContext.Database.SetConnectionString(originalConnectionString);
                }

                return;
            }

            if (boundContext is not null && context is RetentionExecutionContext.Tenant tenant)
            {
                var connection = (NpgsqlConnection)boundContext.Database.GetDbConnection();
                if (connection.State != ConnectionState.Open)
                {
                    await connection.OpenAsync(cancellationToken);
                }

                await using (
                    var binding = new NpgsqlCommand(
                        "SELECT set_config('app.tenant_id', @tenantId, false);",
                        connection
                    )
                )
                {
                    binding.Parameters.AddWithValue(
                        "tenantId",
                        tenant.TenantId.ToString("D", CultureInfo.InvariantCulture)
                    );
                    await binding.ExecuteScalarAsync(cancellationToken);
                }

                try
                {
                    await work();
                }
                finally
                {
                    if (connection.State == ConnectionState.Open)
                    {
                        await using var reset = new NpgsqlCommand(
                            "SELECT set_config('app.tenant_id', '', false);",
                            connection
                        );
                        await reset.ExecuteScalarAsync(CancellationToken.None);
                    }
                }

                return;
            }

            await work();
        }
    }

    private sealed class ThrowingStepCounter
    {
        public int Invocations { get; set; }
    }

    private sealed class ThrowingRuntimeTenantStep(ThrowingStepCounter counter)
        : IRetentionStep<RuntimeTenantRecord>
    {
        public Task ExecuteAsync(
            RuntimeTenantRecord row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            counter.Invocations++;
            if (counter.Invocations >= 2)
            {
                throw new InvalidOperationException("injected multi-statement batch step failure");
            }

            return Task.CompletedTask;
        }
    }
}
