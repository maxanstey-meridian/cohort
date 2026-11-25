using System.Data;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit;

namespace Cohort.Tests.JudgeSelfTests;

[Collection(PostgresCollection.Name)]
public sealed class PostgresHarnessSelfTests(PostgresContainerFixture fixture)
{
    [Fact]
    public async Task SharedContainer_ProvidesIsolatedPerTestDatabases_AndDropsOnDispose()
    {
        string disposedDatabaseName;

        await using (var dbA = await fixture.CreateDatabaseAsync())
        await using (var dbB = await fixture.CreateDatabaseAsync())
        {
            disposedDatabaseName = dbA.DatabaseName;
            dbA.DatabaseName.Should().NotBe(dbB.DatabaseName);

            await ExecuteNonQueryAsync(
                dbA.MigratorConnectionString,
                "CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL); INSERT INTO items VALUES (1, 'only-in-a');"
            );

            await ExecuteNonQueryAsync(
                dbB.MigratorConnectionString,
                "CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL);"
            );

            var countA = await ExecuteScalarLongAsync(
                dbA.AdminConnectionString,
                "SELECT COUNT(*) FROM items;"
            );
            var countB = await ExecuteScalarLongAsync(
                dbB.AdminConnectionString,
                "SELECT COUNT(*) FROM items;"
            );

            countA.Should().Be(1);
            countB.Should().Be(0);
        }

        var stillExists = await ExecuteScalarBoolAsync(
            fixture.AdminConnectionString,
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = @name);",
            new Dictionary<string, object?> { ["name"] = disposedDatabaseName }
        );
        stillExists.Should().BeFalse();
    }

    [Fact]
    public async Task TemplateDatabase_ClonesSchemaAndData_IntoIsolatedDatabases()
    {
        var templateName = await fixture.CreateTemplateDatabaseAsync(async conn =>
        {
            await using var cmd = new NpgsqlCommand(
                """
                CREATE TABLE seeded_records (
                    id INT PRIMARY KEY,
                    name TEXT NOT NULL
                );
                INSERT INTO seeded_records (id, name) VALUES (1, 'from-template');
                """,
                conn
            );
            await cmd.ExecuteNonQueryAsync();
        });

        await using var clone1 = await fixture.CreateDatabaseAsync(templateName);
        await using var clone2 = await fixture.CreateDatabaseAsync(templateName);

        await ExecuteNonQueryAsync(
            clone1.TenantRoleConnectionString,
            "INSERT INTO seeded_records (id, name) VALUES (2, 'only-in-clone-1');"
        );

        var count1 = await ExecuteScalarLongAsync(
            clone1.AdminConnectionString,
            "SELECT COUNT(*) FROM seeded_records;"
        );
        var count2 = await ExecuteScalarLongAsync(
            clone2.AdminConnectionString,
            "SELECT COUNT(*) FROM seeded_records;"
        );

        count1.Should().Be(2);
        count2.Should().Be(1);
    }

    [Fact]
    public async Task RespawnReset_ClearsTableRows_WhilePreservingSchema()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE TABLE records (
                id INT PRIMARY KEY,
                payload TEXT NOT NULL
            );
            """
        );

        var respawner = await db.CreateRespawnerAsync();

        await ExecuteNonQueryAsync(
            db.TenantRoleConnectionString,
            "INSERT INTO records (id, payload) VALUES (1, 'first'), (2, 'second');"
        );

        (await ExecuteScalarLongAsync(db.AdminConnectionString, "SELECT COUNT(*) FROM records;"))
            .Should()
            .Be(2);

        await db.ResetAsync(respawner);

        (await ExecuteScalarLongAsync(db.AdminConnectionString, "SELECT COUNT(*) FROM records;"))
            .Should()
            .Be(0);

        // Verify schema survived reset by inserting again.
        await ExecuteNonQueryAsync(
            db.TenantRoleConnectionString,
            "INSERT INTO records (id, payload) VALUES (3, 'after-reset');"
        );
        (await ExecuteScalarLongAsync(db.AdminConnectionString, "SELECT COUNT(*) FROM records;"))
            .Should()
            .Be(1);
    }

    [Fact]
    public async Task RoleGrantsAndRls_EnforceTenantIsolationAndLeastPrivilege_WhileAdminSeesAllRows()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE TABLE tenant_docs (
                id INT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                title TEXT NOT NULL
            );

            INSERT INTO tenant_docs (id, tenant_id, title)
            VALUES (1, 'tenant-a', 'Alpha'), (2, 'tenant-b', 'Beta');

            ALTER TABLE tenant_docs ENABLE ROW LEVEL SECURITY;

            CREATE POLICY tenant_isolation ON tenant_docs
                USING (tenant_id = current_setting('app.tenant_id', true));
            """
        );

        // Tenant role cannot CREATE in public schema.
        var tenantCreate = async () =>
            await ExecuteNonQueryAsync(
                db.TenantRoleConnectionString,
                "CREATE TABLE unauthorized_table (id INT);"
            );
        var tenantCreateEx = await tenantCreate.Should().ThrowAsync<PostgresException>();
        tenantCreateEx.Which.SqlState.Should().Be("42501");

        // System role can SELECT (with no RLS bypass, setting tenant_id or reading non-RLS table),
        // and cannot INSERT/DELETE.
        var systemInsert = async () =>
            await ExecuteNonQueryAsync(
                db.SystemRoleConnectionString,
                "INSERT INTO tenant_docs (id, tenant_id, title) VALUES (3, 'tenant-a', 'Denied');"
            );
        var systemInsertEx = await systemInsert.Should().ThrowAsync<PostgresException>();
        systemInsertEx.Which.SqlState.Should().Be("42501");

        // Tenant role sees only its own tenant's rows under RLS.
        await using (var tenantConn = new NpgsqlConnection(db.TenantRoleConnectionString))
        {
            await tenantConn.OpenAsync();
            await using var tx = await tenantConn.BeginTransactionAsync();
            await using (
                var setTenant = new NpgsqlCommand(
                    "SELECT set_config('app.tenant_id', 'tenant-a', true);",
                    tenantConn,
                    tx
                )
            )
            {
                await setTenant.ExecuteScalarAsync();
            }

            await using var query = new NpgsqlCommand(
                "SELECT title FROM tenant_docs ORDER BY id;",
                tenantConn,
                tx
            );
            var titles = new List<string>();
            await using var reader = await query.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                titles.Add(reader.GetString(0));
            }

            titles.Should().Equal("Alpha");
        }

        // Admin connection sees all rows across all tenants.
        var adminCount = await ExecuteScalarLongAsync(
            db.AdminConnectionString,
            "SELECT COUNT(*) FROM tenant_docs;"
        );
        adminCount.Should().Be(2);
    }

    [Fact]
    public async Task StatementLogCapture_RecordsOrderedStatements_AndProvesZeroStatementsWhenIdle()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var activeCapture = new StatementLogCapture(fixture);
        var capturedConnectionString = activeCapture.BuildCapturedConnectionString(
            db.AdminConnectionString
        );

        var marker1 = $"marker_one_{Guid.NewGuid():N}";
        var marker2 = $"marker_two_{Guid.NewGuid():N}";

        await using (var connection = new NpgsqlConnection(capturedConnectionString))
        {
            await connection.OpenAsync();
            await using var cmd1 = new NpgsqlCommand($"SELECT '{marker1}';", connection);
            await cmd1.ExecuteScalarAsync();

            // Parameterized query exercises PostgreSQL's extended protocol ("LOG:  execute ...:").
            await using var cmd2 = new NpgsqlCommand(
                $"SELECT @val::text AS {marker2};",
                connection
            );
            cmd2.Parameters.AddWithValue("val", "param-value");
            await cmd2.ExecuteScalarAsync();
        }

        var recorded = await activeCapture.ReadStatementsAsync();
        recorded.Should().Contain(s => s.Contains(marker1, StringComparison.Ordinal));
        recorded.Should().Contain(s => s.Contains(marker2, StringComparison.Ordinal));

        var firstIndex = recorded
            .Select((stmt, idx) => (stmt, idx))
            .First(x => x.stmt.Contains(marker1, StringComparison.Ordinal))
            .idx;
        var secondIndex = recorded
            .Select((stmt, idx) => (stmt, idx))
            .First(x => x.stmt.Contains(marker2, StringComparison.Ordinal))
            .idx;
        firstIndex.Should().BeLessThan(secondIndex);

        // Idle capture sees zero statements even when another connection runs a query.
        var idleCapture = new StatementLogCapture(fixture);
        await ExecuteScalarLongAsync(db.AdminConnectionString, "SELECT 42;");

        var idleStatements = await idleCapture.ReadStatementsAsync();
        idleStatements.Should().BeEmpty();
    }

    [Theory]
    [InlineData(RowLockMode.ForUpdate)]
    [InlineData(RowLockMode.ForNoKeyUpdate)]
    [InlineData(RowLockMode.ForShare)]
    [InlineData(RowLockMode.ForKeyShare)]
    public async Task LockProbe_BlocksCompetingForUpdateNowaitUntilReleased_ForAllLockModes(
        RowLockMode lockMode
    )
    {
        await using var db = await fixture.CreateDatabaseAsync();
        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE TABLE lock_targets (
                id INT PRIMARY KEY,
                payload TEXT NOT NULL
            );
            INSERT INTO lock_targets (id, payload) VALUES (1, 'target');
            """
        );

        await using var probe = await LockProbe.AcquireAsync(
            db.AdminConnectionString,
            "public.lock_targets",
            "id = @id",
            lockMode,
            new Dictionary<string, object?> { ["id"] = 1 }
        );

        probe.Acquired.IsCompletedSuccessfully.Should().BeTrue();
        probe.BackendPid.Should().BeGreaterThan(0);

        // Competing FOR UPDATE NOWAIT must fail immediately with 55P03 (lock_not_available).
        var nowaitAttempt = async () =>
        {
            await using var competitor = new NpgsqlConnection(db.AdminConnectionString);
            await competitor.OpenAsync();
            await using var tx = await competitor.BeginTransactionAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT 1 FROM public.lock_targets WHERE id = 1 FOR UPDATE NOWAIT;",
                competitor,
                tx
            );
            await cmd.ExecuteScalarAsync();
        };

        var lockEx = await nowaitAttempt.Should().ThrowAsync<PostgresException>();
        lockEx.Which.SqlState.Should().Be("55P03");

        // Start a competing blocking FOR UPDATE, wait deterministically via pg_locks, then release.
        using var waiterCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var blockingCompetitorTask = Task.Run(
            async () =>
            {
                await using var competitor = new NpgsqlConnection(db.AdminConnectionString);
                await competitor.OpenAsync(waiterCts.Token);
                await using var tx = await competitor.BeginTransactionAsync(waiterCts.Token);
                await using var cmd = new NpgsqlCommand(
                    "SELECT 1 FROM public.lock_targets WHERE id = 1 FOR UPDATE;",
                    competitor,
                    tx
                );
                var result = await cmd.ExecuteScalarAsync(waiterCts.Token);
                await tx.CommitAsync(waiterCts.Token);
                return result;
            },
            waiterCts.Token
        );

        await probe.WaitForWaiterAsync(waiterCts.Token);
        blockingCompetitorTask.IsCompleted.Should().BeFalse();

        if (lockMode is RowLockMode.ForUpdate or RowLockMode.ForShare)
        {
            await probe.CommitAsync(waiterCts.Token);
        }
        else
        {
            await probe.RollbackAsync(waiterCts.Token);
        }

        var competitorResult = await blockingCompetitorTask;
        competitorResult.Should().Be(1);
    }

    [Fact]
    public async Task LockProbe_ThrowsWhenPredicateMatchesZeroRows()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            "CREATE TABLE empty_targets (id INT PRIMARY KEY);"
        );

        var acquire = async () =>
            await LockProbe.AcquireAsync(
                db.AdminConnectionString,
                "public.empty_targets",
                "id = 999",
                RowLockMode.ForUpdate
            );

        await acquire.Should().ThrowAsync<InvalidOperationException>().WithMessage("*zero rows*");
    }

    [Fact]
    public async Task CallerTransactionProbe_PreservesUsabilityAndLockTimeout_AcrossAllModesAndIsolationLevels()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE TABLE probe_notes (
                id SERIAL PRIMARY KEY,
                note TEXT NOT NULL
            );
            """
        );

        var probe = new CallerTransactionProbe<ProbeDbContext>(
            db.AdminConnectionString,
            options => new ProbeDbContext(options)
        );

        var results = await probe.RunAllAsync(
            async (context, connection, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    "INSERT INTO probe_notes (note) VALUES (@note);",
                    connection
                );
                cmd.Parameters.AddWithValue(
                    "note",
                    context.Database.CurrentTransaction is null ? "no-ef-tx" : "with-ef-tx"
                );
                await cmd.ExecuteNonQueryAsync(ct);
            }
        );

        results.Should().HaveCount(12);
        results.Should().OnlyContain(r => r.LockTimeoutAfter == r.LockTimeoutBefore);
        results
            .Select(r => r.Mode)
            .Distinct()
            .Should()
            .BeEquivalentTo(CallerTransactionProbe.AllModes);
        results
            .Select(r => r.IsolationLevel)
            .Distinct()
            .Should()
            .BeEquivalentTo(CallerTransactionProbe.AllIsolationLevels);

        // Verify RawConnection specifically leaves DbContext.Database.CurrentTransaction null.
        await probe.RunAsync(
            CallerTransactionMode.RawConnection,
            IsolationLevel.ReadCommitted,
            (context, _, _) =>
            {
                context.Database.CurrentTransaction.Should().BeNull();
                return Task.CompletedTask;
            }
        );

        var committedCount = await ExecuteScalarLongAsync(
            db.AdminConnectionString,
            "SELECT COUNT(*) FROM probe_notes;"
        );
        committedCount.Should().Be(12);
    }

    [Fact]
    public async Task CallerTransactionProbe_FailsWhenDelegateAltersLockTimeoutWithoutRestoring()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        var probe = new CallerTransactionProbe<ProbeDbContext>(
            db.AdminConnectionString,
            options => new ProbeDbContext(options)
        );

        var run = async () =>
            await probe.RunAsync(
                CallerTransactionMode.BeginTransactionAsync,
                IsolationLevel.ReadCommitted,
                async (_, connection, ct) =>
                {
                    await using var cmd = new NpgsqlCommand(
                        "SET LOCAL lock_timeout = '1234ms';",
                        connection
                    );
                    await cmd.ExecuteNonQueryAsync(ct);
                }
            );

        await run.Should().ThrowAsync<InvalidOperationException>().WithMessage("*lock_timeout*");
    }

    [Fact]
    public async Task CallerTransactionProbe_FailsWhenDelegateLeavesTransactionAborted()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        var probe = new CallerTransactionProbe<ProbeDbContext>(
            db.AdminConnectionString,
            options => new ProbeDbContext(options)
        );

        var run = async () =>
            await probe.RunAsync(
                CallerTransactionMode.UseTransactionAsync,
                IsolationLevel.ReadCommitted,
                async (_, connection, ct) =>
                {
                    try
                    {
                        await using var cmd = new NpgsqlCommand(
                            "SELECT * FROM nonexistent_table_aborts_tx;",
                            connection
                        );
                        await cmd.ExecuteNonQueryAsync(ct);
                    }
                    catch (PostgresException)
                    {
                        // Swallow the error without rolling back to a savepoint, leaving the
                        // transaction aborted.
                    }
                }
            );

        var ex = await run.Should().ThrowAsync<PostgresException>();
        ex.Which.SqlState.Should().Be("25P02");
    }

    private static async Task ExecuteNonQueryAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> ExecuteScalarLongAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        var result = await command.ExecuteScalarAsync();
        return Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<bool> ExecuteScalarBoolAsync(
        string connectionString,
        string sql,
        IReadOnlyDictionary<string, object?> parameters
    )
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value ?? DBNull.Value);
        }

        var result = await command.ExecuteScalarAsync();
        return Convert.ToBoolean(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    private sealed class ProbeDbContext(DbContextOptions<ProbeDbContext> options)
        : DbContext(options);
}
