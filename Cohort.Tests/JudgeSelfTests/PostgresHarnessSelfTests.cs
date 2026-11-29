using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Npgsql;
using Xunit;

namespace Cohort.Tests.JudgeSelfTests;

[Collection(PostgresCollection.Name)]
public sealed class PostgresHarnessSelfTests(
    PostgresContainerFixture fixture,
    PgbouncerContainerFixture pgbouncer
) : IClassFixture<PgbouncerContainerFixture>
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

        var probe = await LockProbe.AcquireAsync(
            db.AdminConnectionString,
            "public.lock_targets",
            "id = @id",
            lockMode,
            new Dictionary<string, object?> { ["id"] = 1 }
        );

        try
        {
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

            if (lockMode is RowLockMode.ForUpdate or RowLockMode.ForShare)
            {
                await probe.CommitAsync();
            }
            else
            {
                await probe.DisposeAsync();
            }

            // Once released via CommitAsync or DisposeAsync, a competing FOR UPDATE NOWAIT
            // succeeds.
            await using var afterRelease = new NpgsqlConnection(db.AdminConnectionString);
            await afterRelease.OpenAsync();
            await using var afterTx = await afterRelease.BeginTransactionAsync();
            await using var afterCmd = new NpgsqlCommand(
                "SELECT 1 FROM public.lock_targets WHERE id = 1 FOR UPDATE NOWAIT;",
                afterRelease,
                afterTx
            );
            var acquiredAfterRelease = Convert.ToInt32(
                await afterCmd.ExecuteScalarAsync(),
                System.Globalization.CultureInfo.InvariantCulture
            );
            await afterTx.CommitAsync();

            acquiredAfterRelease.Should().Be(1);
        }
        finally
        {
            await probe.DisposeAsync();
        }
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
    public async Task GrantSchemaPrivilegesAsync_GrantsTenantAndSystemAccessOnNonPublicSchema()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE SCHEMA ordering;
            CREATE TABLE ordering.existing_orders (
                id SERIAL PRIMARY KEY,
                label TEXT NOT NULL
            );
            """
        );

        await db.GrantSchemaPrivilegesAsync("ordering");

        // Create a second table after granting to prove ALTER DEFAULT PRIVILEGES also applies.
        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE TABLE ordering.future_orders (
                id SERIAL PRIMARY KEY,
                label TEXT NOT NULL
            );
            """
        );

        // Tenant role can DML and use sequences on both pre-existing and post-grant tables.
        await ExecuteNonQueryAsync(
            db.TenantRoleConnectionString,
            """
            INSERT INTO ordering.existing_orders (label) VALUES ('before-grant');
            UPDATE ordering.existing_orders SET label = 'updated' WHERE label = 'before-grant';
            INSERT INTO ordering.future_orders (label) VALUES ('after-grant');
            """
        );

        // System role can SELECT from both tables, and cannot INSERT.
        (
            await ExecuteScalarLongAsync(
                db.SystemRoleConnectionString,
                "SELECT COUNT(*) FROM ordering.existing_orders;"
            )
        )
            .Should()
            .Be(1);
        (
            await ExecuteScalarLongAsync(
                db.SystemRoleConnectionString,
                "SELECT COUNT(*) FROM ordering.future_orders;"
            )
        )
            .Should()
            .Be(1);

        var systemInsert = async () =>
            await ExecuteNonQueryAsync(
                db.SystemRoleConnectionString,
                "INSERT INTO ordering.future_orders (label) VALUES ('denied');"
            );
        var systemInsertEx = await systemInsert.Should().ThrowAsync<PostgresException>();
        systemInsertEx.Which.SqlState.Should().Be("42501");

        // Tenant role cannot CREATE objects in the non-public schema.
        var tenantCreate = async () =>
            await ExecuteNonQueryAsync(
                db.TenantRoleConnectionString,
                "CREATE TABLE ordering.unauthorized_table (id INT);"
            );
        var tenantCreateEx = await tenantCreate.Should().ThrowAsync<PostgresException>();
        tenantCreateEx.Which.SqlState.Should().Be("42501");
    }

    [Fact]
    public async Task PgbouncerContainerFixture_CreateAndDropDatabaseAsync_RemovesDatabaseFromPgDatabase()
    {
        var dbName = await pgbouncer.CreateDatabaseAsync();

        var existsBeforeDrop = await ExecuteScalarBoolAsync(
            pgbouncer.BuildAdminConnectionString("postgres"),
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = @name);",
            new Dictionary<string, object?> { ["name"] = dbName }
        );
        existsBeforeDrop.Should().BeTrue();

        var proxyPing = await ExecuteScalarLongAsync(
            pgbouncer.BuildPgBouncerConnectionString(dbName),
            "SELECT 1;"
        );
        proxyPing.Should().Be(1);

        await pgbouncer.DropDatabaseAsync(dbName);

        var existsAfterDrop = await ExecuteScalarBoolAsync(
            pgbouncer.BuildAdminConnectionString("postgres"),
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = @name);",
            new Dictionary<string, object?> { ["name"] = dbName }
        );
        existsAfterDrop.Should().BeFalse();
    }

    [Fact]
    public async Task PgLockWaiter_WaitForAdvisoryLockWaiterAsync_DetectsNegativeAndHighBit64BitKeys()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        long[] keys = [unchecked((long)0xFEDCBA9876543210UL), 0x0000_0005_1234_5678L];

        foreach (var lockKey in keys)
        {
            await using var holderConn = new NpgsqlConnection(db.AdminConnectionString);
            await holderConn.OpenAsync();
            await using var holderTx = await holderConn.BeginTransactionAsync();
            await using (
                var holdCmd = new NpgsqlCommand(
                    "SELECT pg_advisory_xact_lock(@key);",
                    holderConn,
                    holderTx
                )
            )
            {
                holdCmd.Parameters.AddWithValue("key", lockKey);
                await holdCmd.ExecuteScalarAsync();
            }

            var waiterTask = Task.Run(async () =>
            {
                await using var waiterConn = new NpgsqlConnection(db.AdminConnectionString);
                await waiterConn.OpenAsync();
                await using var waiterTx = await waiterConn.BeginTransactionAsync();
                await using var waitCmd = new NpgsqlCommand(
                    "SELECT pg_advisory_xact_lock(@key);",
                    waiterConn,
                    waiterTx
                );
                waitCmd.Parameters.AddWithValue("key", lockKey);
                await waitCmd.ExecuteScalarAsync();
                await waiterTx.RollbackAsync();
            });

            await PgLockWaiter.WaitForAdvisoryLockWaiterAsync(db.AdminConnectionString, lockKey);
            waiterTask.IsCompleted.Should().BeFalse();

            // A different key sharing the same lower 32 bits must not match.
            var sameLow32DifferentHigh32 = lockKey ^ (1L << 32);
            var mismatchAct = () =>
                PgLockWaiter.WaitForAdvisoryLockWaiterAsync(
                    db.AdminConnectionString,
                    sameLow32DifferentHigh32,
                    timeout: TimeSpan.FromMilliseconds(100)
                );
            await mismatchAct.Should().ThrowAsync<TimeoutException>();

            await holderTx.RollbackAsync();
            await waiterTask;
        }
    }

    [Fact]
    public async Task PgLockWaiter_WaitForBlockedBackendAndQueryAsync_DetectsBlockedRowLock()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        await ExecuteNonQueryAsync(
            db.MigratorConnectionString,
            """
            CREATE TABLE pg_lock_waiter_targets (id INT PRIMARY KEY);
            INSERT INTO pg_lock_waiter_targets (id) VALUES (1);
            """
        );

        await using var holderConn = new NpgsqlConnection(db.AdminConnectionString);
        await holderConn.OpenAsync();
        await using var holderTx = await holderConn.BeginTransactionAsync();
        await using (
            var holdCmd = new NpgsqlCommand(
                "SELECT 1 FROM public.pg_lock_waiter_targets WHERE id = 1 FOR UPDATE;",
                holderConn,
                holderTx
            )
        )
        {
            await holdCmd.ExecuteScalarAsync();
        }

        const string waiterQuery =
            "SELECT 1 FROM public.pg_lock_waiter_targets WHERE id = 1 FOR UPDATE;";
        var waiterTask = Task.Run(async () =>
        {
            await using var waiterConn = new NpgsqlConnection(db.AdminConnectionString);
            await waiterConn.OpenAsync();
            await using var waiterTx = await waiterConn.BeginTransactionAsync();
            await using var waitCmd = new NpgsqlCommand(waiterQuery, waiterConn, waiterTx);
            await waitCmd.ExecuteScalarAsync();
            await waiterTx.RollbackAsync();
        });

        await PgLockWaiter.WaitForBlockedBackendAsync(
            db.AdminConnectionString,
            querySubstring: "pg_lock_waiter_targets"
        );
        var blockedQuery = await PgLockWaiter.WaitForBlockedQueryAsync(db.AdminConnectionString);
        blockedQuery.Should().Contain("pg_lock_waiter_targets");
        waiterTask.IsCompleted.Should().BeFalse();

        await holderTx.RollbackAsync();
        await waiterTask;

        var idleAct = () =>
            PgLockWaiter.WaitForBlockedBackendAsync(
                db.AdminConnectionString,
                timeout: TimeSpan.FromMilliseconds(100)
            );
        await idleAct.Should().ThrowAsync<TimeoutException>();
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
}
