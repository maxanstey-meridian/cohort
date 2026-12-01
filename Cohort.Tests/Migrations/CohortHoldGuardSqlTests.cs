using System.Text.Json;
using Cohort.Domain;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Migrations;

[Collection(PostgresCollection.Name)]
public sealed class CohortHoldGuardSqlTests(PostgresContainerFixture fixture)
{
    private static readonly Guid _singleKeyEntityId = Guid.Parse(
        "77000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _compositeKeyEntityId = Guid.Parse(
        "77000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _partitionedEntityId = Guid.Parse(
        "77000000-0000-0000-0000-000000000003"
    );

    [Fact]
    public void ConfigureCohortTables_maps_all_four_tables_columns_and_default_schema()
    {
        var modelBuilder = new ModelBuilder();

        var returned = modelBuilder.ConfigureCohortTables();

        returned.Should().BeSameAs(modelBuilder);
        modelBuilder
            .Model.FindAnnotation(CohortTableSchema.SchemaAnnotationKey)
            ?.Value.Should()
            .Be("public");

        var entityTypes = modelBuilder.Model.GetEntityTypes().ToList();
        entityTypes
            .Select(e => e.GetTableName())
            .Should()
            .BeEquivalentTo(
                "retention_holds",
                "retention_runs",
                "retention_run_entity_summaries",
                "retention_run_rows"
            );
        entityTypes.Select(e => e.GetSchema()).Should().OnlyContain(s => s == "public");

        foreach (var expected in CohortTableSchema.Tables)
        {
            var entityType = entityTypes.Single(e => e.GetTableName() == expected.Name);
            entityType
                .GetProperties()
                .Select(p => p.GetColumnName())
                .Should()
                .BeEquivalentTo(expected.Columns);
        }

        var holdsEntity = entityTypes.Single(e =>
            e.GetTableName() == CohortTableSchema.RetentionHoldsTable
        );
        var activeHoldIndex = holdsEntity
            .GetIndexes()
            .Single(i => i.GetDatabaseName() == CohortTableSchema.RetentionHoldsActiveIndexName);
        activeHoldIndex
            .Properties.Select(p => p.GetColumnName())
            .Should()
            .Equal("entity_id", "record_key");
        activeHoldIndex.GetFilter().Should().Be("removed_at IS NULL");
    }

    [Fact]
    public void ConfigureCohortTables_maps_custom_schema_and_rejects_invalid_arguments()
    {
        var modelBuilder = new ModelBuilder();

        modelBuilder.ConfigureCohortTables("cohort_custom").Should().BeSameAs(modelBuilder);

        modelBuilder
            .Model.FindAnnotation(CohortTableSchema.SchemaAnnotationKey)
            ?.Value.Should()
            .Be("cohort_custom");
        modelBuilder
            .Model.GetEntityTypes()
            .Select(e => e.GetSchema())
            .Should()
            .OnlyContain(s => s == "cohort_custom");

        ModelBuilder nullBuilder = null!;
        var nullAct = () => nullBuilder.ConfigureCohortTables();
        nullAct.Should().Throw<ArgumentNullException>();

        var whitespaceAct = () => new ModelBuilder().ConfigureCohortTables("   ");
        whitespaceAct.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void RetentionEntityIds_Of_parses_valid_guid_and_rejects_invalid_attributes()
    {
        RetentionEntityIds.Of<ValidEntity>().Should().Be(_singleKeyEntityId);

        var missingAct = () => RetentionEntityIds.Of<MissingIdEntity>();
        missingAct.Should().Throw<InvalidOperationException>().WithMessage("*MissingIdEntity*");

        var blankAct = () => RetentionEntityIds.Of<BlankIdEntity>();
        blankAct.Should().Throw<InvalidOperationException>().WithMessage("*BlankIdEntity*");

        var malformedAct = () => RetentionEntityIds.Of<MalformedIdEntity>();
        malformedAct.Should().Throw<InvalidOperationException>().WithMessage("*MalformedIdEntity*");

        var emptyGuidAct = () => RetentionEntityIds.Of<EmptyGuidEntity>();
        emptyGuidAct.Should().Throw<InvalidOperationException>().WithMessage("*EmptyGuidEntity*");
    }

    [Fact]
    public void MigrationBuilder_extensions_reject_invalid_arguments()
    {
        MigrationBuilder nullBuilder = null!;
        var nullCreate = () => nullBuilder.CreateCohortHoldGuard();
        nullCreate.Should().Throw<ArgumentNullException>();

        var blankCohortSchemaCreate = () =>
            new MigrationBuilder(
                CohortMigrationTestHelper.NpgsqlProviderName
            ).CreateCohortHoldGuard("  ");
        blankCohortSchemaCreate.Should().Throw<ArgumentException>();

        var nullGuard = () => nullBuilder.GuardHeldRows("items", _singleKeyEntityId);
        nullGuard.Should().Throw<ArgumentNullException>();

        var blankTable = () =>
            new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName).GuardHeldRows(
                " ",
                _singleKeyEntityId
            );
        blankTable.Should().Throw<ArgumentException>();

        var emptyId = () =>
            new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName).GuardHeldRows(
                "items",
                Guid.Empty
            );
        emptyId.Should().Throw<ArgumentException>();

        var blankSchema = () =>
            new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName).GuardHeldRows(
                "items",
                _singleKeyEntityId,
                schema: " "
            );
        blankSchema.Should().Throw<ArgumentException>();

        var blankCohortSchemaGuard = () =>
            new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName).GuardHeldRows(
                "items",
                _singleKeyEntityId,
                cohortSchema: " "
            );
        blankCohortSchemaGuard.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task Cohort_key_text_encodes_single_and_composite_keys_without_collisions_or_session_drift()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard().Should().BeSameAs(migrationBuilder);
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );

        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync();

        var singleKey = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_text(public.cohort_key_value(42));"
        );
        singleKey.Should().Be("42");

        var compositeA = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_text(public.cohort_key_value('a|b'::text), public.cohort_key_value('2'::text));"
        );
        var compositeB = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_text(public.cohort_key_value('a'::text), public.cohort_key_value('b|2'::text));"
        );
        compositeA.Should().NotBeNullOrEmpty();
        compositeB.Should().NotBeNullOrEmpty();
        compositeA.Should().NotBe(compositeB);

        var emptyKey = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_text(VARIADIC ARRAY[]::text[]);"
        );
        emptyKey.Should().BeNull();

        await ExecuteNonQueryAsync(
            connection,
            "SET TimeZone = 'America/New_York'; SET DateStyle = 'US, MDY';"
        );
        var nyTimestamp = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_value('2026-06-15T12:30:00+00:00'::timestamptz);"
        );
        await ExecuteNonQueryAsync(
            connection,
            "SET TimeZone = 'Asia/Tokyo'; SET DateStyle = 'German, DMY';"
        );
        var tokyoTimestamp = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_value('2026-06-15T12:30:00+00:00'::timestamptz);"
        );
        nyTimestamp.Should().Be(tokyoTimestamp);
    }

    [Fact]
    public async Task GuardHeldRows_blocks_delete_and_truncate_with_CH001_and_allows_unheld_expired_and_removed()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        var options = new DbContextOptionsBuilder<GuardTestDbContext>()
            .UseNpgsql(database.AdminConnectionString)
            .Options;
        await using (var context = new GuardTestDbContext(options))
        {
            await context.Database.EnsureCreatedAsync();
            context.SingleKeyItems.AddRange(
                new SingleKeyItem { Id = 1 },
                new SingleKeyItem { Id = 2 },
                new SingleKeyItem { Id = 3 },
                new SingleKeyItem { Id = 4 }
            );
            context.CompositeKeyItems.AddRange(
                new CompositeKeyItem { PartA = "a|b", PartB = "2" },
                new CompositeKeyItem { PartA = "a", PartB = "b|2" }
            );
            await context.SaveChangesAsync();
        }

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        migrationBuilder.GuardHeldRows("single_key_items", _singleKeyEntityId);
        migrationBuilder.GuardHeldRows("composite_key_items", _compositeKeyEntityId);
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );

        // Idempotent re-application after disabling a trigger restores active enforcement.
        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync();
        await ExecuteNonQueryAsync(
            connection,
            $"""ALTER TABLE public.single_key_items DISABLE TRIGGER "{CohortHoldGuardSql.DeleteTriggerName(_singleKeyEntityId)}";"""
        );
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );

        await InsertHoldAsync(
            connection,
            "public",
            _singleKeyEntityId,
            "1",
            expiresAtSql: "NULL",
            removedAtSql: "NULL"
        );
        await InsertHoldAsync(
            connection,
            "public",
            _singleKeyEntityId,
            "3",
            expiresAtSql: "clock_timestamp() - interval '1 minute'",
            removedAtSql: "NULL"
        );
        await InsertHoldAsync(
            connection,
            "public",
            _singleKeyEntityId,
            "4",
            expiresAtSql: "NULL",
            removedAtSql: "clock_timestamp() - interval '1 minute'"
        );

        var compositeKeyA = await ExecuteScalarStringAsync(
            connection,
            "SELECT public.cohort_key_text(public.cohort_key_value('a|b'::text), public.cohort_key_value('2'::text));"
        );
        await InsertHoldAsync(
            connection,
            "public",
            _compositeKeyEntityId,
            compositeKeyA!,
            expiresAtSql: "NULL",
            removedAtSql: "NULL"
        );

        // Held row DELETE is blocked with CH001.
        var deleteHeld = async () =>
            await ExecuteNonQueryAsync(
                connection,
                """DELETE FROM public.single_key_items WHERE "Id" = 1;"""
            );
        var deleteEx = await deleteHeld.Should().ThrowAsync<PostgresException>();
        deleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        // TRUNCATE on table with active hold is blocked with CH001.
        var truncateHeld = async () =>
            await ExecuteNonQueryAsync(connection, "TRUNCATE TABLE public.single_key_items;");
        var truncateEx = await truncateHeld.Should().ThrowAsync<PostgresException>();
        truncateEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        // Unheld, expired-hold, and removed-hold rows delete cleanly.
        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.single_key_items WHERE "Id" = 2;"""
        );
        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.single_key_items WHERE "Id" = 3;"""
        );
        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.single_key_items WHERE "Id" = 4;"""
        );

        // Composite key hold blocks only ("a|b", "2") and allows ("a", "b|2").
        var deleteHeldComposite = async () =>
            await ExecuteNonQueryAsync(
                connection,
                """DELETE FROM public.composite_key_items WHERE "PartA" = 'a|b' AND "PartB" = '2';"""
            );
        var compositeEx = await deleteHeldComposite.Should().ThrowAsync<PostgresException>();
        compositeEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.composite_key_items WHERE "PartA" = 'a' AND "PartB" = 'b|2';"""
        );

        // Removing the remaining hold releases TRUNCATE.
        await ExecuteNonQueryAsync(
            connection,
            "UPDATE public.retention_holds SET removed_at = clock_timestamp() WHERE entity_id = @entityId;",
            ("entityId", _singleKeyEntityId)
        );
        await ExecuteNonQueryAsync(connection, "TRUNCATE TABLE public.single_key_items;");
    }

    [Fact]
    public async Task GuardHeldRows_works_across_custom_cohort_and_table_schemas()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync();
        await ExecuteNonQueryAsync(
            connection,
            "CREATE SCHEMA cohort_custom; CREATE SCHEMA app_custom;"
        );

        var options = new DbContextOptionsBuilder<CustomSchemaDbContext>()
            .UseNpgsql(database.AdminConnectionString)
            .Options;
        await using (var context = new CustomSchemaDbContext(options))
        {
            await context.Database.EnsureCreatedAsync();
            context.Items.Add(new SingleKeyItem { Id = 10 });
            await context.SaveChangesAsync();
        }

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard(cohortSchema: "cohort_custom");
        migrationBuilder.GuardHeldRows(
            "custom_items",
            _singleKeyEntityId,
            schema: "app_custom",
            cohortSchema: "cohort_custom"
        );
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );

        await InsertHoldAsync(
            connection,
            "cohort_custom",
            _singleKeyEntityId,
            "10",
            expiresAtSql: "NULL",
            removedAtSql: "NULL"
        );

        var deleteHeld = async () =>
            await ExecuteNonQueryAsync(
                connection,
                """DELETE FROM app_custom.custom_items WHERE "Id" = 10;"""
            );
        var ex = await deleteHeld.Should().ThrowAsync<PostgresException>();
        ex.Which.SqlState.Should().Be(HoldGuard.SqlState);
    }

    [Fact]
    public async Task GuardHeldRows_attaches_recursively_to_subpartitioned_hierarchy_and_enforces_CH001()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        var options = new DbContextOptionsBuilder<GuardTestDbContext>()
            .UseNpgsql(database.AdminConnectionString)
            .Options;
        await using (var context = new GuardTestDbContext(options))
        {
            await context.Database.EnsureCreatedAsync();
        }

        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync();

        await ExecuteNonQueryAsync(
            connection,
            """
            CREATE TABLE public.subpart_events (
                "Id" integer NOT NULL,
                "Region" text NOT NULL,
                "CreatedAt" timestamptz NOT NULL,
                PRIMARY KEY ("Id", "Region", "CreatedAt")
            ) PARTITION BY RANGE ("CreatedAt");

            CREATE TABLE public.subpart_events_2026 PARTITION OF public.subpart_events
                FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z')
                PARTITION BY LIST ("Region");

            CREATE TABLE public.subpart_events_2026_eu PARTITION OF public.subpart_events_2026
                FOR VALUES IN ('eu');

            CREATE TABLE public.subpart_events_2026_us PARTITION OF public.subpart_events_2026
                FOR VALUES IN ('us');

            CREATE TABLE public.subpart_events_2027 PARTITION OF public.subpart_events
                FOR VALUES FROM ('2027-01-01T00:00:00Z') TO ('2028-01-01T00:00:00Z');
            """
        );

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        migrationBuilder.GuardHeldRows("subpart_events", _partitionedEntityId);
        await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations
        );

        // Delete triggers are active on both partitioned parent and intermediate sub-partition (relkind = 'p').
        var parentDeleteTriggerCount = await ExecuteScalarLongAsync(
            connection,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_trigger t
            JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname IN ('subpart_events', 'subpart_events_2026')
              AND t.tgname = '{CohortHoldGuardSql.DeleteTriggerName(_partitionedEntityId)}'
              AND NOT t.tgisinternal
              AND t.tgenabled <> 'D';
            """
        );
        parentDeleteTriggerCount.Should().Be(2);

        // Truncate triggers are not attached to relkind = 'p' partitioned parents.
        var parentTruncateTriggerCount = await ExecuteScalarLongAsync(
            connection,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_trigger t
            JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname IN ('subpart_events', 'subpart_events_2026')
              AND t.tgname = '{CohortHoldGuardSql.TruncateTriggerName(_partitionedEntityId)}'
              AND NOT t.tgisinternal;
            """
        );
        parentTruncateTriggerCount.Should().Be(0);

        // Both delete and truncate triggers are active on all 3 leaf partitions (relkind = 'r').
        var leafTriggerCount = await ExecuteScalarLongAsync(
            connection,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_trigger t
            JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname IN (
                  'subpart_events_2026_eu',
                  'subpart_events_2026_us',
                  'subpart_events_2027'
              )
              AND t.tgname IN (
                  '{CohortHoldGuardSql.DeleteTriggerName(_partitionedEntityId)}',
                  '{CohortHoldGuardSql.TruncateTriggerName(_partitionedEntityId)}'
              )
              AND t.tgenabled <> 'D';
            """
        );
        leafTriggerCount.Should().Be(6);

        await ExecuteNonQueryAsync(
            connection,
            """
            INSERT INTO public.subpart_events ("Id", "Region", "CreatedAt") VALUES
                (1, 'eu', '2026-06-01T00:00:00Z'),
                (2, 'eu', '2026-06-02T00:00:00Z'),
                (3, 'us', '2026-06-03T00:00:00Z'),
                (4, 'us', '2026-06-04T00:00:00Z'),
                (5, 'eu', '2026-06-05T00:00:00Z');
            """
        );

        var euHeldKey = await ExecuteScalarStringAsync(
            connection,
            """
            SELECT public.cohort_key_text(
                public.cohort_key_value(1),
                public.cohort_key_value('eu'::text),
                public.cohort_key_value('2026-06-01T00:00:00Z'::timestamptz)
            );
            """
        );
        var usHeldKey = await ExecuteScalarStringAsync(
            connection,
            """
            SELECT public.cohort_key_text(
                public.cohort_key_value(3),
                public.cohort_key_value('us'::text),
                public.cohort_key_value('2026-06-03T00:00:00Z'::timestamptz)
            );
            """
        );

        await InsertHoldAsync(
            connection,
            "public",
            _partitionedEntityId,
            euHeldKey!,
            expiresAtSql: "NULL",
            removedAtSql: "NULL"
        );
        await InsertHoldAsync(
            connection,
            "public",
            _partitionedEntityId,
            usHeldKey!,
            expiresAtSql: "NULL",
            removedAtSql: "NULL"
        );

        // DELETE via parent, intermediate sub-partition, and direct leaf all block with CH001 for held rows.
        var deleteParentEx = await FluentActions
            .Awaiting(() =>
                ExecuteNonQueryAsync(
                    connection,
                    """DELETE FROM public.subpart_events WHERE "Id" = 1;"""
                )
            )
            .Should()
            .ThrowAsync<PostgresException>();
        deleteParentEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        var deleteIntermediateEx = await FluentActions
            .Awaiting(() =>
                ExecuteNonQueryAsync(
                    connection,
                    """DELETE FROM public.subpart_events_2026 WHERE "Id" = 1;"""
                )
            )
            .Should()
            .ThrowAsync<PostgresException>();
        deleteIntermediateEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        var deleteLeafEx = await FluentActions
            .Awaiting(() =>
                ExecuteNonQueryAsync(
                    connection,
                    """DELETE FROM public.subpart_events_2026_us WHERE "Id" = 3;"""
                )
            )
            .Should()
            .ThrowAsync<PostgresException>();
        deleteLeafEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        // TRUNCATE via parent and direct leaf both block with CH001 while holds are active.
        var truncateParentEx = await FluentActions
            .Awaiting(() =>
                ExecuteNonQueryAsync(connection, "TRUNCATE TABLE public.subpart_events;")
            )
            .Should()
            .ThrowAsync<PostgresException>();
        truncateParentEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        var truncateLeafEx = await FluentActions
            .Awaiting(() =>
                ExecuteNonQueryAsync(connection, "TRUNCATE TABLE public.subpart_events_2026_eu;")
            )
            .Should()
            .ThrowAsync<PostgresException>();
        truncateLeafEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        // Unheld rows delete cleanly via parent, intermediate sub-partition, and direct leaf.
        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.subpart_events WHERE "Id" = 2;"""
        );
        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.subpart_events_2026 WHERE "Id" = 5;"""
        );
        await ExecuteNonQueryAsync(
            connection,
            """DELETE FROM public.subpart_events_2026_us WHERE "Id" = 4;"""
        );

        // Removing holds allows parent TRUNCATE.
        await ExecuteNonQueryAsync(
            connection,
            "UPDATE public.retention_holds SET removed_at = clock_timestamp() WHERE entity_id = @entityId;",
            ("entityId", _partitionedEntityId)
        );
        await ExecuteNonQueryAsync(connection, "TRUNCATE TABLE public.subpart_events;");
    }

    [Fact]
    public async Task GuardHeldRows_throws_undefined_table_when_target_table_does_not_exist()
    {
        await using var database = await fixture.CreateDatabaseAsync();

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        migrationBuilder.GuardHeldRows("nonexistent_guard_target", _singleKeyEntityId);

        var ex = await FluentActions
            .Awaiting(() =>
                CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
                    database,
                    migrationBuilder.Operations
                )
            )
            .Should()
            .ThrowAsync<PostgresException>();
        ex.Which.SqlState.Should().Be(PostgresErrorCodes.UndefinedTable);
    }

    [Fact]
    public async Task ConfigureCohortTables_creates_active_hold_partial_index_in_default_and_custom_schemas_and_postgres_uses_it()
    {
        await using var defaultDatabase = await fixture.CreateDatabaseAsync();

        var defaultOptions = new DbContextOptionsBuilder<GuardTestDbContext>()
            .UseNpgsql(defaultDatabase.AdminConnectionString)
            .Options;
        await using (var context = new GuardTestDbContext(defaultOptions))
        {
            await context.Database.EnsureCreatedAsync();
        }

        await using (var connection = new NpgsqlConnection(defaultDatabase.AdminConnectionString))
        {
            await connection.OpenAsync();

            var defaultIndexDef = await ExecuteScalarStringAsync(
                connection,
                """
                SELECT indexdef
                FROM pg_catalog.pg_indexes
                WHERE schemaname = @schema
                  AND tablename = @table
                  AND indexname = @indexName;
                """,
                ("schema", CohortTableSchema.DefaultSchema),
                ("table", CohortTableSchema.RetentionHoldsTable),
                ("indexName", CohortTableSchema.RetentionHoldsActiveIndexName)
            );
            defaultIndexDef.Should().NotBeNullOrWhiteSpace();
            defaultIndexDef.Should().Contain("(entity_id, record_key)");
            defaultIndexDef.Should().Contain("WHERE (removed_at IS NULL)");

            await InsertHoldAsync(
                connection,
                CohortTableSchema.DefaultSchema,
                _singleKeyEntityId,
                "42",
                expiresAtSql: "NULL",
                removedAtSql: "NULL"
            );
            await InsertHoldAsync(
                connection,
                CohortTableSchema.DefaultSchema,
                _singleKeyEntityId,
                "43",
                expiresAtSql: "NULL",
                removedAtSql: "clock_timestamp() - interval '1 minute'"
            );
            await InsertHoldAsync(
                connection,
                CohortTableSchema.DefaultSchema,
                _singleKeyEntityId,
                "44",
                expiresAtSql: "NULL",
                removedAtSql: "clock_timestamp() - interval '2 minutes'"
            );

            await ExecuteNonQueryAsync(connection, "SET enable_seqscan = off;");

            var explainJson = await ExecuteScalarStringAsync(
                connection,
                """
                EXPLAIN (FORMAT JSON)
                SELECT hold_id
                FROM public.retention_holds
                WHERE entity_id = @entityId
                  AND record_key = @recordKey
                  AND removed_at IS NULL;
                """,
                ("entityId", _singleKeyEntityId),
                ("recordKey", "42")
            );
            explainJson.Should().NotBeNullOrWhiteSpace();

            using var document = JsonDocument.Parse(explainJson!);
            var rootPlan = document.RootElement[0].GetProperty("Plan");
            var matchedNodeType = FindActiveHoldIndexNodeType(
                rootPlan,
                CohortTableSchema.RetentionHoldsActiveIndexName
            );
            matchedNodeType.Should().BeOneOf("Index Scan", "Index Only Scan", "Bitmap Index Scan");
        }

        await using var customDatabase = await fixture.CreateDatabaseAsync();

        await using (var connection = new NpgsqlConnection(customDatabase.AdminConnectionString))
        {
            await connection.OpenAsync();
            await ExecuteNonQueryAsync(
                connection,
                "CREATE SCHEMA cohort_custom; CREATE SCHEMA app_custom;"
            );

            var customOptions = new DbContextOptionsBuilder<CustomSchemaDbContext>()
                .UseNpgsql(customDatabase.AdminConnectionString)
                .Options;
            await using (var context = new CustomSchemaDbContext(customOptions))
            {
                await context.Database.EnsureCreatedAsync();
            }

            var customIndexDef = await ExecuteScalarStringAsync(
                connection,
                """
                SELECT indexdef
                FROM pg_catalog.pg_indexes
                WHERE schemaname = @schema
                  AND tablename = @table
                  AND indexname = @indexName;
                """,
                ("schema", "cohort_custom"),
                ("table", CohortTableSchema.RetentionHoldsTable),
                ("indexName", CohortTableSchema.RetentionHoldsActiveIndexName)
            );
            customIndexDef.Should().NotBeNullOrWhiteSpace();
            customIndexDef.Should().Contain("(entity_id, record_key)");
            customIndexDef.Should().Contain("WHERE (removed_at IS NULL)");
        }
    }

    private static string? FindActiveHoldIndexNodeType(JsonElement planNode, string indexName)
    {
        if (
            planNode.TryGetProperty("Index Name", out var indexNameElement)
            && string.Equals(indexNameElement.GetString(), indexName, StringComparison.Ordinal)
            && planNode.TryGetProperty("Node Type", out var nodeTypeElement)
        )
        {
            return nodeTypeElement.GetString();
        }

        if (planNode.TryGetProperty("Plans", out var childPlans))
        {
            foreach (var child in childPlans.EnumerateArray())
            {
                var matched = FindActiveHoldIndexNodeType(child, indexName);
                if (matched is not null)
                {
                    return matched;
                }
            }
        }

        return null;
    }

    private static async Task InsertHoldAsync(
        NpgsqlConnection connection,
        string cohortSchema,
        Guid entityId,
        string recordKey,
        string expiresAtSql,
        string removedAtSql
    )
    {
        await ExecuteNonQueryAsync(
            connection,
            $"""
            INSERT INTO "{cohortSchema}".retention_holds (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
            VALUES (@holdId, @entityId, @recordKey, NULL, 'test hold', clock_timestamp(), {expiresAtSql}, {removedAtSql});
            """,
            ("holdId", Guid.NewGuid()),
            ("entityId", entityId),
            ("recordKey", recordKey)
        );
    }

    private static async Task ExecuteNonQueryAsync(
        NpgsqlConnection connection,
        string sql,
        params (string Name, object Value)[] parameters
    )
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        await command.ExecuteNonQueryAsync();
    }

    private static async Task<string?> ExecuteScalarStringAsync(
        NpgsqlConnection connection,
        string sql,
        params (string Name, object Value)[] parameters
    )
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        var result = await command.ExecuteScalarAsync();
        return result is DBNull or null
            ? null
            : Convert.ToString(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<long> ExecuteScalarLongAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(
            await command.ExecuteScalarAsync(),
            System.Globalization.CultureInfo.InvariantCulture
        );
    }

    [RetentionEntityId("77000000-0000-0000-0000-000000000001")]
    private sealed class ValidEntity;

    private sealed class MissingIdEntity;

    [RetentionEntityId("   ")]
    private sealed class BlankIdEntity;

    [RetentionEntityId("not-a-guid")]
    private sealed class MalformedIdEntity;

    [RetentionEntityId("00000000-0000-0000-0000-000000000000")]
    private sealed class EmptyGuidEntity;

    private sealed class SingleKeyItem
    {
        public int Id { get; set; }
    }

    private sealed class CompositeKeyItem
    {
        public string PartA { get; set; } = string.Empty;

        public string PartB { get; set; } = string.Empty;
    }

    private sealed class GuardTestDbContext(DbContextOptions<GuardTestDbContext> options)
        : DbContext(options)
    {
        public DbSet<SingleKeyItem> SingleKeyItems => Set<SingleKeyItem>();

        public DbSet<CompositeKeyItem> CompositeKeyItems => Set<CompositeKeyItem>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SingleKeyItem>(entity =>
            {
                entity.ToTable("single_key_items");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.Entity<CompositeKeyItem>(entity =>
            {
                entity.ToTable("composite_key_items");
                entity.HasKey(e => new { e.PartA, e.PartB });
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class CustomSchemaDbContext(DbContextOptions<CustomSchemaDbContext> options)
        : DbContext(options)
    {
        public DbSet<SingleKeyItem> Items => Set<SingleKeyItem>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SingleKeyItem>(entity =>
            {
                entity.ToTable("custom_items", "app_custom");
                entity.HasKey(e => e.Id);
            });
            modelBuilder.ConfigureCohortTables("cohort_custom");
        }
    }
}
