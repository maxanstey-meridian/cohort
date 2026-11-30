using System.Data;
using System.Data.Common;
using System.Text.RegularExpressions;
using System.Transactions;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;
using CohortConnectionLease = Cohort.Infrastructure.Postgres.CohortConnectionLease;

namespace Cohort.Tests.Modules.Registry;

[Collection(PostgresCollection.Name)]
public sealed class CohortReadinessTests(PostgresContainerFixture fixture)
{
    private const string UnreachableConnectionString =
        "Host=127.0.0.1;Port=1;Database=cohort_unreachable;Username=probe;Password=probe;Timeout=1";

    private static readonly Guid _entityIdA = Guid.Parse("a1000000-0000-0000-0000-000000000001");
    private static readonly Guid _partitionedEntityId = Guid.Parse(
        "a1000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _tphBaseReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _tphSubReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _tptBaseReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _tptSubReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000004"
    );
    private static readonly Guid _tpcBaseReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000005"
    );
    private static readonly Guid _splitReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000006"
    );
    private static readonly Guid _subPartitionedReadinessId = Guid.Parse(
        "e1000000-0000-0000-0000-000000000007"
    );
    private static readonly Guid _rlsReadinessEntityId = Guid.Parse(
        "e2000000-0000-0000-0000-000000000001"
    );

    [Fact]
    public async Task PreSql_provider_refusal_throws_without_opening_connection()
    {
        var scope = new RecordingExecutionScope();
        var probeOptions = new DbContextOptionsBuilder<OtherProviderContext>()
            .UseOtherProviderProbe()
            .Options;

        var readiness = new PostgresCohortReadiness(
            new OptionsOnlyDbContextAccessor(probeOptions),
            BuildOptions(o => o.SingleTenant()),
            scope
        );

        var act = () => readiness.EnsureReadyAsync();
        var ex = (await act.Should().ThrowAsync<CohortReadinessException>()).Which;

        ex.Errors.Should()
            .Contain(e => Regex.IsMatch(e, "sqlite|npgsql|provider", RegexOptions.IgnoreCase));
        scope.Contexts.Should().BeEmpty();
    }

    [Fact]
    public async Task PreSql_options_refusals_throw_without_opening_connection()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainHostContext>(
            UnreachableConnectionString,
            interceptor
        );

        var readiness = CreateReadiness(
            context,
            o =>
                o.SingleTenant()
                    .BatchSize(0)
                    .LockTimeout(TimeSpan.FromMilliseconds(-1))
                    .Schedule("  ")
                    .TimeZone("Not/A_Real_Zone")
                    .Anonymise("   "),
            scope
        );

        var act = () => readiness.EnsureReadyAsync();
        var ex = (await act.Should().ThrowAsync<CohortReadinessException>()).Which;

        ex.Errors.Should().Contain(e => Regex.IsMatch(e, "batch.?size", RegexOptions.IgnoreCase));
        ex.Errors.Should().Contain(e => Regex.IsMatch(e, "lock.?timeout", RegexOptions.IgnoreCase));
        ex.Errors.Should().Contain(e => Regex.IsMatch(e, "schedule", RegexOptions.IgnoreCase));
        ex.Errors.Should().Contain(e => Regex.IsMatch(e, "time.?zone", RegexOptions.IgnoreCase));
        ex.Errors.Should().Contain(e => Regex.IsMatch(e, "anonymis", RegexOptions.IgnoreCase));
        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();

        var unconfiguredReadiness = CreateReadiness(context, _ => { }, scope);
        var unconfiguredEx = (
            await unconfiguredReadiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;
        unconfiguredEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "tenanc|unconfigured", RegexOptions.IgnoreCase));

        var blankMultiTenantReadiness = CreateReadiness(context, o => o.MultiTenant("   "), scope);
        var blankTenantEx = (
            await blankMultiTenantReadiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;
        blankTenantEx
            .Errors.Should()
            .Contain(e =>
                Regex.IsMatch(e, "multi.?tenant|tenant.?property", RegexOptions.IgnoreCase)
            );
        interceptor.OpeningCount.Should().Be(0);
    }

    [Fact]
    public async Task PreSql_model_refusals_collect_all_errors_without_opening_connection()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<InvalidModelContext>(
            UnreachableConnectionString,
            interceptor
        );

        var readiness = CreateReadiness(context, o => o.MultiTenant("TenantId"), scope);

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e => e.Contains("ConfigureCohortTables", StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(ConflictingEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(EmptySubjectEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(NonRetainedSubjectEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(NullLiteralAnonymiseEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(InvalidFactoryEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(MissingIdEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(MalformedIdEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(EmptyGuidIdEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(_entityIdA.ToString("D"), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(KeylessEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(BadAnchorEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(MissingAnchorEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains(nameof(MissingTenantEntity), StringComparison.Ordinal));
        ex.Errors.Should()
            .Contain(e => e.Contains("ambiguous_shared_tbl", StringComparison.Ordinal));

        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();
    }

    [Fact]
    public async Task PreSql_altered_or_missing_cohort_tables_in_model_refuses_without_opening_connection()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<AlteredCohortTablesModelContext>(
            UnreachableConnectionString,
            interceptor
        );

        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains(CohortTableSchema.RetentionRunRowsTable, StringComparison.Ordinal)
                && e.Contains("missing", StringComparison.OrdinalIgnoreCase)
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(CohortTableSchema.RetentionHoldsTable, StringComparison.Ordinal)
                && e.Contains("reason", StringComparison.Ordinal)
            );

        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();
    }

    [Fact]
    public void EfRetentionRegistry_classifies_plain_owned_converter_and_inheritance_mappings()
    {
        var options = BuildOptions(o => o.MultiTenant("TenantId"));
        using var context = CreateContext<MappingClassificationContext>(
            UnreachableConnectionString
        );

        var registry = EfRetentionRegistry.Build(context.Model, options);

        registry.CohortSchema.Should().Be("cohort_meta");

        registry.TryGetByEntityId(_entityIdA, out var plain).Should().BeTrue();
        plain!.MappingKind.Should().Be(EntityMappingKind.Plain);
        plain.TableName.Should().Be("plain_with_owned_and_converter");
        plain.Schema.Should().Be("public");
        plain.PrimaryKeyColumns.Should().ContainSingle();
        plain.PrimaryKeyColumns[0].ValueConverter.Should().NotBeNull();
        plain.AnchorColumn.ColumnName.Should().Be("CreatedOn");
        plain.TenantColumn.Should().NotBeNull();
        plain.TenantColumn!.ColumnName.Should().Be("OrgId");
        plain.IsTenantless.Should().BeFalse();

        registry
            .Entities.Single(e => e.EntityType == typeof(TenantlessDateOnlyEntity))
            .Should()
            .Match<RetainedEntityMetadata>(m =>
                m.MappingKind == EntityMappingKind.Plain && m.IsTenantless && m.TenantColumn == null
            );

        registry
            .Entities.Single(e => e.EntityType == typeof(TphBaseEntity))
            .MappingKind.Should()
            .Be(EntityMappingKind.Tph);

        registry
            .Entities.Single(e => e.EntityType == typeof(TptBaseEntity))
            .MappingKind.Should()
            .Be(EntityMappingKind.Tpt);

        var tpcBase = registry.Entities.Single(e => e.EntityType == typeof(TpcAbstractBaseEntity));
        tpcBase.MappingKind.Should().Be(EntityMappingKind.Tpc);
        tpcBase.TableName.Should().BeNull();
        tpcBase.Schema.Should().BeNull();

        registry
            .Entities.Single(e => e.EntityType == typeof(SplitPrincipalEntity))
            .MappingKind.Should()
            .Be(EntityMappingKind.Plain);

        registry.TryGetByEntityId(Guid.NewGuid(), out _).Should().BeFalse();
    }

    [Fact]
    public async Task Renamed_cohort_column_refuses_inside_readiness_scope()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using (var admin = new NpgsqlConnection(database.AdminConnectionString))
        {
            await admin.OpenAsync();
            await using var rename = new NpgsqlCommand(
                "ALTER TABLE public.retention_holds RENAME COLUMN reason TO reason_renamed;",
                admin
            );
            await rename.ExecuteNonQueryAsync();
        }

        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should().Contain(e => e.Contains("reason", StringComparison.Ordinal));
        ex.Errors.Should().Contain(e => Regex.IsMatch(e, "column", RegexOptions.IgnoreCase));
        scope
            .Contexts.Should()
            .Contain(new RetentionExecutionContext.System(RetentionSystemWork.Readiness));
    }

    [Fact]
    public async Task Happy_path_auto_installs_hold_guards_on_plain_and_partitioned_tables_and_caches_plain_per_scope()
    {
        // Part 1: Plain-only context auto-installs guards, caches per scope, and re-enables
        // disabled triggers.
        await using (var plainDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<PlainHostContext>(plainDb.MigratorConnectionString);

            var plainScope = new RecordingExecutionScope();
            await using var plainContext = CreateContext<PlainHostContext>(
                plainDb.MigratorConnectionString
            );
            var plainReadiness = CreateReadiness(plainContext, o => o.SingleTenant(), plainScope);

            var firstRegistry = await plainReadiness.EnsureReadyAsync();
            var secondRegistry = await plainReadiness.EnsureReadyAsync();

            secondRegistry.Should().BeSameAs(firstRegistry);
            plainScope.Contexts.Should().ContainSingle();

            await using var verifyPlain = new NpgsqlConnection(plainDb.AdminConnectionString);
            await verifyPlain.OpenAsync();
            (await CountActiveGuardTriggersAsync(verifyPlain, "plain_items", _entityIdA))
                .Should()
                .Be(2);

            await using (
                var disable = new NpgsqlCommand(
                    $"""ALTER TABLE public.plain_items DISABLE TRIGGER "{CohortHoldGuardSql.DeleteTriggerName(_entityIdA)}";""",
                    verifyPlain
                )
            )
            {
                await disable.ExecuteNonQueryAsync();
            }

            var freshReadiness = CreateReadiness(
                plainContext,
                o => o.SingleTenant(),
                new RecordingExecutionScope()
            );
            await freshReadiness.EnsureReadyAsync();

            (await CountActiveGuardTriggersAsync(verifyPlain, "plain_items", _entityIdA))
                .Should()
                .Be(2);
        }

        // Part 2: Context with a partitioned table auto-installs delete guard on the relkind = 'p'
        // parent and delete + truncate guards on leaf partitions, bypassing per-scope caching.
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainAndPartitionedContext>(
            database.MigratorConnectionString
        );

        await using (var migrator = new NpgsqlConnection(database.MigratorConnectionString))
        {
            await migrator.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                DROP TABLE public.partitioned_items;
                CREATE TABLE public.partitioned_items (
                    "Id" integer NOT NULL,
                    "CreatedAt" timestamptz NOT NULL,
                    PRIMARY KEY ("Id", "CreatedAt")
                ) PARTITION BY RANGE ("CreatedAt");
                CREATE TABLE public.partitioned_items_2026 PARTITION OF public.partitioned_items
                    FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
                """,
                migrator
            );
            await cmd.ExecuteNonQueryAsync();
        }

        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainAndPartitionedContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        await readiness.EnsureReadyAsync();
        await readiness.EnsureReadyAsync();

        scope.Contexts.Should().HaveCount(2);

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();

        (await CountActiveGuardTriggersAsync(verify, "plain_items", _entityIdA)).Should().Be(2);
        (
            await CountActiveGuardTriggersAsync(
                verify,
                "partitioned_items_2026",
                _partitionedEntityId
            )
        )
            .Should()
            .Be(2);
        (
            await CountActiveTriggerAsync(
                verify,
                "partitioned_items",
                CohortHoldGuardSql.DeleteTriggerName(_partitionedEntityId)
            )
        )
            .Should()
            .Be(1);
        (
            await CountActiveTriggerAsync(
                verify,
                "partitioned_items",
                CohortHoldGuardSql.TruncateTriggerName(_partitionedEntityId)
            )
        )
            .Should()
            .Be(0);

        // Disabling the delete trigger on the partitioned parent is detected and restored on the
        // next call.
        await using (
            var disableParent = new NpgsqlCommand(
                $"""ALTER TABLE public.partitioned_items DISABLE TRIGGER "{CohortHoldGuardSql.DeleteTriggerName(_partitionedEntityId)}";""",
                verify
            )
        )
        {
            await disableParent.ExecuteNonQueryAsync();
        }

        await readiness.EnsureReadyAsync();

        (
            await CountActiveTriggerAsync(
                verify,
                "partitioned_items",
                CohortHoldGuardSql.DeleteTriggerName(_partitionedEntityId)
            )
        )
            .Should()
            .Be(1);
    }

    [Fact]
    public async Task Auto_installs_hold_guards_for_tph_tpt_tpc_table_splitting_and_subpartitioned_tables()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<ComplexMappingsReadinessContext>(
            database.MigratorConnectionString
        );

        await using (var migrator = new NpgsqlConnection(database.MigratorConnectionString))
        {
            await migrator.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                DROP TABLE public.subpart_readiness_items;
                CREATE TABLE public.subpart_readiness_items (
                    "Id" integer NOT NULL,
                    "Region" text NOT NULL,
                    "CreatedAt" timestamptz NOT NULL,
                    PRIMARY KEY ("Id", "Region", "CreatedAt")
                ) PARTITION BY RANGE ("CreatedAt");
                CREATE TABLE public.subpart_readiness_2026 PARTITION OF public.subpart_readiness_items
                    FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z')
                    PARTITION BY LIST ("Region");
                CREATE TABLE public.subpart_readiness_2026_a PARTITION OF public.subpart_readiness_2026
                    FOR VALUES IN ('a');
                CREATE TABLE public.subpart_readiness_2026_b PARTITION OF public.subpart_readiness_2026
                    FOR VALUES IN ('b');
                """,
                migrator
            );
            await cmd.ExecuteNonQueryAsync();
        }

        await using var context = CreateContext<ComplexMappingsReadinessContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant(),
            new RecordingExecutionScope()
        );

        await readiness.EnsureReadyAsync();

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();

        // TPH: both base and subtype triggers on shared table.
        (await CountActiveGuardTriggersAsync(verify, "tph_readiness_items", _tphBaseReadinessId))
            .Should()
            .Be(2);
        (await CountActiveGuardTriggersAsync(verify, "tph_readiness_items", _tphSubReadinessId))
            .Should()
            .Be(2);

        // TPT: base table guarded for both base and subtype; subtype table guarded for subtype.
        (await CountActiveGuardTriggersAsync(verify, "tpt_readiness_base", _tptBaseReadinessId))
            .Should()
            .Be(2);
        (await CountActiveGuardTriggersAsync(verify, "tpt_readiness_base", _tptSubReadinessId))
            .Should()
            .Be(2);
        (await CountActiveGuardTriggersAsync(verify, "tpt_readiness_sub", _tptSubReadinessId))
            .Should()
            .Be(2);

        // TPC: all concrete tables guarded for abstract base entity.
        (await CountActiveGuardTriggersAsync(verify, "tpc_readiness_a", _tpcBaseReadinessId))
            .Should()
            .Be(2);
        (await CountActiveGuardTriggersAsync(verify, "tpc_readiness_b", _tpcBaseReadinessId))
            .Should()
            .Be(2);

        // TableSplitting: shared table guarded.
        (await CountActiveGuardTriggersAsync(verify, "split_readiness_items", _splitReadinessId))
            .Should()
            .Be(2);

        // Sub-partitioned: delete + truncate triggers on leaves; delete trigger only on parent and
        // intermediate sub-partition.
        (
            await CountActiveGuardTriggersAsync(
                verify,
                "subpart_readiness_2026_a",
                _subPartitionedReadinessId
            )
        )
            .Should()
            .Be(2);
        (
            await CountActiveGuardTriggersAsync(
                verify,
                "subpart_readiness_2026_b",
                _subPartitionedReadinessId
            )
        )
            .Should()
            .Be(2);
        (
            await CountActiveTriggerAsync(
                verify,
                "subpart_readiness_items",
                CohortHoldGuardSql.DeleteTriggerName(_subPartitionedReadinessId)
            )
        )
            .Should()
            .Be(1);
        (
            await CountActiveTriggerAsync(
                verify,
                "subpart_readiness_items",
                CohortHoldGuardSql.TruncateTriggerName(_subPartitionedReadinessId)
            )
        )
            .Should()
            .Be(0);
        (
            await CountActiveTriggerAsync(
                verify,
                "subpart_readiness_2026",
                CohortHoldGuardSql.DeleteTriggerName(_subPartitionedReadinessId)
            )
        )
            .Should()
            .Be(1);
        (
            await CountActiveTriggerAsync(
                verify,
                "subpart_readiness_2026",
                CohortHoldGuardSql.TruncateTriggerName(_subPartitionedReadinessId)
            )
        )
            .Should()
            .Be(0);

        // Disabling the delete trigger on the intermediate sub-partition is detected and restored.
        await using (
            var disableIntermediate = new NpgsqlCommand(
                $"""ALTER TABLE public.subpart_readiness_2026 DISABLE TRIGGER "{CohortHoldGuardSql.DeleteTriggerName(_subPartitionedReadinessId)}";""",
                verify
            )
        )
        {
            await disableIntermediate.ExecuteNonQueryAsync();
        }

        await readiness.EnsureReadyAsync();

        (
            await CountActiveTriggerAsync(
                verify,
                "subpart_readiness_2026",
                CohortHoldGuardSql.DeleteTriggerName(_subPartitionedReadinessId)
            )
        )
            .Should()
            .Be(1);

        // Seed a held row and verify DELETE via parent, intermediate sub-partition, and leaf all
        // fail with CH001.
        await using (
            var seedCmd = new NpgsqlCommand(
                """
                INSERT INTO public.subpart_readiness_items ("Id", "Region", "CreatedAt")
                VALUES (7, 'a', '2026-06-15T00:00:00Z');

                INSERT INTO public.retention_holds (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
                VALUES (
                    @holdId,
                    @entityId,
                    public.cohort_key_text(
                        public.cohort_key_value(7),
                        public.cohort_key_value('a'::text),
                        public.cohort_key_value('2026-06-15T00:00:00Z'::timestamptz)
                    ),
                    NULL,
                    'subpart hold',
                    clock_timestamp(),
                    NULL,
                    NULL
                );
                """,
                verify
            )
        )
        {
            seedCmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
            seedCmd.Parameters.AddWithValue("entityId", _subPartitionedReadinessId);
            await seedCmd.ExecuteNonQueryAsync();
        }

        var parentDeleteEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var del = new NpgsqlCommand(
                    """DELETE FROM public.subpart_readiness_items WHERE "Id" = 7;""",
                    verify
                );
                await del.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        parentDeleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        var intermediateDeleteEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var del = new NpgsqlCommand(
                    """DELETE FROM public.subpart_readiness_2026 WHERE "Id" = 7;""",
                    verify
                );
                await del.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        intermediateDeleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        var leafDeleteEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var del = new NpgsqlCommand(
                    """DELETE FROM public.subpart_readiness_2026_a WHERE "Id" = 7;""",
                    verify
                );
                await del.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        leafDeleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        // Dropping a non-Plain physical table (TPC concrete table) causes readiness to fail with
        // its name.
        await using (var dropCmd = new NpgsqlCommand("DROP TABLE public.tpc_readiness_b;", verify))
        {
            await dropCmd.ExecuteNonQueryAsync();
        }

        var missingEx = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;
        missingEx
            .Errors.Should()
            .Contain(e => e.Contains("public.tpc_readiness_b", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Newly_attached_leaf_partition_is_auto_guarded_on_next_EnsureReadyAsync_in_same_scope_and_enforces_CH001()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainAndPartitionedContext>(
            database.MigratorConnectionString
        );

        await using var migrator = new NpgsqlConnection(database.MigratorConnectionString);
        await migrator.OpenAsync();
        await using (
            var setupCmd = new NpgsqlCommand(
                """
                DROP TABLE public.partitioned_items;
                CREATE TABLE public.partitioned_items (
                    "Id" integer NOT NULL,
                    "CreatedAt" timestamptz NOT NULL,
                    PRIMARY KEY ("Id", "CreatedAt")
                ) PARTITION BY RANGE ("CreatedAt");
                CREATE TABLE public.partitioned_items_2026 PARTITION OF public.partitioned_items
                    FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2027-01-01T00:00:00Z');
                """,
                migrator
            )
        )
        {
            await setupCmd.ExecuteNonQueryAsync();
        }

        await using var context = CreateContext<PlainAndPartitionedContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant(),
            new RecordingExecutionScope()
        );

        await readiness.EnsureReadyAsync();
        (
            await CountActiveGuardTriggersAsync(
                migrator,
                "partitioned_items_2026",
                _partitionedEntityId
            )
        )
            .Should()
            .Be(2);

        // Attach a new leaf partition after initial readiness succeeded.
        await using (
            var attachCmd = new NpgsqlCommand(
                """
                CREATE TABLE public.partitioned_items_2027 PARTITION OF public.partitioned_items
                    FOR VALUES FROM ('2027-01-01T00:00:00Z') TO ('2028-01-01T00:00:00Z');
                """,
                migrator
            )
        )
        {
            await attachCmd.ExecuteNonQueryAsync();
        }

        // Calling EnsureReadyAsync again in the SAME scope must auto-guard the new partition.
        await readiness.EnsureReadyAsync();
        (
            await CountActiveGuardTriggersAsync(
                migrator,
                "partitioned_items_2027",
                _partitionedEntityId
            )
        )
            .Should()
            .Be(2);

        // Seed a held row in the newly attached partition and confirm CH001 blocks DELETE.
        await using (
            var seedCmd = new NpgsqlCommand(
                """
                INSERT INTO public.partitioned_items ("Id", "CreatedAt")
                VALUES (42, '2027-06-15T00:00:00Z');

                INSERT INTO public.retention_holds (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
                VALUES (
                    @holdId,
                    @entityId,
                    public.cohort_key_text(
                        public.cohort_key_value(42),
                        public.cohort_key_value('2027-06-15T00:00:00Z'::timestamptz)
                    ),
                    NULL,
                    'partition hold',
                    clock_timestamp(),
                    NULL,
                    NULL
                );
                """,
                migrator
            )
        )
        {
            seedCmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
            seedCmd.Parameters.AddWithValue("entityId", _partitionedEntityId);
            await seedCmd.ExecuteNonQueryAsync();
        }

        var parentDeleteEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var del = new NpgsqlCommand(
                    """DELETE FROM public.partitioned_items WHERE "Id" = 42;""",
                    migrator
                );
                await del.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        parentDeleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);

        var leafDeleteEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var del = new NpgsqlCommand(
                    """DELETE FROM public.partitioned_items_2027 WHERE "Id" = 42;""",
                    migrator
                );
                await del.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        leafDeleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);
    }

    [Fact]
    public async Task CohortConnectionLease_fires_DbConnectionInterceptor_and_preserves_caller_open_connection()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        var interceptor = new RecordingConnectionInterceptor();

        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString,
            interceptor
        );

        // When connection starts closed, Cohort opens and closes it via EF Database APIs.
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeTrue();
            lease.Connection.State.Should().Be(ConnectionState.Open);
            interceptor.OpeningCount.Should().Be(1);
            interceptor.ClosingCount.Should().Be(0);
        }

        interceptor.ClosingCount.Should().Be(1);
        context.Database.GetDbConnection().State.Should().Be(ConnectionState.Closed);

        // When caller already opened the connection, Cohort does not close it on dispose.
        await context.Database.OpenConnectionAsync();
        interceptor.OpeningCount.Should().Be(2);

        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        {
            lease.OpenedByCohort.Should().BeFalse();
            lease.Connection.State.Should().Be(ConnectionState.Open);
        }

        interceptor.ClosingCount.Should().Be(1);
        context.Database.GetDbConnection().State.Should().Be(ConnectionState.Open);

        await context.Database.CloseConnectionAsync();
        interceptor.ClosingCount.Should().Be(2);
    }

    [Fact]
    public async Task Lock_contention_during_trigger_install_times_out_and_rolls_back_atomically()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using var blocker = new NpgsqlConnection(database.AdminConnectionString);
        await blocker.OpenAsync();
        await using var blockerTx = await blocker.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                "LOCK TABLE public.plain_items IN ACCESS EXCLUSIVE MODE;",
                blocker,
                blockerTx
            )
        )
        {
            await lockCmd.ExecuteNonQueryAsync();
        }

        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(50)),
            scope
        );

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync(cts.Token))
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains("lock_timeout", StringComparison.OrdinalIgnoreCase)
                && e.Contains("public.plain_items", StringComparison.Ordinal)
            );
        scope
            .Contexts.Should()
            .Contain(new RetentionExecutionContext.System(RetentionSystemWork.Readiness));

        await blockerTx.RollbackAsync();

        (await CountDeleteGuardFunctionsAsync(blocker)).Should().Be(0);
    }

    [Fact]
    public async Task PreSql_model_refusals_catch_invalid_property_attributes_on_non_ef_base_class()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<InheritedAttributesModelContext>(
            UnreachableConnectionString,
            interceptor
        );

        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(RetainedFromNonEfBaseEntity), StringComparison.Ordinal)
                && e.Contains(
                    nameof(NonEfInvalidAttributesBase.BlankSubject),
                    StringComparison.Ordinal
                )
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(RetainedFromNonEfBaseEntity), StringComparison.Ordinal)
                && e.Contains(
                    nameof(NonEfInvalidAttributesBase.NullLiteralSecret),
                    StringComparison.Ordinal
                )
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(RetainedFromNonEfBaseEntity), StringComparison.Ordinal)
                && e.Contains(
                    nameof(NonEfInvalidAttributesBase.InvalidFactorySecret),
                    StringComparison.Ordinal
                )
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(NonRetainedFromNonEfSubjectBaseEntity), StringComparison.Ordinal)
                && e.Contains(nameof(NonEfSubjectBase.Email), StringComparison.Ordinal)
            );

        // EF-mapped ancestor's invalid attribute is reported once on the base entity, not
        // duplicated onto the derived entity.
        ex.Errors.Should()
            .ContainSingle(e =>
                e.Contains(nameof(EfMappedInvalidBase.BaseNullLiteral), StringComparison.Ordinal)
            );
        ex.Errors.Should()
            .NotContain(e =>
                e.Contains(nameof(EfMappedDerivedEntity), StringComparison.Ordinal)
                && e.Contains(nameof(EfMappedInvalidBase.BaseNullLiteral), StringComparison.Ordinal)
            );

        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();
    }

    [Fact]
    public async Task Cancelled_trigger_install_rolls_back_and_leaves_caller_connection_usable()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using var blocker = new NpgsqlConnection(database.AdminConnectionString);
        await blocker.OpenAsync();
        await using var blockerTx = await blocker.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                "LOCK TABLE public.plain_items IN ACCESS EXCLUSIVE MODE;",
                blocker,
                blockerTx
            )
        )
        {
            await lockCmd.ExecuteNonQueryAsync();
        }

        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString
        );

        // Keep the connection caller-owned so CohortConnectionLease leaves it open on exit.
        await context.Database.OpenConnectionAsync();

        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(30)),
            scope
        );

        using var cts = new CancellationTokenSource();
        var readinessTask = readiness.EnsureReadyAsync(cts.Token);

        // Wait until PostgreSQL reports the trigger-install session blocked on plain_items,
        // then cancel while inside InstallMissingHoldGuardsAsync.
        await using var observer = new NpgsqlConnection(database.AdminConnectionString);
        await observer.OpenAsync();
        var deadline = DateTimeOffset.UtcNow.AddSeconds(10);
        while (DateTimeOffset.UtcNow < deadline && !readinessTask.IsCompleted)
        {
            var waiting = await ExecuteScalarLongAsync(
                observer,
                """
                SELECT count(*)
                FROM pg_catalog.pg_locks l
                JOIN pg_catalog.pg_class c ON c.oid = l.relation
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relname = 'plain_items'
                  AND NOT l.granted;
                """
            );
            if (waiting > 0)
            {
                await cts.CancelAsync();
                break;
            }

            await Task.Delay(25);
        }

        await readinessTask
            .Invoking(async t => await t)
            .Should()
            .ThrowAsync<OperationCanceledException>();

        await blockerTx.RollbackAsync();

        // Rollback must have run with CancellationToken.None so the caller's open connection is
        // not left in an aborted transaction state (SQLSTATE 25P02).
        var callerConnection = (NpgsqlConnection)context.Database.GetDbConnection();
        callerConnection.State.Should().Be(ConnectionState.Open);
        var probe = await ExecuteScalarLongAsync(callerConnection, "SELECT 1;");
        probe.Should().Be(1);

        (await CountDeleteGuardFunctionsAsync(observer)).Should().Be(0);
    }

    [Fact]
    public async Task Auto_install_inside_caller_transaction_uses_savepoint_preserves_lock_timeout_and_skips_caching()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(250)),
            scope
        );

        await using (var tx = await context.Database.BeginTransactionAsync())
        {
            var npgsqlConnection = (NpgsqlConnection)context.Database.GetDbConnection();
            var npgsqlTx = (NpgsqlTransaction)tx.GetDbTransaction();

            await using (
                var setTimeout = new NpgsqlCommand(
                    "SET LOCAL lock_timeout = '7s';",
                    npgsqlConnection,
                    npgsqlTx
                )
            )
            {
                await setTimeout.ExecuteNonQueryAsync();
            }

            await readiness.EnsureReadyAsync();

            // Caller's lock_timeout must be restored after RELEASE SAVEPOINT.
            await using (
                var readTimeout = new NpgsqlCommand(
                    "SELECT current_setting('lock_timeout');",
                    npgsqlConnection,
                    npgsqlTx
                )
            )
            {
                var currentTimeout = (string?)await readTimeout.ExecuteScalarAsync();
                currentTimeout.Should().Be("7s");
            }

            // Calling EnsureReadyAsync a second time inside the same uncommitted transaction
            // must also skip caching so a caller rollback cannot leave stale readiness cached.
            await readiness.EnsureReadyAsync();

            await tx.RollbackAsync();
        }

        // Verify the caller rollback undid the hold-guard installation.
        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(0);

        // Calling EnsureReadyAsync on the SAME readiness instance (same DI scope) outside the
        // rolled-back transaction must re-install cleanly rather than returning a stale cache.
        await readiness.EnsureReadyAsync();

        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(1);
    }

    [Fact]
    public async Task Failed_auto_install_inside_caller_transaction_rolls_back_savepoint_and_preserves_transaction()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using var blocker = new NpgsqlConnection(database.AdminConnectionString);
        await blocker.OpenAsync();
        await using var blockerTx = await blocker.BeginTransactionAsync();
        await using (
            var lockCmd = new NpgsqlCommand(
                "LOCK TABLE public.plain_items IN ACCESS EXCLUSIVE MODE;",
                blocker,
                blockerTx
            )
        )
        {
            await lockCmd.ExecuteNonQueryAsync();
        }

        var scope = new RecordingExecutionScope();
        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString
        );

        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant().LockTimeout(TimeSpan.FromMilliseconds(50)),
            scope
        );

        await using var tx = await context.Database.BeginTransactionAsync();
        var npgsqlConnection = (NpgsqlConnection)context.Database.GetDbConnection();
        var npgsqlTx = (NpgsqlTransaction)tx.GetDbTransaction();

        await using (
            var setTimeout = new NpgsqlCommand(
                "SET LOCAL lock_timeout = '7s';",
                npgsqlConnection,
                npgsqlTx
            )
        )
        {
            await setTimeout.ExecuteNonQueryAsync();
        }

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains("lock_timeout", StringComparison.OrdinalIgnoreCase)
                && e.Contains("public.plain_items", StringComparison.Ordinal)
            );

        // Savepoint rollback must leave the caller transaction usable and preserve lock_timeout.
        await using (
            var readTimeout = new NpgsqlCommand(
                "SELECT current_setting('lock_timeout');",
                npgsqlConnection,
                npgsqlTx
            )
        )
        {
            var currentTimeout = (string?)await readTimeout.ExecuteScalarAsync();
            currentTimeout.Should().Be("7s");
        }

        await tx.CommitAsync();
        await blockerTx.RollbackAsync();

        (await CountDeleteGuardFunctionsAsync(blocker)).Should().Be(0);
    }

    [Fact]
    public async Task Concurrent_EnsureReadyAsync_against_fresh_database_succeeds_without_races()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<MultiTableHostContext>(database.MigratorConnectionString);

        const int workerCount = 6;
        var remaining = workerCount;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = Enumerable
            .Range(0, workerCount)
            .Select(async _ =>
            {
                await using var context = CreateContext<MultiTableHostContext>(
                    database.MigratorConnectionString
                );
                var readiness = CreateReadiness(
                    context,
                    o => o.SingleTenant().LockTimeout(TimeSpan.FromSeconds(10)),
                    new RecordingExecutionScope()
                );

                if (Interlocked.Decrement(ref remaining) == 0)
                {
                    gate.TrySetResult();
                }

                await gate.Task;
                return await readiness.EnsureReadyAsync();
            })
            .ToArray();

        var registries = await Task.WhenAll(tasks);
        registries.Should().HaveCount(workerCount);

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();

        var functionCount = await ExecuteScalarLongAsync(
            verify,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = 'public'
              AND p.proname IN (
                  '{CohortHoldGuardSql.KeyValueFunctionName}',
                  '{CohortHoldGuardSql.KeyTextFunctionName}',
                  '{CohortHoldGuardSql.DeleteGuardFunctionName}',
                  '{CohortHoldGuardSql.TruncateGuardFunctionName}'
              );
            """
        );
        functionCount.Should().Be(4);

        var triggerCount = await ExecuteScalarLongAsync(
            verify,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_trigger t
            JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname IN ('plain_items', 'secondary_items')
              AND NOT t.tgisinternal
              AND t.tgenabled <> 'D';
            """
        );
        triggerCount.Should().Be(4);
    }

    [Fact]
    public async Task Readiness_cache_gating_under_UseTransactionAsync_reinstalls_after_rollback()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using var connection = new NpgsqlConnection(database.MigratorConnectionString);
        await connection.OpenAsync();

        await using var context = CreateContext<PlainHostContext>(connection);
        var scope = new RecordingExecutionScope();
        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        await using (var rawTx = await connection.BeginTransactionAsync())
        {
            await context.Database.UseTransactionAsync(rawTx);
            await readiness.EnsureReadyAsync();
            await rawTx.RollbackAsync();
            await context.Database.UseTransactionAsync(null);
        }

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(0);

        await readiness.EnsureReadyAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(1);
    }

    [Fact]
    public async Task Readiness_cache_gating_under_TransactionScope_reinstalls_after_rollback()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using var context = CreateContext<PlainHostContext>(
            database.MigratorConnectionString
        );
        var scope = new RecordingExecutionScope();
        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        using (
            var txScope = new TransactionScope(
                TransactionScopeOption.Required,
                new TransactionOptions
                {
                    IsolationLevel = System.Transactions.IsolationLevel.ReadCommitted,
                },
                TransactionScopeAsyncFlowOption.Enabled
            )
        )
        {
            await readiness.EnsureReadyAsync();
        }

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(0);

        await readiness.EnsureReadyAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(1);
    }

    [Fact]
    public async Task Readiness_cache_gating_under_raw_NpgsqlTransaction_reinstalls_after_rollback()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        await using var connection = new NpgsqlConnection(database.MigratorConnectionString);
        await connection.OpenAsync();

        await using var context = CreateContext<PlainHostContext>(connection);
        var scope = new RecordingExecutionScope();
        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        await using (var rawTx = await connection.BeginTransactionAsync())
        {
            await readiness.EnsureReadyAsync();
            await rawTx.RollbackAsync();
        }

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(0);

        await readiness.EnsureReadyAsync();
        (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(1);
    }

    [Fact]
    public async Task Missing_retained_table_throws_CohortReadinessException_listing_missing_table()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<MultiTableHostContext>(database.MigratorConnectionString);

        await using (var admin = new NpgsqlConnection(database.AdminConnectionString))
        {
            await admin.OpenAsync();
            await using var dropCmd = new NpgsqlCommand(
                "DROP TABLE public.secondary_items;",
                admin
            );
            await dropCmd.ExecuteNonQueryAsync();
        }

        await using var context = CreateContext<MultiTableHostContext>(
            database.MigratorConnectionString
        );
        var readiness = CreateReadiness(
            context,
            o => o.SingleTenant(),
            new RecordingExecutionScope()
        );

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains("public.secondary_items", StringComparison.Ordinal)
                && e.Contains(nameof(SecondaryPlainItem), StringComparison.Ordinal)
            );
    }

    [Fact]
    public async Task PreSql_validator_hardening_refuses_bad_tenant_types_ToView_and_conflicts_and_accepts_converter_and_private_base_tenant()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();
        await using var invalidContext = CreateContext<HardenedInvalidModelContext>(
            UnreachableConnectionString,
            interceptor
        );

        var invalidReadiness = CreateReadiness(
            invalidContext,
            o => o.MultiTenant("TenantId"),
            scope
        );

        var ex = (
            await invalidReadiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(StringConventionTenantEntity), StringComparison.Ordinal)
                && e.Contains("Guid", StringComparison.Ordinal)
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(IntAnnotatedTenantEntity), StringComparison.Ordinal)
                && e.Contains("Guid", StringComparison.Ordinal)
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(ViewMappedRetainedEntity), StringComparison.Ordinal)
                && e.Contains("view", StringComparison.OrdinalIgnoreCase)
            );
        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(TenantAndTenantlessConflictEntity), StringComparison.Ordinal)
                && e.Contains(nameof(RetentionTenantAttribute), StringComparison.Ordinal)
                && e.Contains(nameof(RetentionTenantlessAttribute), StringComparison.Ordinal)
            );
        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();

        // Conflict is also caught in SingleTenant mode.
        var singleTenantConflict = CreateReadiness(
            invalidContext,
            o => o.SingleTenant(),
            new RecordingExecutionScope()
        );
        var singleEx = (
            await singleTenantConflict
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;
        singleEx
            .Errors.Should()
            .Contain(e =>
                e.Contains(nameof(TenantAndTenantlessConflictEntity), StringComparison.Ordinal)
            );

        // Valid hardened model: ValueConverter<StrongTenantId, Guid>, Guid?, private base
        // [RetentionTenant], and abstract TPC base type all pass validation and resolve metadata.
        await using var validContext = CreateContext<HardenedValidModelContext>(
            UnreachableConnectionString
        );
        var options = BuildOptions(o => o.MultiTenant("TenantId"));
        var validErrors = CohortReadinessValidator.Validate(
            options,
            isNpgsql: true,
            CohortReadinessValidator.NpgsqlProviderName,
            validContext.Model
        );
        validErrors.Should().BeEmpty();

        var registry = EfRetentionRegistry.Build(validContext.Model, options);
        var converted = registry.Entities.Single(e =>
            e.EntityType == typeof(ConvertedTenantEntity)
        );
        converted.TenantColumn.Should().NotBeNull();
        converted.TenantColumn!.ValueConverter.Should().NotBeNull();

        var privateBase = registry.Entities.Single(e =>
            e.EntityType == typeof(DerivedWithPrivateBaseTenantEntity)
        );
        privateBase.TenantColumn.Should().NotBeNull();
        privateBase.TenantColumn!.ColumnName.Should().Be("base_tenant_id");
        new DerivedWithPrivateBaseTenantEntity()
            .RoundTripBaseTenant(Guid.Empty)
            .Should()
            .Be(Guid.Empty);
    }

    [Fact]
    public void ValidateCohortTables_unions_columns_across_duplicate_table_snapshots()
    {
        var options = BuildOptions(o => o.SingleTenant());

        using var validContext = CreateContext<SplitCohortHoldsValidContext>(
            UnreachableConnectionString
        );
        var errors = CohortReadinessValidator.Validate(
            options,
            isNpgsql: true,
            CohortReadinessValidator.NpgsqlProviderName,
            validContext.Model
        );
        errors.Should().BeEmpty();

        // Dropping 'reason' from both table-split entities still fails validation.
        using var missingReasonContext = CreateContext<SplitCohortHoldsMissingReasonContext>(
            UnreachableConnectionString
        );
        var missingErrors = CohortReadinessValidator.Validate(
            options,
            isNpgsql: true,
            CohortReadinessValidator.NpgsqlProviderName,
            missingReasonContext.Model
        );
        missingErrors
            .Should()
            .Contain(e =>
                e.Contains(CohortTableSchema.RetentionHoldsTable, StringComparison.Ordinal)
                && e.Contains("reason", StringComparison.Ordinal)
            );
    }

    [Fact]
    public void CohortTimeZone_resolves_valid_and_rejects_invalid_identifiers()
    {
        CohortTimeZone.TryResolve("UTC", out var utc).Should().BeTrue();
        utc.Should().NotBeNull();
        utc!.BaseUtcOffset.Should().Be(TimeSpan.Zero);

        CohortTimeZone.Resolve("UTC").BaseUtcOffset.Should().Be(TimeSpan.Zero);

        CohortTimeZone.TryResolve("Not/A_Real_Zone", out var invalid).Should().BeFalse();
        invalid.Should().BeNull();

        CohortTimeZone.TryResolve(null, out var nullZone).Should().BeFalse();
        nullZone.Should().BeNull();

        CohortTimeZone.TryResolve("   ", out var blankZone).Should().BeFalse();
        blankZone.Should().BeNull();

        var invalidAct = () => CohortTimeZone.Resolve("Not/A_Real_Zone");
        invalidAct.Should().Throw<InvalidOperationException>().WithMessage("*Not/A_Real_Zone*");

        var blankAct = () => CohortTimeZone.Resolve("   ");
        blankAct.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public async Task Decoy_trigger_calling_different_function_is_detected_and_replaced_with_cohort_guard()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        // First run installs real hold-guard functions and triggers.
        await using (
            var bootstrapContext = CreateContext<PlainHostContext>(
                database.MigratorConnectionString
            )
        )
        {
            var bootstrapReadiness = CreateReadiness(
                bootstrapContext,
                o => o.SingleTenant(),
                new RecordingExecutionScope()
            );
            await bootstrapReadiness.EnsureReadyAsync();
        }

        // Replace Cohort's delete trigger with a decoy trigger of the exact same name calling
        // an unrelated no-op function.
        var deleteTriggerName = CohortHoldGuardSql.DeleteTriggerName(_entityIdA);
        await using (var admin = new NpgsqlConnection(database.AdminConnectionString))
        {
            await admin.OpenAsync();
            await using var decoyCmd = new NpgsqlCommand(
                $"""
                CREATE OR REPLACE FUNCTION public.decoy_noop_trigger()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    RETURN NULL;
                END;
                $$;

                DROP TRIGGER "{deleteTriggerName}" ON public.plain_items;
                CREATE TRIGGER "{deleteTriggerName}"
                    AFTER DELETE ON public.plain_items
                    FOR EACH STATEMENT
                    EXECUTE FUNCTION public.decoy_noop_trigger();
                """,
                admin
            );
            await decoyCmd.ExecuteNonQueryAsync();
        }

        // A fresh readiness check must inspect pg_trigger.tgfoid, detect the decoy, and
        // reinstall Cohort's real guard trigger.
        await using (
            var verifyContext = CreateContext<PlainHostContext>(database.MigratorConnectionString)
        )
        {
            var freshReadiness = CreateReadiness(
                verifyContext,
                o => o.SingleTenant(),
                new RecordingExecutionScope()
            );
            await freshReadiness.EnsureReadyAsync();
        }

        await using var verify = new NpgsqlConnection(database.AdminConnectionString);
        await verify.OpenAsync();

        await using (
            var inspectCmd = new NpgsqlCommand(
                $"""
                SELECT fn.nspname, p.proname
                FROM pg_catalog.pg_trigger t
                JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
                JOIN pg_catalog.pg_namespace fn ON fn.oid = p.pronamespace
                WHERE n.nspname = 'public'
                  AND c.relname = 'plain_items'
                  AND t.tgname = '{deleteTriggerName}'
                  AND NOT t.tgisinternal;
                """,
                verify
            )
        )
        {
            await using var reader = await inspectCmd.ExecuteReaderAsync();
            (await reader.ReadAsync()).Should().BeTrue();
            reader.GetString(0).Should().Be("public");
            reader.GetString(1).Should().Be(CohortHoldGuardSql.DeleteGuardFunctionName);
        }

        // Confirm the restored trigger actually enforces CH001 on a held row.
        await using (
            var seedCmd = new NpgsqlCommand(
                """
                INSERT INTO public.plain_items ("Id", "CreatedAt")
                VALUES (99, '2026-06-15T00:00:00Z');

                INSERT INTO public.retention_holds (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
                VALUES (
                    @holdId,
                    @entityId,
                    public.cohort_key_text(public.cohort_key_value(99)),
                    NULL,
                    'decoy replacement hold',
                    clock_timestamp(),
                    NULL,
                    NULL
                );
                """,
                verify
            )
        )
        {
            seedCmd.Parameters.AddWithValue("holdId", Guid.NewGuid());
            seedCmd.Parameters.AddWithValue("entityId", _entityIdA);
            await seedCmd.ExecuteNonQueryAsync();
        }

        var deleteEx = await FluentActions
            .Awaiting(async () =>
            {
                await using var del = new NpgsqlCommand(
                    """DELETE FROM public.plain_items WHERE "Id" = 99;""",
                    verify
                );
                await del.ExecuteNonQueryAsync();
            })
            .Should()
            .ThrowAsync<PostgresException>();
        deleteEx.Which.SqlState.Should().Be(HoldGuard.SqlState);
    }

    [Fact]
    public async Task Singleton_readiness_cache_avoids_catalog_queries_across_di_scopes()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<PlainHostContext>(database.MigratorConnectionString);

        var capture = new StatementLogCapture(fixture);
        var capturedConnString = capture.BuildCapturedConnectionString(
            database.MigratorConnectionString
        );

        var services = new ServiceCollection();
        services.AddDbContext<PlainHostContext>(o => o.UseNpgsql(capturedConnString));
        services.AddCohort<PlainHostContext>(o => o.SingleTenant());

        await using var provider = services.BuildServiceProvider();

        IRetentionRegistry firstRegistry;
        await using (var scope1 = provider.CreateAsyncScope())
        {
            var readiness1 = scope1.ServiceProvider.GetRequiredService<ICohortReadiness>();
            firstRegistry = await readiness1.EnsureReadyAsync();
        }

        var statementsAfterScope1 = await capture.ReadStatementsAsync();
        statementsAfterScope1.Should().NotBeEmpty();

        IRetentionRegistry secondRegistry;
        await using (var scope2 = provider.CreateAsyncScope())
        {
            var readiness2 = scope2.ServiceProvider.GetRequiredService<ICohortReadiness>();
            secondRegistry = await readiness2.EnsureReadyAsync();
        }

        secondRegistry.Should().BeSameAs(firstRegistry);

        var statementsAfterScope2 = await capture.ReadStatementsAsync();
        statementsAfterScope2.Count.Should().Be(statementsAfterScope1.Count);
    }

    [Fact]
    public void CohortReadinessValidator_Validate_returns_errors_for_invalid_options()
    {
        var options = BuildOptions(o =>
            o.SingleTenant()
                .BatchSize(0)
                .LockTimeout(TimeSpan.FromMilliseconds(-1))
                .Schedule("   ")
                .TimeZone("Not/A_Real_Zone")
                .Anonymise("   ")
        );

        var errors = CohortReadinessValidator.Validate(
            options,
            isNpgsql: true,
            CohortReadinessValidator.NpgsqlProviderName,
            model: null
        );

        errors.Should().Contain(e => Regex.IsMatch(e, "batch.?size", RegexOptions.IgnoreCase));
        errors.Should().Contain(e => Regex.IsMatch(e, "lock.?timeout", RegexOptions.IgnoreCase));
        errors.Should().Contain(e => Regex.IsMatch(e, "schedule", RegexOptions.IgnoreCase));
        errors.Should().Contain(e => Regex.IsMatch(e, "time.?zone", RegexOptions.IgnoreCase));
        errors.Should().Contain(e => Regex.IsMatch(e, "anonymis", RegexOptions.IgnoreCase));
    }

    [Fact]
    public void CohortReadinessValidator_rejects_abstract_class_anonymise_factory()
    {
        var options = BuildOptions(o => o.SingleTenant());
        using var context = CreateContext<AbstractFactoryModelContext>(UnreachableConnectionString);

        var errors = CohortReadinessValidator.Validate(
            options,
            isNpgsql: true,
            CohortReadinessValidator.NpgsqlProviderName,
            context.Model
        );

        errors
            .Should()
            .Contain(e =>
                e.Contains(nameof(AbstractFactoryEntity), StringComparison.Ordinal)
                && e.Contains(nameof(AbstractAnonymiseFactory), StringComparison.Ordinal)
            );
    }

    [Fact]
    public async Task Owner_role_IRetentionReadiness_without_rule_provider_enables_least_privilege_rls_preview_and_sweep()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<RlsReadinessHostContext>(database.MigratorConnectionString);

        var tenantId = Guid.Parse("f1000000-0000-0000-0000-000000000001");
        var sweepAt = new DateTimeOffset(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);

        await TestSqlHelpers.ExecuteSqlAsync(
            database.AdminConnectionString,
            $"""
            REVOKE CREATE ON SCHEMA public FROM PUBLIC, {PostgresContainerFixture.TenantRole}, {PostgresContainerFixture.SystemRole};
            """
        );

        await TestSqlHelpers.ExecuteSqlAsync(
            database.MigratorConnectionString,
            $"""
            ALTER TABLE public.rls_readiness_items ENABLE ROW LEVEL SECURITY;

            CREATE POLICY rls_readiness_items_tenant_isolation ON public.rls_readiness_items
                FOR ALL TO {PostgresContainerFixture.TenantRole}
                USING ("TenantId" = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
                WITH CHECK ("TenantId" = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

            CREATE POLICY rls_readiness_items_system_read ON public.rls_readiness_items
                FOR SELECT TO {PostgresContainerFixture.SystemRole}
                USING (true);
            """
        );

        await using (
            var seedContext = CreateContext<RlsReadinessHostContext>(
                database.MigratorConnectionString
            )
        )
        {
            seedContext.Items.Add(
                new RlsReadinessItem
                {
                    Id = 1,
                    TenantId = tenantId,
                    CreatedAt = sweepAt.AddDays(-60),
                }
            );
            await seedContext.SaveChangesAsync();
        }

        var rules = new StaticRuleProvider(
            (
                "rls-readiness",
                new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
            )
        );

        // Before owner-role readiness, a restricted non-owner runtime provider cannot install
        // missing hold-guard functions or triggers and fails with insufficient privileges.
        await using (var beforeProvider = BuildRestrictedRlsRuntimeProvider(database, rules))
        await using (var beforeScope = beforeProvider.CreateAsyncScope())
        {
            var preview = beforeScope.ServiceProvider.GetRequiredService<IRetentionPreview>();
            var ex = (
                await preview
                    .Invoking(p =>
                        p.PreviewSweepAsync(
                            RetentionSweepRequest.Tenanted(new TenantContext(tenantId), sweepAt)
                        )
                    )
                    .Should()
                    .ThrowAsync<CohortReadinessException>()
            ).Which;

            ex.Errors.Should()
                .Contain(e =>
                    e.Contains(
                        "Insufficient PostgreSQL privileges",
                        StringComparison.OrdinalIgnoreCase
                    )
                );
        }

        // Owner-role migration job resolves public IRetentionReadiness without registering
        // IRetentionRuleProvider and installs all hold-guard functions and triggers.
        var migratorServices = new ServiceCollection();
        migratorServices.AddDbContext<RlsReadinessHostContext>(o =>
            o.UseNpgsql(database.MigratorConnectionString)
        );
        migratorServices.AddCohort<RlsReadinessHostContext>(o => o.MultiTenant("TenantId"));

        await using (var migratorProvider = migratorServices.BuildServiceProvider())
        await using (var migratorScope = migratorProvider.CreateAsyncScope())
        {
            migratorScope.ServiceProvider.GetService<IRetentionRuleProvider>().Should().BeNull();

            var readiness = migratorScope.ServiceProvider.GetRequiredService<IRetentionReadiness>();
            await readiness.EnsureReadyAsync();
        }

        await using (var verify = new NpgsqlConnection(database.AdminConnectionString))
        {
            await verify.OpenAsync();
            (await CountDeleteGuardFunctionsAsync(verify)).Should().Be(1);
            (
                await CountActiveGuardTriggersAsync(
                    verify,
                    "rls_readiness_items",
                    _rlsReadinessEntityId
                )
            )
                .Should()
                .Be(2);
        }

        // Fresh restricted non-owner RLS runtime ServiceProvider (no shared readiness cache) runs
        // both preview and sweep to completion with zero runtime DDL privileges.
        await using var afterProvider = BuildRestrictedRlsRuntimeProvider(database, rules);

        await using (var previewScope = afterProvider.CreateAsyncScope())
        {
            var preview = previewScope.ServiceProvider.GetRequiredService<IRetentionPreview>();
            var previewResult = await preview.PreviewSweepAsync(
                RetentionSweepRequest.Tenanted(new TenantContext(tenantId), sweepAt)
            );

            previewResult.EntityFailures.Should().BeEmpty();
            previewResult
                .Counts.Should()
                .ContainSingle(c =>
                    c.EntityType == typeof(RlsReadinessItem)
                    && c.TenantId == tenantId
                    && c.WouldAffect == 1
                    && c.HeldCount == 0
                    && c.CurrentlyBlockedCount == 0
                    && c.RetainedCount == 0
                );
        }

        await using (var sweepScope = afterProvider.CreateAsyncScope())
        {
            var sweep = sweepScope.ServiceProvider.GetRequiredService<IRetentionSweep>();
            var sweepResult = await sweep.ExecuteAsync(
                RetentionSweepRequest.Tenanted(new TenantContext(tenantId), sweepAt)
            );

            sweepResult.EntityFailures.Should().BeEmpty();
            sweepResult
                .Counts.Should()
                .ContainSingle(c =>
                    c.EntityType == typeof(RlsReadinessItem)
                    && c.TenantId == tenantId
                    && c.Affected == 1
                    && c.HeldCount == 0
                    && c.BlockedCount == 0
                    && c.DeferredCount == 0
                );
        }

        (
            await TestSqlHelpers.CountRowsAsync(
                database.AdminConnectionString,
                "public.rls_readiness_items"
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Anchor_ValueConverter_accepts_temporal_provider_types_and_refuses_non_temporal_provider_type()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();

        await using (
            var validContext = CreateContext<ValidAnchorConverterContext>(
                UnreachableConnectionString,
                interceptor
            )
        )
        {
            var options = BuildOptions(o => o.SingleTenant());
            var errors = CohortReadinessValidator.Validate(
                options,
                isNpgsql: true,
                CohortReadinessValidator.NpgsqlProviderName,
                validContext.Model
            );
            errors.Should().BeEmpty();

            var registry = EfRetentionRegistry.Build(validContext.Model, options);
            registry
                .Entities.Single(e => e.EntityType == typeof(ConvertedDateTimeOffsetAnchorEntity))
                .AnchorColumn.ValueConverter.Should()
                .NotBeNull();
            registry
                .Entities.Single(e => e.EntityType == typeof(ConvertedDateOnlyAnchorEntity))
                .AnchorColumn.ValueConverter.Should()
                .NotBeNull();
            registry
                .Entities.Single(e => e.EntityType == typeof(ConvertedDateTimeAnchorEntity))
                .AnchorColumn.ValueConverter.Should()
                .NotBeNull();
        }

        await using (
            var invalidContext = CreateContext<InvalidAnchorConverterContext>(
                UnreachableConnectionString,
                interceptor
            )
        )
        {
            var readiness = CreateReadiness(invalidContext, o => o.SingleTenant(), scope);
            var ex = (
                await readiness
                    .Invoking(r => r.EnsureReadyAsync())
                    .Should()
                    .ThrowAsync<CohortReadinessException>()
            ).Which;

            ex.Errors.Should()
                .ContainSingle(e =>
                    e.Contains(nameof(StringProviderAnchorEntity), StringComparison.Ordinal)
                    && e.Contains(
                        nameof(StringProviderAnchorEntity.Anchor),
                        StringComparison.Ordinal
                    )
                );
        }

        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();
    }

    [Fact]
    public async Task Derived_ExemptFromRetention_under_Retain_base_is_refused_without_opening_connection()
    {
        var interceptor = new RecordingConnectionInterceptor();
        var scope = new RecordingExecutionScope();

        await using var context = CreateContext<ExemptDescendantContext>(
            UnreachableConnectionString,
            interceptor
        );
        var readiness = CreateReadiness(context, o => o.SingleTenant(), scope);

        var ex = (
            await readiness
                .Invoking(r => r.EnsureReadyAsync())
                .Should()
                .ThrowAsync<CohortReadinessException>()
        ).Which;

        ex.Errors.Should()
            .Contain(e =>
                e.Contains(nameof(ExemptDescendantEntity), StringComparison.Ordinal)
                && e.Contains(
                    nameof(ExemptFromRetentionAttribute)
                        .Replace("Attribute", "", StringComparison.Ordinal),
                    StringComparison.Ordinal
                )
            );
        interceptor.OpeningCount.Should().Be(0);
        scope.Contexts.Should().BeEmpty();
    }

    [Fact]
    public async Task MultiTenant_cross_tenancy_cascade_refuses_when_child_or_intermediate_has_rls_and_allows_without_rls()
    {
        // 1. Direct Tenantless -> Tenanted ON DELETE CASCADE with RLS on child -> refused.
        await using (var directDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<CrossTenancyCascadeContext>(
                directDb.MigratorConnectionString
            );
            await TestSqlHelpers.ExecuteSqlAsync(
                directDb.MigratorConnectionString,
                "ALTER TABLE public.ct_tenanted_children ENABLE ROW LEVEL SECURITY;"
            );

            await using var context = CreateContext<CrossTenancyCascadeContext>(
                directDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            var ex = (
                await readiness
                    .Invoking(r => r.EnsureReadyAsync())
                    .Should()
                    .ThrowAsync<CohortReadinessException>()
            ).Which;

            ex.Errors.Should()
                .Contain(e =>
                    e.Contains(nameof(CtTenantlessParent), StringComparison.Ordinal)
                    && e.Contains(nameof(CtTenantedChild), StringComparison.Ordinal)
                    && e.Contains("public.ct_tenanted_children", StringComparison.Ordinal)
                );
        }

        // 2. Indirect Tenantless -> Unmarked Intermediate (with RLS) -> Tenanted Child (no RLS)
        // -> refused.
        await using (var midRlsDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<CrossTenancyCascadeContext>(
                midRlsDb.MigratorConnectionString
            );
            await TestSqlHelpers.ExecuteSqlAsync(
                midRlsDb.MigratorConnectionString,
                "ALTER TABLE public.ct_unmarked_intermediates ENABLE ROW LEVEL SECURITY;"
            );

            await using var context = CreateContext<CrossTenancyCascadeContext>(
                midRlsDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            var ex = (
                await readiness
                    .Invoking(r => r.EnsureReadyAsync())
                    .Should()
                    .ThrowAsync<CohortReadinessException>()
            ).Which;

            ex.Errors.Should()
                .Contain(e =>
                    e.Contains(nameof(CtTenantlessParent), StringComparison.Ordinal)
                    && e.Contains(nameof(CtTenantedChild), StringComparison.Ordinal)
                    && e.Contains("public.ct_unmarked_intermediates", StringComparison.Ordinal)
                );
        }

        // 3. Reverse direction Tenanted -> Tenantless with RLS on tenantless child -> refused.
        await using (var reverseDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<ReverseCrossTenancyCascadeContext>(
                reverseDb.MigratorConnectionString
            );
            await TestSqlHelpers.ExecuteSqlAsync(
                reverseDb.MigratorConnectionString,
                "ALTER TABLE public.rev_tenantless_children ENABLE ROW LEVEL SECURITY;"
            );

            await using var context = CreateContext<ReverseCrossTenancyCascadeContext>(
                reverseDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            var ex = (
                await readiness
                    .Invoking(r => r.EnsureReadyAsync())
                    .Should()
                    .ThrowAsync<CohortReadinessException>()
            ).Which;

            ex.Errors.Should()
                .Contain(e =>
                    e.Contains(nameof(RevTenantedParent), StringComparison.Ordinal)
                    && e.Contains(nameof(RevTenantlessChild), StringComparison.Ordinal)
                    && e.Contains("public.rev_tenantless_children", StringComparison.Ordinal)
                );
        }

        // 4. Non-RLS cross-tenancy cascade (even with RLS on parent only) -> passes readiness.
        await using (var nonRlsDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<CrossTenancyCascadeContext>(
                nonRlsDb.MigratorConnectionString
            );
            await TestSqlHelpers.ExecuteSqlAsync(
                nonRlsDb.MigratorConnectionString,
                "ALTER TABLE public.ct_tenantless_parents ENABLE ROW LEVEL SECURITY;"
            );

            await using var context = CreateContext<CrossTenancyCascadeContext>(
                nonRlsDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            await readiness.EnsureReadyAsync();
        }
    }

    [Fact]
    public async Task MultiTenant_dual_marked_TPT_cross_tenancy_cascade_refuses_when_derived_has_rls_and_allows_without_rls()
    {
        await using (var rlsDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<DualTptRlsContext>(rlsDb.MigratorConnectionString);
            await TestSqlHelpers.ExecuteSqlAsync(
                rlsDb.MigratorConnectionString,
                "ALTER TABLE public.dual_tpt_rls_derived ENABLE ROW LEVEL SECURITY;"
            );

            await using var context = CreateContext<DualTptRlsContext>(
                rlsDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            var ex = (
                await readiness
                    .Invoking(r => r.EnsureReadyAsync())
                    .Should()
                    .ThrowAsync<CohortReadinessException>()
            ).Which;

            ex.Errors.Should()
                .Contain(e =>
                    e.Contains(nameof(DualTptRlsBase), StringComparison.Ordinal)
                    && e.Contains(nameof(DualTptRlsDerived), StringComparison.Ordinal)
                    && e.Contains("public.dual_tpt_rls_derived", StringComparison.Ordinal)
                );
        }

        await using (var nonRlsDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<DualTptRlsContext>(nonRlsDb.MigratorConnectionString);

            await using var context = CreateContext<DualTptRlsContext>(
                nonRlsDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            await readiness.EnsureReadyAsync();
        }

        await using (var siblingDb = await fixture.CreateDatabaseAsync())
        {
            await EnsureSchemaCreatedAsync<DisjointSiblingTptRlsContext>(
                siblingDb.MigratorConnectionString
            );
            await TestSqlHelpers.ExecuteSqlAsync(
                siblingDb.MigratorConnectionString,
                "ALTER TABLE public.disjoint_tpt_tenanted ENABLE ROW LEVEL SECURITY;"
            );

            await using var context = CreateContext<DisjointSiblingTptRlsContext>(
                siblingDb.MigratorConnectionString
            );
            var readiness = CreateReadiness(
                context,
                o => o.MultiTenant("TenantId"),
                new RecordingExecutionScope()
            );

            await readiness.EnsureReadyAsync();
        }
    }

    [Fact]
    public async Task MultiTenant_empty_abstract_TPH_base_with_all_concrete_subtypes_retained_does_not_false_positive_rls_cascade()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        await EnsureSchemaCreatedAsync<EmptyPartialTphRlsContext>(db.MigratorConnectionString);
        await TestSqlHelpers.ExecuteSqlAsync(
            db.MigratorConnectionString,
            "ALTER TABLE public.empty_tph_rls_children ENABLE ROW LEVEL SECURITY;"
        );

        await using var context = CreateContext<EmptyPartialTphRlsContext>(
            db.MigratorConnectionString
        );
        var readiness = CreateReadiness(
            context,
            o => o.MultiTenant("TenantId"),
            new RecordingExecutionScope()
        );

        await readiness.EnsureReadyAsync();
    }

    private static ServiceProvider BuildRestrictedRlsRuntimeProvider(
        TestPostgresDatabase database,
        IRetentionRuleProvider ruleProvider
    )
    {
        var executionScope = new RlsReadinessExecutionScope(
            database.TenantRoleConnectionString,
            database.SystemRoleConnectionString
        );
        var interceptor = new RlsReadinessConnectionInterceptor(executionScope);

        var services = new ServiceCollection();
        services.AddSingleton<IRetentionExecutionScope>(executionScope);
        services.AddSingleton(ruleProvider);
        services.AddDbContext<RlsReadinessHostContext>(o =>
            o.UseNpgsql(database.TenantRoleConnectionString).AddInterceptors(interceptor)
        );
        services.AddCohort<RlsReadinessHostContext>(o => o.MultiTenant("TenantId"));
        return services.BuildServiceProvider();
    }

    private static Task<long> CountDeleteGuardFunctionsAsync(NpgsqlConnection connection) =>
        ExecuteScalarLongAsync(
            connection,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = 'public'
              AND p.proname = '{CohortHoldGuardSql.DeleteGuardFunctionName}';
            """
        );

    private static Task<long> CountActiveGuardTriggersAsync(
        NpgsqlConnection connection,
        string tableName,
        Guid entityId
    ) =>
        ExecuteScalarLongAsync(
            connection,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_trigger t
            JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname = '{tableName}'
              AND t.tgname IN (
                  '{CohortHoldGuardSql.DeleteTriggerName(entityId)}',
                  '{CohortHoldGuardSql.TruncateTriggerName(entityId)}'
              )
              AND NOT t.tgisinternal
              AND t.tgenabled <> 'D';
            """
        );

    private static Task<long> CountActiveTriggerAsync(
        NpgsqlConnection connection,
        string tableName,
        string triggerName
    ) =>
        ExecuteScalarLongAsync(
            connection,
            $"""
            SELECT count(*)
            FROM pg_catalog.pg_trigger t
            JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname = '{tableName}'
              AND t.tgname = '{triggerName}'
              AND NOT t.tgisinternal
              AND t.tgenabled <> 'D';
            """
        );

    private static TContext CreateContext<TContext>(
        string connectionString,
        params IInterceptor[] interceptors
    )
        where TContext : DbContext
    {
        var builder = new DbContextOptionsBuilder<TContext>().UseNpgsql(connectionString);
        if (interceptors.Length > 0)
        {
            builder.AddInterceptors(interceptors);
        }

        return (TContext)Activator.CreateInstance(typeof(TContext), builder.Options)!;
    }

    private static TContext CreateContext<TContext>(NpgsqlConnection connection)
        where TContext : DbContext
    {
        var options = new DbContextOptionsBuilder<TContext>().UseNpgsql(connection).Options;
        return (TContext)Activator.CreateInstance(typeof(TContext), options)!;
    }

    private static async Task EnsureSchemaCreatedAsync<TContext>(string connectionString)
        where TContext : DbContext
    {
        await using var context = CreateContext<TContext>(connectionString);
        await context.Database.EnsureCreatedAsync();
    }

    private static PostgresCohortReadiness CreateReadiness(
        DbContext dbContext,
        Action<CohortOptionsBuilder> configure,
        IRetentionExecutionScope executionScope
    ) => new(new FixedDbContextAccessor(dbContext), BuildOptions(configure), executionScope);

    private static CohortOptions BuildOptions(Action<CohortOptionsBuilder> configure)
    {
        var builder = new CohortOptionsBuilder();
        configure(builder);
        return builder.Build();
    }

    private static async Task<long> ExecuteScalarLongAsync(NpgsqlConnection connection, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(
            await cmd.ExecuteScalarAsync(),
            System.Globalization.CultureInfo.InvariantCulture
        );
    }

    private sealed class FixedDbContextAccessor(DbContext dbContext) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => dbContext;
    }

    private sealed class OptionsOnlyDbContextAccessor(IDbContextOptions contextOptions)
        : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() =>
            throw new InvalidOperationException(
                "DbContext must not be constructed for non-Npgsql provider."
            );

        public IDbContextOptions GetDbContextOptions() => contextOptions;
    }

    private sealed class RecordingConnectionInterceptor : DbConnectionInterceptor
    {
        public int OpeningCount { get; private set; }

        public int ClosingCount { get; private set; }

        public override InterceptionResult ConnectionOpening(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            OpeningCount++;
            return result;
        }

        public override ValueTask<InterceptionResult> ConnectionOpeningAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result,
            CancellationToken cancellationToken = default
        )
        {
            OpeningCount++;
            return ValueTask.FromResult(result);
        }

        public override InterceptionResult ConnectionClosing(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            ClosingCount++;
            return result;
        }

        public override ValueTask<InterceptionResult> ConnectionClosingAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            ClosingCount++;
            return ValueTask.FromResult(result);
        }
    }

    [Retain("items", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000001")]
    private sealed class PlainItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("partitioned", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000002")]
    private sealed class PartitionedItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class PlainHostContext(DbContextOptions<PlainHostContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PlainItem>().ToTable("plain_items");
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class AlteredCohortTablesModelContext(
        DbContextOptions<AlteredCohortTablesModelContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PlainItem>().ToTable("plain_items");
            modelBuilder.ConfigureCohortTables();
            modelBuilder
                .Entity<CohortTableSchema.CohortRetentionHoldRecord>()
                .Property<string>("reason")
                .HasColumnName("reason_altered");
            modelBuilder.Ignore<CohortTableSchema.CohortRetentionRunRowRecord>();
        }
    }

    private sealed class PlainAndPartitionedContext(
        DbContextOptions<PlainAndPartitionedContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PlainItem>().ToTable("plain_items");
            modelBuilder.Entity<PartitionedItem>(entity =>
            {
                entity.ToTable("partitioned_items");
                entity.HasKey(e => new { e.Id, e.CreatedAt });
            });
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class OtherProviderContext(DbContextOptions<OtherProviderContext> options)
        : DbContext(options);

    [Retain("a", "CreatedAt")]
    [ExemptFromRetention("conflict")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000001")]
    private sealed class ConflictingEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000002")]
    private sealed class EmptySubjectEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }

        [ErasureSubject("  ")]
        public string Subject { get; set; } = string.Empty;
    }

    private sealed class NonRetainedSubjectEntity
    {
        public int Id { get; set; }

        [ErasureSubject("email")]
        public string Email { get; set; } = string.Empty;
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000003")]
    private sealed class NullLiteralAnonymiseEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral)]
        public string? Secret { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000004")]
    private sealed class InvalidFactoryEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }

        [AnonymiseWith(typeof(string))]
        public string? Secret { get; set; }
    }

    private abstract class AbstractAnonymiseFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public abstract object? Create(AnonymiseValueContext context);
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000099")]
    private sealed class AbstractFactoryEntity
    {
        public int Id { get; set; }
        public DateTime CreatedAt { get; set; }

        [AnonymiseWith(typeof(AbstractAnonymiseFactory))]
        public string? Secret { get; set; }
    }

    private sealed class AbstractFactoryModelContext(
        DbContextOptions<AbstractFactoryModelContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<AbstractFactoryEntity>().ToTable("abstract_factory_items");
        }
    }

    [Retain("a", "CreatedAt")]
    private sealed class MissingIdEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("not-a-guid")]
    private sealed class MalformedIdEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("00000000-0000-0000-0000-000000000000")]
    private sealed class EmptyGuidIdEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000001")]
    private sealed class DuplicateIdEntityA
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000001")]
    private sealed class DuplicateIdEntityB
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000005")]
    private sealed class KeylessEntity
    {
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "BadAnchor")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000006")]
    private sealed class BadAnchorEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public int BadAnchor { get; set; }
    }

    [Retain("a", "NoSuchAnchor")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000007")]
    private sealed class MissingAnchorEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000008")]
    private sealed class MissingTenantEntity
    {
        public int Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000009")]
    private sealed class SharedTableEntityA
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("a", "CreatedAt")]
    [RetentionEntityId("b1000000-0000-0000-0000-000000000010")]
    private sealed class SharedTableEntityB
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    private sealed class InvalidModelContext(DbContextOptions<InvalidModelContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ConflictingEntity>();
            modelBuilder.Entity<EmptySubjectEntity>();
            modelBuilder.Entity<NonRetainedSubjectEntity>();
            modelBuilder.Entity<NullLiteralAnonymiseEntity>();
            modelBuilder.Entity<InvalidFactoryEntity>();
            modelBuilder.Entity<MissingIdEntity>();
            modelBuilder.Entity<MalformedIdEntity>();
            modelBuilder.Entity<EmptyGuidIdEntity>();
            modelBuilder.Entity<DuplicateIdEntityA>();
            modelBuilder.Entity<DuplicateIdEntityB>();
            modelBuilder.Entity<KeylessEntity>().HasNoKey();
            modelBuilder.Entity<BadAnchorEntity>();
            modelBuilder.Entity<MissingAnchorEntity>();
            modelBuilder.Entity<MissingTenantEntity>();
            modelBuilder.Entity<SharedTableEntityA>(e =>
            {
                e.ToTable("ambiguous_shared_tbl");
                e.Property(x => x.CreatedAt).HasColumnName("created_a");
                e.Property(x => x.TenantId).HasColumnName("tenant_a");
            });
            modelBuilder.Entity<SharedTableEntityB>(e =>
            {
                e.ToTable("ambiguous_shared_tbl");
                e.Property(x => x.CreatedAt).HasColumnName("created_b");
                e.Property(x => x.TenantId).HasColumnName("tenant_b");
                e.HasOne<SharedTableEntityA>()
                    .WithOne()
                    .HasForeignKey<SharedTableEntityB>(x => x.Id);
            });
        }
    }

    private readonly record struct CustomKey(string Value);

    private sealed class OwnedDetails
    {
        public string Note { get; set; } = string.Empty;
    }

    private sealed class OwnedJsonPayload
    {
        public string Tag { get; set; } = string.Empty;
    }

    [Retain("plain", "CreatedOn")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000001")]
    private sealed class PlainWithOwnedAndConverterEntity
    {
        public CustomKey Key { get; set; }

        public DateTimeOffset? CreatedOn { get; set; }

        [RetentionTenant]
        public Guid OrgId { get; set; }

        public OwnedDetails Details { get; set; } = new();

        public OwnedJsonPayload Payload { get; set; } = new();
    }

    [Retain("tenantless", "BusinessDate")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000002")]
    [RetentionTenantless]
    private sealed class TenantlessDateOnlyEntity
    {
        public int Id { get; set; }

        public DateOnly BusinessDate { get; set; }
    }

    [Retain("tph", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000003")]
    private abstract class TphBaseEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TphSubEntity : TphBaseEntity
    {
        public string Extra { get; set; } = string.Empty;
    }

    [Retain("tpt", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000004")]
    private abstract class TptBaseEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TptSubEntity : TptBaseEntity
    {
        public string Extra { get; set; } = string.Empty;
    }

    [Retain("tpc", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000005")]
    private abstract class TpcAbstractBaseEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TpcConcreteSubEntity : TpcAbstractBaseEntity
    {
        public string Extra { get; set; } = string.Empty;
    }

    [Retain("split", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000006")]
    private sealed class SplitPrincipalEntity
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
        public SplitDependentEntity Dependent { get; set; } = null!;
    }

    private sealed class SplitDependentEntity
    {
        public int Id { get; set; }
        public string Extra { get; set; } = string.Empty;
    }

    private sealed class MappingClassificationContext(
        DbContextOptions<MappingClassificationContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables("cohort_meta");

            modelBuilder.Entity<PlainWithOwnedAndConverterEntity>(entity =>
            {
                entity.ToTable("plain_with_owned_and_converter");
                entity.HasKey(e => e.Key);
                entity.Property(e => e.Key).HasConversion(k => k.Value, v => new CustomKey(v));
                entity.OwnsOne(e => e.Details);
                entity.OwnsOne(e => e.Payload, owned => owned.ToJson());
            });

            modelBuilder.Entity<TenantlessDateOnlyEntity>().ToTable("tenantless_dates");

            modelBuilder.Entity<TphBaseEntity>(entity =>
            {
                entity.ToTable("tph_items");
                entity.HasDiscriminator<string>("Kind").HasValue<TphSubEntity>("sub");
            });

            modelBuilder.Entity<TptBaseEntity>(entity =>
            {
                entity.UseTptMappingStrategy();
                entity.ToTable("tpt_base");
            });
            modelBuilder.Entity<TptSubEntity>().ToTable("tpt_sub");

            modelBuilder.Entity<TpcAbstractBaseEntity>().UseTpcMappingStrategy();
            modelBuilder.Entity<TpcConcreteSubEntity>().ToTable("tpc_sub");

            modelBuilder.Entity<SplitPrincipalEntity>(entity =>
            {
                entity.ToTable("split_items");
                entity
                    .HasOne(e => e.Dependent)
                    .WithOne()
                    .HasForeignKey<SplitDependentEntity>(d => d.Id);
            });
            modelBuilder.Entity<SplitDependentEntity>().ToTable("split_items");
        }
    }

    private abstract class NonEfInvalidAttributesBase
    {
        [ErasureSubject("  ")]
        public string BlankSubject { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.FixedLiteral)]
        public string? NullLiteralSecret { get; set; }

        [AnonymiseWith(typeof(string))]
        public string? InvalidFactorySecret { get; set; }
    }

    [Retain("inherited", "CreatedAt")]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000001")]
    private sealed class RetainedFromNonEfBaseEntity : NonEfInvalidAttributesBase
    {
        public int Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    private abstract class NonEfSubjectBase
    {
        [ErasureSubject("email")]
        public string Email { get; set; } = string.Empty;
    }

    private sealed class NonRetainedFromNonEfSubjectBaseEntity : NonEfSubjectBase
    {
        public int Id { get; set; }
    }

    [Retain("ef-base", "CreatedAt")]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000002")]
    private abstract class EfMappedInvalidBase
    {
        public int Id { get; set; }
        public DateTime CreatedAt { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral)]
        public string? BaseNullLiteral { get; set; }
    }

    private sealed class EfMappedDerivedEntity : EfMappedInvalidBase
    {
        public string Extra { get; set; } = string.Empty;
    }

    private sealed class InheritedAttributesModelContext(
        DbContextOptions<InheritedAttributesModelContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<RetainedFromNonEfBaseEntity>().ToTable("retained_from_non_ef");
            modelBuilder
                .Entity<NonRetainedFromNonEfSubjectBaseEntity>()
                .ToTable("non_retained_from_non_ef");
            modelBuilder.Entity<EfMappedInvalidBase>(entity =>
            {
                entity.ToTable("ef_mapped_hierarchy");
                entity.HasDiscriminator<string>("Kind").HasValue<EfMappedDerivedEntity>("derived");
            });
        }
    }

    [Retain("secondary", "CreatedAt")]
    [RetentionEntityId("a1000000-0000-0000-0000-000000000009")]
    private sealed class SecondaryPlainItem
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class MultiTableHostContext(DbContextOptions<MultiTableHostContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PlainItem>().ToTable("plain_items");
            modelBuilder.Entity<SecondaryPlainItem>().ToTable("secondary_items");
            modelBuilder.ConfigureCohortTables();
        }
    }

    private readonly record struct StrongTenantId(Guid Value);

    [Retain("bad-tenant-str", "CreatedAt")]
    [RetentionEntityId("d1000000-0000-0000-0000-000000000001")]
    private sealed class StringConventionTenantEntity
    {
        public int Id { get; set; }

        public string TenantId { get; set; } = string.Empty;

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("bad-tenant-int", "CreatedAt")]
    [RetentionEntityId("d1000000-0000-0000-0000-000000000002")]
    private sealed class IntAnnotatedTenantEntity
    {
        public int Id { get; set; }

        [RetentionTenant]
        public int OrgKey { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("view-entity", "CreatedAt")]
    [RetentionEntityId("d1000000-0000-0000-0000-000000000003")]
    private sealed class ViewMappedRetainedEntity
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("conflict-tenant", "CreatedAt")]
    [RetentionEntityId("d1000000-0000-0000-0000-000000000004")]
    [RetentionTenantless]
    private sealed class TenantAndTenantlessConflictEntity
    {
        public int Id { get; set; }

        [RetentionTenant]
        public Guid OrgId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class HardenedInvalidModelContext(
        DbContextOptions<HardenedInvalidModelContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<StringConventionTenantEntity>().ToTable("bad_tenant_str");
            modelBuilder.Entity<IntAnnotatedTenantEntity>().ToTable("bad_tenant_int");
            modelBuilder.Entity<ViewMappedRetainedEntity>().ToView("v_retained_items");
            modelBuilder
                .Entity<TenantAndTenantlessConflictEntity>()
                .ToTable("conflict_tenant_items");
        }
    }

    [Retain("converted-tenant", "CreatedAt")]
    [RetentionEntityId("d2000000-0000-0000-0000-000000000001")]
    private sealed class ConvertedTenantEntity
    {
        public int Id { get; set; }

        public StrongTenantId TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("nullable-tenant", "CreatedAt")]
    [RetentionEntityId("d2000000-0000-0000-0000-000000000002")]
    private sealed class NullableTenantEntity
    {
        public int Id { get; set; }

        public Guid? TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private abstract class PrivateBaseTenantBase
    {
        [RetentionTenant]
        private Guid BaseTenantId { get; set; }

        public Guid RoundTripBaseTenant(Guid tenantId)
        {
            BaseTenantId = tenantId;
            return BaseTenantId;
        }
    }

    [Retain("private-base-tenant", "CreatedAt")]
    [RetentionEntityId("d2000000-0000-0000-0000-000000000003")]
    private sealed class DerivedWithPrivateBaseTenantEntity : PrivateBaseTenantBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class HardenedValidModelContext(
        DbContextOptions<HardenedValidModelContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ConvertedTenantEntity>(entity =>
            {
                entity.ToTable("converted_tenant_items");
                entity
                    .Property(e => e.TenantId)
                    .HasConversion(id => id.Value, g => new StrongTenantId(g));
            });
            modelBuilder.Entity<NullableTenantEntity>().ToTable("nullable_tenant_items");
            modelBuilder.Entity<DerivedWithPrivateBaseTenantEntity>(entity =>
            {
                entity.ToTable("private_base_tenant_items");
                entity.Property<Guid>("BaseTenantId").HasColumnName("base_tenant_id");
            });
            modelBuilder.Entity<TpcAbstractBaseEntity>().UseTpcMappingStrategy();
            modelBuilder.Entity<TpcConcreteSubEntity>().ToTable("hardened_tpc_sub");
        }
    }

    [Retain("tph-base", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000001")]
    private class TphReadinessBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("tph-sub", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000002")]
    private sealed class TphReadinessSub : TphReadinessBase
    {
        public string Note { get; set; } = string.Empty;
    }

    [Retain("tpt-base", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000003")]
    private class TptReadinessBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("tpt-sub", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000004")]
    private sealed class TptReadinessSub : TptReadinessBase
    {
        public string Detail { get; set; } = string.Empty;
    }

    [Retain("tpc-base", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000005")]
    private abstract class TpcReadinessBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class TpcReadinessConcreteA : TpcReadinessBase
    {
        public string LabelA { get; set; } = string.Empty;
    }

    private sealed class TpcReadinessConcreteB : TpcReadinessBase
    {
        public string LabelB { get; set; } = string.Empty;
    }

    [Retain("split-readiness", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000006")]
    private sealed class SplitReadinessPrincipal
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }

        public SplitReadinessDependent Dependent { get; set; } = null!;
    }

    private sealed class SplitReadinessDependent
    {
        public int Id { get; set; }

        public string Payload { get; set; } = string.Empty;
    }

    [Retain("subpart-readiness", "CreatedAt")]
    [RetentionEntityId("e1000000-0000-0000-0000-000000000007")]
    private sealed class SubPartitionedReadinessItem
    {
        public int Id { get; set; }

        public string Region { get; set; } = string.Empty;

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class SplitHoldPrincipal
    {
        public Guid HoldId { get; set; }
        public Guid EntityId { get; set; }
        public string RecordKey { get; set; } = string.Empty;
        public Guid? TenantId { get; set; }
        public SplitHoldDependent Dependent { get; set; } = null!;
    }

    private sealed class SplitHoldDependent
    {
        public Guid HoldId { get; set; }
        public string Reason { get; set; } = string.Empty;
        public DateTimeOffset CreatedAt { get; set; }
        public DateTimeOffset? ExpiresAt { get; set; }
        public DateTimeOffset? RemovedAt { get; set; }
    }

    private abstract class SplitCohortHoldsModelContextBase(
        DbContextOptions options,
        bool includeReasonColumn
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Ignore<CohortTableSchema.CohortRetentionHoldRecord>();

            modelBuilder.Entity<SplitHoldPrincipal>(entity =>
            {
                entity.ToTable(
                    CohortTableSchema.RetentionHoldsTable,
                    CohortTableSchema.DefaultSchema
                );
                entity.HasKey(e => e.HoldId);
                entity.Property(e => e.HoldId).HasColumnName("hold_id");
                entity.Property(e => e.EntityId).HasColumnName("entity_id");
                entity.Property(e => e.RecordKey).HasColumnName("record_key");
                entity.Property(e => e.TenantId).HasColumnName("tenant_id");
                entity
                    .HasOne(e => e.Dependent)
                    .WithOne()
                    .HasForeignKey<SplitHoldDependent>(d => d.HoldId);
            });

            modelBuilder.Entity<SplitHoldDependent>(entity =>
            {
                entity.ToTable(
                    CohortTableSchema.RetentionHoldsTable,
                    CohortTableSchema.DefaultSchema
                );
                entity.HasKey(e => e.HoldId);
                entity.Property(e => e.HoldId).HasColumnName("hold_id");
                if (includeReasonColumn)
                {
                    entity.Property(e => e.Reason).HasColumnName("reason");
                }
                else
                {
                    entity.Ignore(e => e.Reason);
                }

                entity.Property(e => e.CreatedAt).HasColumnName("created_at");
                entity.Property(e => e.ExpiresAt).HasColumnName("expires_at");
                entity.Property(e => e.RemovedAt).HasColumnName("removed_at");
            });
        }
    }

    private sealed class SplitCohortHoldsValidContext(
        DbContextOptions<SplitCohortHoldsValidContext> options
    ) : SplitCohortHoldsModelContextBase(options, includeReasonColumn: true);

    private sealed class SplitCohortHoldsMissingReasonContext(
        DbContextOptions<SplitCohortHoldsMissingReasonContext> options
    ) : SplitCohortHoldsModelContextBase(options, includeReasonColumn: false);

    private sealed class ComplexMappingsReadinessContext(
        DbContextOptions<ComplexMappingsReadinessContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();

            modelBuilder.Entity<TphReadinessBase>(entity =>
            {
                entity.ToTable("tph_readiness_items");
                entity
                    .HasDiscriminator<string>("Kind")
                    .HasValue<TphReadinessBase>("base")
                    .HasValue<TphReadinessSub>("sub");
            });

            modelBuilder.Entity<TptReadinessBase>(entity =>
            {
                entity.UseTptMappingStrategy();
                entity.ToTable("tpt_readiness_base");
            });
            modelBuilder.Entity<TptReadinessSub>().ToTable("tpt_readiness_sub");

            modelBuilder.Entity<TpcReadinessBase>().UseTpcMappingStrategy();
            modelBuilder.Entity<TpcReadinessConcreteA>().ToTable("tpc_readiness_a");
            modelBuilder.Entity<TpcReadinessConcreteB>().ToTable("tpc_readiness_b");

            modelBuilder.Entity<SplitReadinessPrincipal>(entity =>
            {
                entity.ToTable("split_readiness_items");
                entity
                    .HasOne(e => e.Dependent)
                    .WithOne()
                    .HasForeignKey<SplitReadinessDependent>(d => d.Id);
            });
            modelBuilder.Entity<SplitReadinessDependent>().ToTable("split_readiness_items");

            modelBuilder.Entity<SubPartitionedReadinessItem>(entity =>
            {
                entity.ToTable("subpart_readiness_items");
                entity.HasKey(e => new
                {
                    e.Id,
                    e.Region,
                    e.CreatedAt,
                });
            });
        }
    }

    [Retain("rls-readiness", "CreatedAt")]
    [RetentionEntityId("e2000000-0000-0000-0000-000000000001")]
    private sealed class RlsReadinessItem
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class RlsReadinessHostContext(DbContextOptions<RlsReadinessHostContext> options)
        : DbContext(options)
    {
        public DbSet<RlsReadinessItem> Items => Set<RlsReadinessItem>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<RlsReadinessItem>().ToTable("rls_readiness_items");
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed record ActiveRlsReadinessSession(string ConnectionString, Guid? TenantId);

    private sealed class RlsReadinessExecutionScope(
        string tenantRoleConnectionString,
        string systemRoleConnectionString
    ) : IRetentionExecutionScope
    {
        private readonly AsyncLocal<ActiveRlsReadinessSession?> _current = new();

        public string ActiveConnectionString =>
            _current.Value?.ConnectionString ?? tenantRoleConnectionString;

        public Guid? ActiveTenantId => _current.Value?.TenantId;

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(work);

            var previous = _current.Value;
            _current.Value = context switch
            {
                RetentionExecutionContext.Tenant tenant => new ActiveRlsReadinessSession(
                    tenantRoleConnectionString,
                    tenant.TenantId
                ),
                RetentionExecutionContext.System => new ActiveRlsReadinessSession(
                    systemRoleConnectionString,
                    TenantId: null
                ),
                _ => throw new NotSupportedException(
                    $"Unsupported execution context '{context.GetType().Name}'."
                ),
            };

            try
            {
                await work();
            }
            finally
            {
                _current.Value = previous;
            }
        }
    }

    private sealed class RlsReadinessConnectionInterceptor(RlsReadinessExecutionScope scope)
        : DbConnectionInterceptor
    {
        public override InterceptionResult ConnectionOpening(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            SwitchConnectionStringIfNeeded(connection);
            return base.ConnectionOpening(connection, eventData, result);
        }

        public override ValueTask<InterceptionResult> ConnectionOpeningAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result,
            CancellationToken cancellationToken = default
        )
        {
            SwitchConnectionStringIfNeeded(connection);
            return base.ConnectionOpeningAsync(connection, eventData, result, cancellationToken);
        }

        public override void ConnectionOpened(
            DbConnection connection,
            ConnectionEndEventData eventData
        )
        {
            ApplyTenantSetting(connection, scope.ActiveTenantId);
        }

        public override async Task ConnectionOpenedAsync(
            DbConnection connection,
            ConnectionEndEventData eventData,
            CancellationToken cancellationToken = default
        )
        {
            await ApplyTenantSettingAsync(connection, scope.ActiveTenantId, cancellationToken);
        }

        public override InterceptionResult ConnectionClosing(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            if (connection.State == ConnectionState.Open)
            {
                ApplyTenantSetting(connection, tenantId: null);
            }

            return base.ConnectionClosing(connection, eventData, result);
        }

        public override async ValueTask<InterceptionResult> ConnectionClosingAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            if (connection.State == ConnectionState.Open)
            {
                await ApplyTenantSettingAsync(connection, tenantId: null, CancellationToken.None);
            }

            return await base.ConnectionClosingAsync(connection, eventData, result);
        }

        private void SwitchConnectionStringIfNeeded(DbConnection connection)
        {
            var targetConnectionString = scope.ActiveConnectionString;
            if (
                connection.State == ConnectionState.Closed
                && !string.Equals(
                    connection.ConnectionString,
                    targetConnectionString,
                    StringComparison.Ordinal
                )
            )
            {
                connection.ConnectionString = targetConnectionString;
            }
        }

        private static void ApplyTenantSetting(DbConnection connection, Guid? tenantId)
        {
            using var command = connection.CreateCommand();
            ConfigureSettingCommand(command, tenantId);
            command.ExecuteNonQuery();
        }

        private static async Task ApplyTenantSettingAsync(
            DbConnection connection,
            Guid? tenantId,
            CancellationToken cancellationToken
        )
        {
            await using var command = connection.CreateCommand();
            ConfigureSettingCommand(command, tenantId);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        private static void ConfigureSettingCommand(DbCommand command, Guid? tenantId)
        {
            command.CommandText = "SELECT set_config('app.current_tenant_id', @tenantId, false);";
            var parameter = command.CreateParameter();
            parameter.ParameterName = "tenantId";
            parameter.Value = tenantId?.ToString() ?? string.Empty;
            command.Parameters.Add(parameter);
        }
    }

    private readonly record struct MyAnchorDateOffset(DateTimeOffset Value);

    private readonly record struct MyAnchorDateOnly(DateOnly Value);

    private readonly record struct MyAnchorDateTime(DateTime Value);

    [Retain("vc-dto", "Anchor")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000001")]
    private sealed class ConvertedDateTimeOffsetAnchorEntity
    {
        public int Id { get; set; }

        public MyAnchorDateOffset Anchor { get; set; }
    }

    [Retain("vc-dateonly", "Anchor")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000002")]
    private sealed class ConvertedDateOnlyAnchorEntity
    {
        public int Id { get; set; }

        public MyAnchorDateOnly Anchor { get; set; }
    }

    [Retain("vc-datetime", "Anchor")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000009")]
    private sealed class ConvertedDateTimeAnchorEntity
    {
        public int Id { get; set; }

        public MyAnchorDateTime Anchor { get; set; }
    }

    private sealed class ValidAnchorConverterContext(
        DbContextOptions<ValidAnchorConverterContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ConvertedDateTimeOffsetAnchorEntity>(e =>
            {
                e.ToTable("vc_dto_items");
                e.Property(x => x.Anchor)
                    .HasConversion(v => v.Value, v => new MyAnchorDateOffset(v));
            });
            modelBuilder.Entity<ConvertedDateOnlyAnchorEntity>(e =>
            {
                e.ToTable("vc_dateonly_items");
                e.Property(x => x.Anchor).HasConversion(v => v.Value, v => new MyAnchorDateOnly(v));
            });
            modelBuilder.Entity<ConvertedDateTimeAnchorEntity>(e =>
            {
                e.ToTable("vc_datetime_items");
                e.Property(x => x.Anchor).HasConversion(v => v.Value, v => new MyAnchorDateTime(v));
            });
        }
    }

    [Retain("vc-bad-str", "Anchor")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000003")]
    private sealed class StringProviderAnchorEntity
    {
        public int Id { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class InvalidAnchorConverterContext(
        DbContextOptions<InvalidAnchorConverterContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<StringProviderAnchorEntity>(e =>
            {
                e.ToTable("vc_bad_str_items");
                e.Property(x => x.Anchor)
                    .HasConversion(
                        v => v.ToString("O"),
                        s =>
                            DateTimeOffset.Parse(
                                s,
                                System.Globalization.CultureInfo.InvariantCulture
                            )
                    );
            });
        }
    }

    [Retain("exempt-base", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000004")]
    private class RetainedHierarchyBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [ExemptFromRetention("cannot opt out under retained base")]
    private sealed class ExemptDescendantEntity : RetainedHierarchyBase
    {
        public string Note { get; set; } = string.Empty;
    }

    private sealed class ExemptDescendantContext(DbContextOptions<ExemptDescendantContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<RetainedHierarchyBase>(e =>
            {
                e.ToTable("retained_hierarchy_items");
                e.HasDiscriminator<string>("Kind")
                    .HasValue<RetainedHierarchyBase>("base")
                    .HasValue<ExemptDescendantEntity>("exempt");
            });
        }
    }

    [Retain("ct-parent", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000005")]
    [RetentionTenantless]
    private sealed class CtTenantlessParent
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class CtUnmarkedIntermediate
    {
        public int Id { get; set; }

        public int ParentId { get; set; }
    }

    [Retain("ct-child", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000006")]
    private sealed class CtTenantedChild
    {
        public int Id { get; set; }

        public int? DirectParentId { get; set; }

        public int? IntermediateId { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class CrossTenancyCascadeContext(
        DbContextOptions<CrossTenancyCascadeContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<CtTenantlessParent>().ToTable("ct_tenantless_parents");
            modelBuilder.Entity<CtUnmarkedIntermediate>(e =>
            {
                e.ToTable("ct_unmarked_intermediates");
                e.HasOne<CtTenantlessParent>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
            modelBuilder.Entity<CtTenantedChild>(e =>
            {
                e.ToTable("ct_tenanted_children");
                e.HasOne<CtTenantlessParent>()
                    .WithMany()
                    .HasForeignKey(x => x.DirectParentId)
                    .OnDelete(DeleteBehavior.Cascade);
                e.HasOne<CtUnmarkedIntermediate>()
                    .WithMany()
                    .HasForeignKey(x => x.IntermediateId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
        }
    }

    [Retain("rev-parent", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000007")]
    private sealed class RevTenantedParent
    {
        public int Id { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("rev-child", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000008")]
    [RetentionTenantless]
    private sealed class RevTenantlessChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class ReverseCrossTenancyCascadeContext(
        DbContextOptions<ReverseCrossTenancyCascadeContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<RevTenantedParent>().ToTable("rev_tenanted_parents");
            modelBuilder.Entity<RevTenantlessChild>(e =>
            {
                e.ToTable("rev_tenantless_children");
                e.HasOne<RevTenantedParent>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
        }
    }

    [Retain("dual-tpt-rls-base", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000009")]
    [RetentionTenantless]
    private class DualTptRlsBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("dual-tpt-rls-derived", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000010")]
    private sealed class DualTptRlsDerived : DualTptRlsBase
    {
        public Guid TenantId { get; set; }
    }

    private sealed class DualTptRlsContext(DbContextOptions<DualTptRlsContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<DualTptRlsBase>().ToTable("dual_tpt_rls_base");
            modelBuilder.Entity<DualTptRlsDerived>().ToTable("dual_tpt_rls_derived");
        }
    }

    private abstract class DisjointSiblingTptBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("disjoint-tpt-tenantless", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000011")]
    [RetentionTenantless]
    private sealed class DisjointSiblingTenantlessTpt : DisjointSiblingTptBase;

    [Retain("disjoint-tpt-tenanted", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000012")]
    private sealed class DisjointSiblingTenantedTpt : DisjointSiblingTptBase
    {
        public Guid TenantId { get; set; }
    }

    private sealed class DisjointSiblingTptRlsContext(
        DbContextOptions<DisjointSiblingTptRlsContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<DisjointSiblingTptBase>().ToTable("disjoint_tpt_base");
            modelBuilder.Entity<DisjointSiblingTenantlessTpt>().ToTable("disjoint_tpt_tenantless");
            modelBuilder.Entity<DisjointSiblingTenantedTpt>().ToTable("disjoint_tpt_tenanted");
        }
    }

    [Retain("empty-tph-base", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000013")]
    [RetentionTenantless]
    private abstract class EmptyPartialTphBase
    {
        public int Id { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("empty-tph-sub", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000014")]
    private sealed class ConcreteTenantedTphSub : EmptyPartialTphBase
    {
        public Guid TenantId { get; set; }
    }

    [Retain("empty-tph-rls-child", "CreatedAt")]
    [RetentionEntityId("f2000000-0000-0000-0000-000000000015")]
    private sealed class EmptyTphRlsChild
    {
        public int Id { get; set; }

        public int ParentId { get; set; }

        public Guid TenantId { get; set; }

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class EmptyPartialTphRlsContext(
        DbContextOptions<EmptyPartialTphRlsContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<EmptyPartialTphBase>(e =>
            {
                e.ToTable("empty_partial_tph_items");
                e.HasDiscriminator<string>("Kind").HasValue<ConcreteTenantedTphSub>("sub");
            });
            modelBuilder.Entity<EmptyTphRlsChild>(e =>
            {
                e.ToTable("empty_tph_rls_children");
                e.HasOne<EmptyPartialTphBase>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
        }
    }
}

file static class OtherProviderExtensions
{
    public static DbContextOptionsBuilder<TContext> UseOtherProviderProbe<TContext>(
        this DbContextOptionsBuilder<TContext> builder
    )
        where TContext : DbContext
    {
        ((IDbContextOptionsBuilderInfrastructure)builder).AddOrUpdateExtension(
            new FakeOtherProviderExtension()
        );
        return builder;
    }

    private sealed class FakeOtherProviderExtension : IDbContextOptionsExtension
    {
        public DbContextOptionsExtensionInfo Info => new ExtensionInfo(this);

        public void ApplyServices(IServiceCollection services) { }

        public void Validate(IDbContextOptions options) { }

        private sealed class ExtensionInfo(FakeOtherProviderExtension extension)
            : DbContextOptionsExtensionInfo(extension)
        {
            public override bool IsDatabaseProvider => true;

            public override string LogFragment => "sqlite (unit probe)";

            public override int GetServiceProviderHashCode() => 0;

            public override bool ShouldUseSameServiceProvider(
                DbContextOptionsExtensionInfo other
            ) => other is ExtensionInfo;

            public override void PopulateDebugInfo(IDictionary<string, string> debugInfo) =>
                debugInfo["ProbeProvider"] = "sqlite";
        }
    }
}
