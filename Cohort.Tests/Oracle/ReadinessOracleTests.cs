using System.Linq.Expressions;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Cohort.Tests.Oracle;

[Collection(PostgresCollection.Name)]
public sealed class ReadinessOracleTests(PostgresContainerFixture fixture)
{
    private const string ProbeConnectionString =
        "Host=localhost;Port=5432;Database=cohort_readiness_probe;Username=probe;Password=probe";

    internal const string SharedTableName = "readiness_shared_table";
    internal const string HostTableName = "readiness_host_items";
    internal const string RenamedColumnName = "readiness_renamed_column_probe";

    private static readonly Guid _sampleEntityId = Guid.Parse(
        "11111111-1111-1111-1111-111111111111"
    );
    private static readonly Guid _sampleTenantId = Guid.Parse(
        "22222222-2222-2222-2222-222222222222"
    );
    private static readonly DateTimeOffset _sampleNow = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    // Active rows: the nine marker attributes and the tenancy enum.

    [Fact]
    public void Api_Attr_Exempt_From_Retention()
    {
        var attribute = new ExemptFromRetentionAttribute("regulatory audit log");

        attribute.Reason.Should().Be("regulatory audit log");
        typeof(ExemptFromRetentionAttribute).IsSealed.Should().BeTrue();

        var usage =
            typeof(ExemptFromRetentionAttribute).GetCustomAttribute<AttributeUsageAttribute>();
        usage.Should().NotBeNull();
        usage!.ValidOn.Should().Be(AttributeTargets.Class);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();
    }

    [Fact]
    public void Api_Attr_Retain()
    {
        var attribute = new RetainAttribute("invoices", "CreatedAt");

        attribute.Category.Should().Be("invoices");
        attribute.AnchorMember.Should().Be("CreatedAt");
        typeof(RetainAttribute).IsSealed.Should().BeTrue();

        var usage = typeof(RetainAttribute).GetCustomAttribute<AttributeUsageAttribute>();
        usage.Should().NotBeNull();
        usage!.ValidOn.Should().Be(AttributeTargets.Class);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();
    }

    [Fact]
    public void Api_Attr_Retention_Entity_Id()
    {
        var attribute = new RetentionEntityIdAttribute(_sampleEntityId.ToString());

        attribute.Id.Should().Be(_sampleEntityId.ToString());
        typeof(RetentionEntityIdAttribute).IsSealed.Should().BeTrue();

        var usage =
            typeof(RetentionEntityIdAttribute).GetCustomAttribute<AttributeUsageAttribute>();
        usage.Should().NotBeNull();
        usage!.ValidOn.Should().Be(AttributeTargets.Class);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();

        var idProperty = typeof(RetentionEntityIdAttribute).GetProperty(
            nameof(RetentionEntityIdAttribute.Id)
        );
        idProperty.Should().NotBeNull();
        idProperty!.CanWrite.Should().BeFalse();

        new RetentionEntityIdAttribute(Guid.Empty.ToString()).Id.Should().Be(Guid.Empty.ToString());
        new RetentionEntityIdAttribute("not-a-guid").Id.Should().Be("not-a-guid");
        new RetentionEntityIdAttribute("").Id.Should().Be("");
        new RetentionEntityIdAttribute("   ").Id.Should().Be("   ");
        new RetentionEntityIdAttribute(null!).Id.Should().BeNull();
    }

    [Fact]
    public void Api_Attr_Retention_Tenant()
    {
        _ = new RetentionTenantAttribute();

        var type = typeof(RetentionTenantAttribute);
        type.IsSealed.Should().BeTrue();

        var usage = type.GetCustomAttribute<AttributeUsageAttribute>();
        usage.Should().NotBeNull();
        usage!.ValidOn.Should().Be(AttributeTargets.Property);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();

        type.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Should()
            .BeEmpty();
        type.GetMethods(
                BindingFlags.Public
                    | BindingFlags.Instance
                    | BindingFlags.Static
                    | BindingFlags.DeclaredOnly
            )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public void Api_Attr_Retention_Tenantless()
    {
        _ = new RetentionTenantlessAttribute();

        var type = typeof(RetentionTenantlessAttribute);
        type.IsSealed.Should().BeTrue();

        var usage = type.GetCustomAttribute<AttributeUsageAttribute>();
        usage.Should().NotBeNull();
        usage!.ValidOn.Should().Be(AttributeTargets.Class);
        usage.Inherited.Should().BeFalse();
        usage.AllowMultiple.Should().BeFalse();

        type.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Should()
            .BeEmpty();
        type.GetMethods(
                BindingFlags.Public
                    | BindingFlags.Instance
                    | BindingFlags.Static
                    | BindingFlags.DeclaredOnly
            )
            .Should()
            .BeEmpty();
    }

    [Fact]
    public void Api_Enum_Tenancy_Mode_Multi_Tenant()
    {
        Enum.GetNames<TenancyMode>().Should().Contain("MultiTenant");

        var builder = new CohortOptionsBuilder();
        builder.MultiTenant("TenantId").Should().BeSameAs(builder);

        var options = ResolveOptions(o => o.MultiTenant("TenantId"));
        options.TenancyMode.Should().Be(TenancyMode.MultiTenant);
        options.TenantPropertyName.Should().Be("TenantId");
    }

    [Fact]
    public void Api_Enum_Tenancy_Mode_Single_Tenant()
    {
        Enum.GetNames<TenancyMode>().Should().Contain("SingleTenant");

        var builder = new CohortOptionsBuilder();
        builder.SingleTenant().Should().BeSameAs(builder);

        var options = ResolveOptions(o => o.SingleTenant());
        options.TenancyMode.Should().Be(TenancyMode.SingleTenant);
        options.TenantPropertyName.Should().BeNull();
    }

    [Fact]
    public void Api_Enum_Tenancy_Mode_Unconfigured()
    {
        Enum.GetNames<TenancyMode>().Should().Contain("Unconfigured");

        var options = ResolveOptions(_ => { });
        options.TenancyMode.Should().Be(TenancyMode.Unconfigured);
        options.TenantPropertyName.Should().BeNull();
    }

    // Active rows: the readiness slice extensions.

    [Fact]
    public void Api_Ext_Cohort_Model_Builder_Extensions_Configure_Cohort_Tables()
    {
        var modelBuilder = new ModelBuilder();

        var returned = modelBuilder.ConfigureCohortTables();

        returned.Should().BeSameAs(modelBuilder);
        modelBuilder
            .Model.GetEntityTypes()
            .Select(entityType => entityType.GetTableName())
            .Should()
            .Contain("retention_holds")
            .And.Contain("retention_runs");

        var schemaBuilder = new ModelBuilder();
        schemaBuilder.ConfigureCohortTables("cohort_probe").Should().BeSameAs(schemaBuilder);
        var defaultSchema = schemaBuilder.Model.GetDefaultSchema();
        schemaBuilder
            .Model.GetEntityTypes()
            .Select(entityType => entityType.GetSchema() ?? defaultSchema)
            .Should()
            .OnlyContain(schema => schema == "cohort_probe");
    }

    [Fact]
    public void Api_Ext_Retention_Entity_Ids_Of()
    {
        var id = RetentionEntityIds.Of<ReadinessEntityIdProbe>();

        id.Should().Be(_sampleEntityId);
    }

    [Fact]
    public async Task Api_Port_Retention_Readiness_Ensure_Ready_Async()
    {
        // Valid host without IRetentionRuleProvider: EnsureReadyAsync validates readiness inside
        // IRetentionExecutionScope with RetentionSystemWork.Readiness and installs hold guards.
        await using var database = await fixture.CreateDatabaseAsync();
        await CreateSchemaAsync(database);

        var recordingScope = new RecordingExecutionScope();
        var validServices = new ServiceCollection();
        validServices.AddDbContext<ReadinessCohortTablesContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );
        validServices.AddCohort<ReadinessCohortTablesContext>(o => o.SingleTenant());
        validServices.AddSingleton<IRetentionExecutionScope>(recordingScope);

        await using (var provider = validServices.BuildServiceProvider())
        await using (var scope = provider.CreateAsyncScope())
        {
            scope.ServiceProvider.GetService<IRetentionRuleProvider>().Should().BeNull();
            var readiness = scope.ServiceProvider.GetRequiredService<IRetentionReadiness>();

            await readiness.EnsureReadyAsync();
        }

        recordingScope
            .Contexts.Should()
            .ContainSingle(c =>
                c == new RetentionExecutionContext.System(RetentionSystemWork.Readiness)
            );

        // Verify hold-guard functions and triggers were actually installed in PostgreSQL.
        await using (var verifyConnection = new NpgsqlConnection(database.AdminConnectionString))
        {
            await verifyConnection.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                SELECT COUNT(*)
                FROM pg_catalog.pg_trigger t
                JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relname = @tableName
                  AND NOT t.tgisinternal;
                """,
                verifyConnection
            );
            cmd.Parameters.AddWithValue("tableName", HostTableName);
            Convert
                .ToInt64(
                    await cmd.ExecuteScalarAsync(),
                    System.Globalization.CultureInfo.InvariantCulture
                )
                .Should()
                .BeGreaterThanOrEqualTo(
                    2,
                    "EnsureReadyAsync installs both delete and truncate hold-guard triggers"
                );
        }

        // Misconfigured host: EnsureReadyAsync refuses with CohortReadinessException.
        var invalidServices = new ServiceCollection();
        invalidServices.AddDbContext<ReadinessNoTenantContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );
        invalidServices.AddCohort<ReadinessNoTenantContext>(o => o.MultiTenant("TenantId"));

        await using var invalidProvider = invalidServices.BuildServiceProvider();
        await using var invalidScope = invalidProvider.CreateAsyncScope();
        var invalidReadiness =
            invalidScope.ServiceProvider.GetRequiredService<IRetentionReadiness>();

        var act = () => invalidReadiness.EnsureReadyAsync();
        var exception = (await act.Should().ThrowAsync<CohortReadinessException>()).Which;
        exception
            .Errors.Should()
            .Contain(error => error.Contains("ReadinessNoTenantEntity", StringComparison.Ordinal));
    }

    // Active row: DI registration.

    [Fact]
    public async Task Api_Ext_Service_Collection_Extensions_Add_Cohort()
    {
        var services = new ServiceCollection();
        var returned = services.AddCohort<TestDbContext>(options =>
            options
                .MultiTenant("TenantId")
                .SoftDelete(SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt"))
                .Anonymise("AnonymisedAt", new ReadinessAnonymiseHook())
                .BatchSize(1234)
                .LockTimeout(TimeSpan.FromSeconds(7))
                .Schedule("0 3 * * *")
                .TimeZone("Europe/Paris")
        );

        returned.Should().BeSameAs(services);

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();

        var resolved = scope.ServiceProvider.GetRequiredService<CohortOptions>();
        resolved.TenancyMode.Should().Be(TenancyMode.MultiTenant);
        resolved.TenantPropertyName.Should().Be("TenantId");
        resolved.SoftDeleteWriter.Should().NotBeNull();
        resolved.SoftDeleteWriter!.MarkerPropertyName.Should().Be("IsDeleted");
        resolved.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        resolved.AnonymiseUpdateHook.Should().BeOfType<ReadinessAnonymiseHook>();
        resolved.BatchSize.Should().Be(1234);
        resolved.LockTimeout.Should().Be(TimeSpan.FromSeconds(7));
        resolved.Schedule.Should().Be("0 3 * * *");
        resolved.TimeZone.Should().Be("Europe/Paris");

        scope
            .ServiceProvider.GetRequiredService<TimeProvider>()
            .Should()
            .BeSameAs(TimeProvider.System);
        scope
            .ServiceProvider.GetRequiredService<IRetentionExecutionScope>()
            .Should()
            .BeSameAs(RetentionExecutionScope.Unisolated);
        scope.ServiceProvider.GetRequiredService<IRetentionHolds>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IRetentionReadiness>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IRetentionSweep>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IRetentionErasure>().Should().NotBeNull();
    }

    // Active rows: the option builder knobs.

    [Fact]
    public void Api_Opt_Anonymise()
    {
        var hook = new ReadinessAnonymiseHook();

        var builder = new CohortOptionsBuilder();
        builder.Anonymise("AnonymisedAt").Should().BeSameAs(builder);
        builder.Anonymise("AnonymisedAt", hook).Should().BeSameAs(builder);
        builder
            .Anonymise("AnonymisedAt", _ => [new ColumnAssignment.Increment("Version")])
            .Should()
            .BeSameAs(builder);

        var singleArgOptions = ResolveOptions(o => o.Anonymise("AnonymisedAt"));
        singleArgOptions.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        singleArgOptions.AnonymiseUpdateHook.Should().BeNull();

        var hookOptions = ResolveOptions(o => o.Anonymise("AnonymisedAt", hook));
        hookOptions.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        hookOptions.AnonymiseUpdateHook.Should().BeSameAs(hook);

        var nullHookOptions = ResolveOptions(o =>
            o.Anonymise("AnonymisedAt", (IAnonymiseUpdateHook?)null)
        );
        nullHookOptions.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        nullHookOptions.AnonymiseUpdateHook.Should().BeNull();

        var delegateOptions = ResolveOptions(o =>
            o.Anonymise("AnonymisedAt", _ => [new ColumnAssignment.Increment("Version")])
        );
        delegateOptions.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        delegateOptions.AnonymiseUpdateHook.Should().NotBeNull();
        delegateOptions
            .AnonymiseUpdateHook!.GetAssignments(NewAssignmentContext())
            .Should()
            .Equal(new ColumnAssignment.Increment("Version"));
    }

    [Fact]
    public void Api_Opt_Batch_Size()
    {
        ResolveOptions(o => o.BatchSize(1000)).BatchSize.Should().Be(1000);
        ResolveOptions(_ => { }).BatchSize.Should().Be(5000);
    }

    [Fact]
    public void Api_Opt_Lock_Timeout()
    {
        ResolveOptions(o => o.LockTimeout(TimeSpan.FromSeconds(10)))
            .LockTimeout.Should()
            .Be(TimeSpan.FromSeconds(10));
        ResolveOptions(_ => { }).LockTimeout.Should().Be(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public void Api_Opt_Multi_Tenant()
    {
        var builder = new CohortOptionsBuilder();
        builder.MultiTenant("TenantId").Should().BeSameAs(builder);

        var options = ResolveOptions(o => o.MultiTenant("TenantId"));
        options.TenancyMode.Should().Be(TenancyMode.MultiTenant);
        options.TenantPropertyName.Should().Be("TenantId");

        var nullPropertyName = () => new CohortOptionsBuilder().MultiTenant(null!);
        nullPropertyName.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void Api_Opt_Schedule()
    {
        ResolveOptions(o => o.Schedule("0 2 * * *")).Schedule.Should().Be("0 2 * * *");
        ResolveOptions(_ => { }).Schedule.Should().BeNull();
    }

    [Fact]
    public void Api_Opt_Single_Tenant()
    {
        var builder = new CohortOptionsBuilder();
        builder.SingleTenant().Should().BeSameAs(builder);

        var options = ResolveOptions(o => o.SingleTenant());
        options.TenancyMode.Should().Be(TenancyMode.SingleTenant);
        options.TenantPropertyName.Should().BeNull();
    }

    [Fact]
    public void Api_Opt_Soft_Delete()
    {
        var writer = SoftDeleteWriters.TimestampOnly("DeletedAt");

        var builder = new CohortOptionsBuilder();
        builder.SoftDelete(writer).Should().BeSameAs(builder);

        ResolveOptions(o => o.SoftDelete(writer)).SoftDeleteWriter.Should().BeSameAs(writer);

        var nullWriter = () => new CohortOptionsBuilder().SoftDelete(null!);
        nullWriter.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void Api_Opt_Soft_Delete_Flag_And_Timestamp()
    {
        var plain = ResolveOptions(o => o.SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt"));
        plain.SoftDeleteWriter.Should().NotBeNull();
        plain.SoftDeleteWriter!.MarkerPropertyName.Should().Be("IsDeleted");
        plain
            .SoftDeleteWriter.GetAssignments(NewAssignmentContext())
            .Should()
            .Equal(
                new ColumnAssignment.Set("IsDeleted", true),
                new ColumnAssignment.Set("DeletedAt", _sampleNow)
            );

        var withExtra = ResolveOptions(o =>
            o.SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt", _ =>
                [new ColumnAssignment.Increment("Version")]
            )
        );
        withExtra.SoftDeleteWriter.Should().NotBeNull();
        withExtra
            .SoftDeleteWriter!.GetAssignments(NewAssignmentContext())
            .Should()
            .Equal(
                new ColumnAssignment.Set("IsDeleted", true),
                new ColumnAssignment.Set("DeletedAt", _sampleNow),
                new ColumnAssignment.Increment("Version")
            );
    }

    [Fact]
    public void Api_Opt_Soft_Delete_Timestamp_Only()
    {
        var plain = ResolveOptions(o => o.SoftDeleteTimestampOnly("DeletedAt"));
        plain.SoftDeleteWriter.Should().NotBeNull();
        plain.SoftDeleteWriter!.MarkerPropertyName.Should().Be("DeletedAt");
        plain
            .SoftDeleteWriter.GetAssignments(NewAssignmentContext())
            .Should()
            .Equal(new ColumnAssignment.Set("DeletedAt", _sampleNow));

        var withExtra = ResolveOptions(o =>
            o.SoftDeleteTimestampOnly("DeletedAt", _ => [new ColumnAssignment.Increment("Version")])
        );
        withExtra.SoftDeleteWriter.Should().NotBeNull();
        withExtra
            .SoftDeleteWriter!.GetAssignments(NewAssignmentContext())
            .Should()
            .Equal(
                new ColumnAssignment.Set("DeletedAt", _sampleNow),
                new ColumnAssignment.Increment("Version")
            );
    }

    [Fact]
    public void Api_Opt_Time_Zone()
    {
        ResolveOptions(o => o.TimeZone("Europe/London")).TimeZone.Should().Be("Europe/London");
        ResolveOptions(_ => { }).TimeZone.Should().Be("UTC");
    }

    // Active rows: readiness exception and retained row types.

    [Fact]
    public void Api_Type_Cohort_Readiness_Exception()
    {
        var exception = new CohortReadinessException(
            new List<string> { "first error", "second error" }
        );

        exception.Errors.Should().BeAssignableTo<IReadOnlyList<string>>();
        exception.Errors.Should().Equal("first error", "second error");
    }

    [Fact]
    public void Api_Type_Retained_Row_For_Key()
    {
        var keyValues = new object[] { "key-1", 42 };

        var row = RetainedRow.ForKey(_sampleEntityId, _sampleTenantId, keyValues);

        row.EntityId.Should().Be(_sampleEntityId);
        row.TenantId.Should().Be(_sampleTenantId);
        row.KeyValues.Should().Equal("key-1", 42);

        keyValues[0] = "mutated";
        row.KeyValues.Should().Equal("key-1", 42);

        var equalRow = RetainedRow.ForKey(_sampleEntityId, _sampleTenantId, "key-1", 42);
        row.Should().Be(equalRow, "two RetainedRow instances with equal keys are equal by value");
        row.GetHashCode().Should().Be(equalRow.GetHashCode());

        var differentRow = RetainedRow.ForKey(_sampleEntityId, _sampleTenantId, "key-2", 42);
        row.Should().NotBe(differentRow);

        typeof(RetainedRow).IsSealed.Should().BeTrue();
        typeof(RetainedRow)
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .Should()
            .BeEmpty();
    }

    // Active rows: the readiness refusals.

    [Fact]
    public async Task Cap_Readiness_Ambiguous_Shared_Table()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessSharedTableContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessSharedTableContext>(
            services,
            o => o.SingleTenant(),
            error => error.Contains(SharedTableName, StringComparison.Ordinal),
            "readiness must name the ambiguously shared table"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Conflicting_Retain_And_Exempt()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessConflictingRetainAndExemptContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessConflictingRetainAndExemptContext>(
            services,
            o => o.SingleTenant(),
            error =>
                error.Contains(
                    "ReadinessConflictingRetainAndExemptEntity",
                    StringComparison.Ordinal
                ),
            "readiness must name the entity carrying both [Retain] and [ExemptFromRetention]"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Duplicate_Entity_Id()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessDuplicateIdContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessDuplicateIdContext>(
            services,
            o => o.SingleTenant(),
            error => error.Contains(_sampleEntityId.ToString(), StringComparison.Ordinal),
            "readiness must name the duplicated entity id"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Empty_Erasure_Subject_Kind()
    {
        new ErasureSubjectAttribute("   ").Kind.Should().Be("   ");
        new ErasureSubjectAttribute("").Kind.Should().Be("");
        new ErasureSubjectAttribute(null!).Kind.Should().BeNull();

        var services = new ServiceCollection();
        services.AddDbContext<ReadinessEmptySubjectContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessEmptySubjectContext>(
            services,
            o => o.SingleTenant(),
            error => error.Contains("ReadinessEmptySubjectEntity", StringComparison.Ordinal),
            "readiness must name the entity carrying the empty erasure subject kind"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Erasure_Subject_On_Non_Retained()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessErasureSubjectOnNonRetainedContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessErasureSubjectOnNonRetainedContext>(
            services,
            o => o.SingleTenant(),
            error =>
                error.Contains(
                    "ReadinessErasureSubjectOnNonRetainedEntity",
                    StringComparison.Ordinal
                ),
            "readiness must name the entity carrying [ErasureSubject] without [Retain]"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Insufficient_Trigger_Privileges()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await CreateSchemaAsync(database);
        var (roleName, roleConnectionString) = await CreateNoPrivilegeRoleAsync(database);

        try
        {
            var services = new ServiceCollection();
            services.AddDbContext<ReadinessCohortTablesContext>(options =>
                options.UseNpgsql(roleConnectionString)
            );

            await AssertReadinessRefusalAsync<ReadinessCohortTablesContext>(
                services,
                o => o.SingleTenant(),
                error => Regex.IsMatch(error, "privileg", RegexOptions.IgnoreCase),
                "readiness must name the missing hold-guard privileges",
                verifyReadinessScope: true
            );
        }
        finally
        {
            await DropRoleAsync(database.AdminConnectionString, database.DatabaseName, roleName);
        }
    }

    [Fact]
    public async Task Cap_Readiness_Invalid_Anonymise_Attribute()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessInvalidAnonymiseContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        var exception = await AssertReadinessRefusalAsync<ReadinessInvalidAnonymiseContext>(
            services,
            o => o.SingleTenant().Anonymise("AnonymisedAt")
        );

        exception
            .Errors.Should()
            .Contain(
                error =>
                    error.Contains("ReadinessNullLiteralAnonymiseEntity", StringComparison.Ordinal),
                "readiness must name the entity with [Anonymise(AnonymiseMethod.FixedLiteral)] and literal: null"
            );
        exception
            .Errors.Should()
            .Contain(
                error =>
                    error.Contains(
                        "ReadinessInvalidFactoryAnonymiseEntity",
                        StringComparison.Ordinal
                    ),
                "readiness must name the entity with [AnonymiseWith] whose FactoryType does not implement IAnonymiseValueFactory"
            );
    }

    [Fact]
    public async Task Cap_Readiness_Invalid_Options()
    {
        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(options => options.UseNpgsql(ProbeConnectionString));

        var exception = await AssertReadinessRefusalAsync<TestDbContext>(services, o =>
            o.SingleTenant()
                .BatchSize(0)
                .LockTimeout(TimeSpan.FromSeconds(-1))
                .Schedule("   ")
                .TimeZone("   ")
                .Anonymise("")
        );

        exception
            .Errors.Should()
            .Contain(
                error => Regex.IsMatch(error, "batch.?size", RegexOptions.IgnoreCase),
                "readiness must name invalid BatchSize <= 0"
            );
        exception
            .Errors.Should()
            .Contain(
                error => Regex.IsMatch(error, "lock.?timeout", RegexOptions.IgnoreCase),
                "readiness must name negative LockTimeout"
            );
        exception
            .Errors.Should()
            .Contain(
                error => Regex.IsMatch(error, "schedule", RegexOptions.IgnoreCase),
                "readiness must name whitespace Schedule"
            );
        exception
            .Errors.Should()
            .Contain(
                error => Regex.IsMatch(error, "time.?zone", RegexOptions.IgnoreCase),
                "readiness must name whitespace TimeZone"
            );
        exception
            .Errors.Should()
            .Contain(
                error => Regex.IsMatch(error, "anonymis", RegexOptions.IgnoreCase),
                "readiness must name empty Anonymise property name"
            );

        var multiTenantServices = new ServiceCollection();
        multiTenantServices.AddDbContext<TestDbContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<TestDbContext>(
            multiTenantServices,
            o => o.MultiTenant("   "),
            error =>
                Regex.IsMatch(error, "multi.?tenant|tenant.?property", RegexOptions.IgnoreCase),
            "readiness must name whitespace MultiTenant property name"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Missing_Configure_Cohort_Tables()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessNoCohortTablesContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessNoCohortTablesContext>(
            services,
            o => o.SingleTenant(),
            error => Regex.IsMatch(error, "configurecohorttables|table", RegexOptions.IgnoreCase),
            "readiness must name the missing Cohort table configuration"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Missing_Or_Invalid_Entity_Id()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessEntityIdIssuesContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        var exception = await AssertReadinessRefusalAsync<ReadinessEntityIdIssuesContext>(
            services,
            o => o.SingleTenant()
        );

        exception
            .Errors.Should()
            .Contain(
                error => error.Contains("ReadinessMissingEntityIdEntity", StringComparison.Ordinal),
                "readiness must name the entity whose [RetentionEntityId] is missing"
            );
        exception
            .Errors.Should()
            .Contain(
                error => error.Contains("ReadinessInvalidEntityIdEntity", StringComparison.Ordinal),
                "readiness must name the entity whose [RetentionEntityId] string is invalid"
            );
        exception
            .Errors.Should()
            .Contain(
                error =>
                    error.Contains("ReadinessEmptyGuidEntityIdEntity", StringComparison.Ordinal),
                "readiness must name the entity whose [RetentionEntityId] is Guid.Empty"
            );
    }

    [Fact]
    public async Task Cap_Readiness_Missing_Tenancy_Config()
    {
        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(options => options.UseNpgsql(ProbeConnectionString));

        await AssertReadinessRefusalAsync<TestDbContext>(
            services,
            _ => { },
            error =>
                Regex.IsMatch(
                    error,
                    "tenanc|unconfigured|singletenant|multitenant",
                    RegexOptions.IgnoreCase
                ),
            "readiness must name the missing tenancy configuration"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Missing_Tenant_Column()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessNoTenantContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessNoTenantContext>(
            services,
            o => o.MultiTenant("TenantId"),
            error => error.Contains("ReadinessNoTenantEntity", StringComparison.Ordinal),
            "readiness must name the retained entity lacking tenant configuration"
        );
    }

    [Fact]
    public async Task Cap_Readiness_No_Primary_Key()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessKeylessContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessKeylessContext>(
            services,
            o => o.SingleTenant(),
            error => error.Contains("ReadinessKeylessEntity", StringComparison.Ordinal),
            "readiness must name the keyless retained entity"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Non_DateTime_Anchor()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessAnchorContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );

        var exception = await AssertReadinessRefusalAsync<ReadinessAnchorContext>(services, o =>
            o.SingleTenant()
        );

        exception
            .Errors.Should()
            .Contain(
                error => error.Contains("ReadinessStringAnchorEntity", StringComparison.Ordinal),
                "readiness must name the entity whose anchor member is not a supported date/time type"
            );
        exception
            .Errors.Should()
            .Contain(
                error => error.Contains("ReadinessMissingAnchorEntity", StringComparison.Ordinal),
                "readiness must name the entity whose anchor member is missing"
            );
    }

    [Fact]
    public async Task Cap_Readiness_Non_Postgresql_Provider()
    {
        var services = new ServiceCollection();
        services.AddDbContext<ReadinessOtherProviderContext>(options =>
            ((IDbContextOptionsBuilderInfrastructure)options).AddOrUpdateExtension(
                new ReadinessOtherProviderExtension()
            )
        );

        await AssertReadinessRefusalAsync<ReadinessOtherProviderContext>(
            services,
            o => o.SingleTenant(),
            error => Regex.IsMatch(error, "sqlite|npgsql|provider", RegexOptions.IgnoreCase),
            "readiness must name the unsupported database provider"
        );
    }

    [Fact]
    public async Task Cap_Readiness_Postgresql_Below_15()
    {
        await using var container = new PostgreSqlBuilder("postgres:14-alpine").Build();
        await container.StartAsync();

        await using var context = new ReadinessCohortTablesContext(
            new DbContextOptionsBuilder<ReadinessCohortTablesContext>()
                .UseNpgsql(container.GetConnectionString())
                .Options
        );
        await context.Database.EnsureCreatedAsync();
        NpgsqlConnection.ClearAllPools();

        var services = new ServiceCollection();
        services.AddDbContext<ReadinessCohortTablesContext>(options =>
            options.UseNpgsql(container.GetConnectionString())
        );

        await AssertReadinessRefusalAsync<ReadinessCohortTablesContext>(
            services,
            o => o.SingleTenant(),
            error => Regex.IsMatch(error, "15|postgres|version", RegexOptions.IgnoreCase),
            "readiness must name the server version below the PostgreSQL 15 minimum",
            verifyReadinessScope: true
        );
    }

    [Fact]
    public async Task Cap_Readiness_Renamed_Cohort_Column()
    {
        await using var database = await fixture.CreateDatabaseAsync();
        await CreateSchemaAsync(database);

        var cohortTableName = await FindCohortTableNameAsync(database.AdminConnectionString);
        cohortTableName
            .Should()
            .NotBeNull("ConfigureCohortTables must map Cohort's internal tables");

        var originalColumnName = await RenameColumnAsync(
            database.AdminConnectionString,
            cohortTableName!
        );

        var services = new ServiceCollection();
        services.AddDbContext<ReadinessCohortTablesContext>(options =>
            options.UseNpgsql(database.MigratorConnectionString)
        );

        await AssertReadinessRefusalAsync<ReadinessCohortTablesContext>(
            services,
            o => o.SingleTenant(),
            error => error.Contains(originalColumnName, StringComparison.Ordinal),
            "readiness must name the altered Cohort column",
            verifyReadinessScope: true
        );
    }

    // Active rows: the pinned rulings.

    [Fact]
    public void Ruling_Api_Baseline()
    {
        var unshipped = File.ReadAllLines(TestRepoPaths.Resolve("Cohort/PublicAPI.Unshipped.txt"));

        foreach (var fragment in _publicApiFragments)
        {
            unshipped
                .Should()
                .Contain(
                    line => line.Contains(fragment, StringComparison.Ordinal),
                    $"the public API must include {fragment}"
                );
        }

        foreach (var fragment in _publicApiOmittedFragments)
        {
            unshipped
                .Should()
                .NotContain(
                    line => line.Contains(fragment, StringComparison.Ordinal),
                    $"the public API must omit {fragment}"
                );
        }

        using var rulingsDoc = JsonDocument.Parse(
            File.ReadAllText(TestRepoPaths.Resolve("docs/rulings.json"))
        );
        var baselineRuling = rulingsDoc
            .RootElement.GetProperty("rulings")
            .EnumerateArray()
            .Single(r => r.GetProperty("id").GetString() == "ruling-api-baseline");
        var rulingText = baselineRuling.GetProperty("rule").GetString()!;
        var omitsIndex = rulingText.IndexOf(" and omits ", StringComparison.Ordinal);
        omitsIndex
            .Should()
            .BeGreaterThan(0, "ruling-api-baseline must state both included and omitted symbols");
        var includedClause = rulingText[..omitsIndex];
        var omittedClause = rulingText[omitsIndex..];

        includedClause
            .Should()
            .Contain(
                "IRetentionPreview",
                "ruling-api-baseline must include IRetentionPreview in the baseline API"
            );
        includedClause
            .Should()
            .Contain(
                "IRetentionReadiness",
                "ruling-api-baseline must include IRetentionReadiness in the baseline API"
            );
        omittedClause
            .Should()
            .NotContain(
                "IRetentionPreview",
                "ruling-api-baseline must not list IRetentionPreview as omitted"
            );

        using var publicApiDoc = JsonDocument.Parse(
            File.ReadAllText(TestRepoPaths.Resolve("docs/public-api.json"))
        );
        var publicApiSymbols = publicApiDoc
            .RootElement.GetProperty("symbols")
            .EnumerateArray()
            .ToDictionary(
                entry => entry.GetProperty("symbol").GetString()!,
                entry => entry.GetProperty("slice").GetString()!,
                StringComparer.Ordinal
            );

        publicApiSymbols
            .Should()
            .ContainKey("IRetentionPreview")
            .WhoseValue.Should()
            .Be("sweep-purge");
        publicApiSymbols
            .Should()
            .ContainKey("EntityPreviewCount")
            .WhoseValue.Should()
            .Be("sweep-purge");
        publicApiSymbols
            .Should()
            .ContainKey("RetentionPreviewResult")
            .WhoseValue.Should()
            .Be("sweep-purge");
        publicApiSymbols
            .Should()
            .ContainKey("IRetentionReadiness")
            .WhoseValue.Should()
            .Be("readiness");
        publicApiSymbols.Should().ContainKey("RetentionHold").WhoseValue.Should().Be("holds");
    }

    private static readonly string[] _publicApiFragments =
    [
        "Cohort.Application.IRetentionHolds",
        "Cohort.Application.IRetentionHolds.ListActiveAsync",
        "Cohort.Application.IRetentionReadiness",
        "Cohort.Application.IRetentionReadiness.EnsureReadyAsync",
        "Cohort.Application.PlaceHoldOutcome",
        "Cohort.Application.PlaceHoldOutcome.Placed",
        "Cohort.Application.PlaceHoldOutcome.RowNotFound",
        "Cohort.Application.PlaceHoldOutcome.HoldIdInUse",
        "Cohort.Domain.RetentionHold",
        "Cohort.Application.IHostDeleteGuard",
        "Cohort.Application.HostDeleteOutcome",
        "Cohort.Application.HostDeleteOutcome.Executed",
        "Cohort.Application.HostDeleteOutcome.Protected",
        "Cohort.Application.IRetentionErasure",
        "Cohort.Application.IRetentionSweep",
        "Cohort.Application.IRetentionPreview",
        "Cohort.Domain.RetentionStrategy",
        "Cohort.Application.CohortReadinessException",
        "CohortModelBuilderExtensions.ConfigureCohortTables",
        "CohortMigrationBuilderExtensions.CreateCohortHoldGuard",
        "CohortMigrationBuilderExtensions.GuardHeldRows",
    ];

    private static readonly string[] _publicApiOmittedFragments =
    [
        "DryRun",
        "KillSwitch",
        "IRetentionRunRecovery",
        "HistoryPruningOptions",
        "IRetentionAuditObserver",
        "SweepEvent",
        "GetCapabilities",
    ];

    [Fact]
    public void Ruling_Dropped_Attributes()
    {
        var assembly = typeof(RetainAttribute).Assembly;

        var attributeNames = assembly
            .GetTypes()
            .Where(type =>
                type.IsPublic && type.IsSealed && typeof(Attribute).IsAssignableFrom(type)
            )
            .Select(type => type.Name)
            .ToList();

        attributeNames
            .Should()
            .BeEquivalentTo([
                "RetainAttribute",
                "RetentionEntityIdAttribute",
                "ExemptFromRetentionAttribute",
                "AnonymiseAttribute",
                "AnonymiseWithAttribute",
                "ErasureSubjectAttribute",
                "RetentionTenantAttribute",
                "RetentionAnonymisedAtAttribute",
                "RetentionTenantlessAttribute",
            ]);

        var dropped = assembly
            .GetTypes()
            .Select(type => type.Name)
            .Where(name =>
                name
                    is "RetentionRecordIdAttribute"
                        or "HeldWithAttribute"
                        or "HeldWithReferencingAttribute"
                        or "RetentionSoftDeleteAttribute"
                        or "RetentionDeletedAtAttribute"
            )
            .ToList();
        dropped.Should().BeEmpty();
    }

    // Active row: the tenancy ruling.

    [Fact]
    public async Task Ruling_Tenancy_Config()
    {
        var unconfiguredOptions = ResolveOptions(_ => { });
        unconfiguredOptions
            .TenancyMode.Should()
            .Be(TenancyMode.Unconfigured, "the host has made no tenancy call");
        unconfiguredOptions
            .TenantPropertyName.Should()
            .BeNull("no default tenant column name is assumed");

        var unconfiguredServices = new ServiceCollection();
        unconfiguredServices.AddDbContext<TestDbContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );
        await AssertReadinessRefusalAsync<TestDbContext>(
            unconfiguredServices,
            _ => { },
            error =>
                Regex.IsMatch(
                    error,
                    "tenanc|unconfigured|singletenant|multitenant",
                    RegexOptions.IgnoreCase
                ),
            "readiness must refuse a host with TenancyMode.Unconfigured"
        );

        var missingTenantServices = new ServiceCollection();
        missingTenantServices.AddDbContext<ReadinessNoTenantContext>(options =>
            options.UseNpgsql(ProbeConnectionString)
        );
        await AssertReadinessRefusalAsync<ReadinessNoTenantContext>(
            missingTenantServices,
            o => o.MultiTenant("TenantId"),
            error => error.Contains("ReadinessNoTenantEntity", StringComparison.Ordinal),
            "readiness must refuse a multi-tenant retained entity lacking tenant configuration"
        );
    }

    // Option-builder rows pin builder-level facts, so options resolve straight from the
    // builder: asynchronous readiness refuses TenancyMode.Unconfigured when a Cohort port runs.
    private static CohortOptions ResolveOptions(Action<CohortOptionsBuilder> configure)
    {
        var builder = new CohortOptionsBuilder();
        configure(builder);
        return builder.Build();
    }

    private static ColumnAssignmentContext NewAssignmentContext() =>
        new(typeof(ReadinessEntityIdProbe), "invoices", _sampleTenantId, _sampleNow);

    private static async Task<CohortReadinessException> AssertReadinessRefusalAsync<TContext>(
        IServiceCollection services,
        Action<CohortOptionsBuilder> configure,
        bool verifyReadinessScope = false
    )
        where TContext : DbContext
    {
        RecordingExecutionScope? recordingScope = null;
        if (verifyReadinessScope)
        {
            recordingScope = new RecordingExecutionScope();
            services.AddSingleton<IRetentionExecutionScope>(recordingScope);
        }

        services.AddCohort<TContext>(configure);
        services.AddSingleton<IRetentionRuleProvider>(new StaticRuleProvider());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

        var act = () => sweep.ExecuteAsync(RetentionSweepRequest.Untenanted());
        var exception = (await act.Should().ThrowAsync<CohortReadinessException>()).Which;

        if (recordingScope is not null)
        {
            recordingScope
                .Contexts.Should()
                .Contain(
                    new RetentionExecutionContext.System(RetentionSystemWork.Readiness),
                    "readiness validation must execute inside IRetentionExecutionScope with RetentionExecutionContext.System(RetentionSystemWork.Readiness)"
                );
        }

        return exception;
    }

    private static async Task AssertReadinessRefusalAsync<TContext>(
        IServiceCollection services,
        Action<CohortOptionsBuilder> configure,
        Expression<Func<string, bool>> errorMatch,
        string because,
        bool verifyReadinessScope = false
    )
        where TContext : DbContext
    {
        var exception = await AssertReadinessRefusalAsync<TContext>(
            services,
            configure,
            verifyReadinessScope
        );
        exception.Errors.Should().Contain(errorMatch, because);
    }

    private static async Task CreateSchemaAsync(TestPostgresDatabase database)
    {
        // Derives the model (whose OnModelCreating applies ConfigureCohortTables) and creates the
        // host and Cohort tables, so the refusal under test is the only failing readiness check.
        await using var context = new ReadinessCohortTablesContext(
            new DbContextOptionsBuilder<ReadinessCohortTablesContext>()
                .UseNpgsql(database.MigratorConnectionString)
                .Options
        );
        await context.Database.EnsureCreatedAsync();
        NpgsqlConnection.ClearAllPools();
    }

    private static async Task<string?> FindCohortTableNameAsync(string adminConnectionString)
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();

        await using var command = new NpgsqlCommand(
            $"""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'public' AND table_type = 'BASE TABLE' AND table_name <> '{HostTableName}'
            ORDER BY table_name LIMIT 1;
            """,
            connection
        );
        return await command.ExecuteScalarAsync() as string;
    }

    private static async Task<string> RenameColumnAsync(
        string adminConnectionString,
        string tableName
    )
    {
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();

        string columnName;
        await using (
            var find = new NpgsqlCommand(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = @tableName
                ORDER BY ordinal_position LIMIT 1;
                """,
                connection
            )
        )
        {
            find.Parameters.AddWithValue("tableName", tableName);
            columnName = (await find.ExecuteScalarAsync()) as string ?? string.Empty;
        }

        columnName.Should().NotBeEmpty("the Cohort table must have at least one column to rename");

        await using var rename = new NpgsqlCommand(
            $"""ALTER TABLE public."{tableName}" RENAME COLUMN "{columnName}" TO {RenamedColumnName};""",
            connection
        );
        await rename.ExecuteNonQueryAsync();
        return columnName;
    }

    private static async Task<(
        string RoleName,
        string ConnectionString
    )> CreateNoPrivilegeRoleAsync(TestPostgresDatabase database)
    {
        var roleName = $"cohort_readiness_ro_{Guid.NewGuid():N}";
        var rolePassword = Guid.NewGuid().ToString("N");

        await using (var connection = new NpgsqlConnection(database.AdminConnectionString))
        {
            await connection.OpenAsync();

            await using var create = new NpgsqlCommand(
                $"""CREATE ROLE "{roleName}" LOGIN PASSWORD '{rolePassword}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;""",
                connection
            );
            await create.ExecuteNonQueryAsync();

            await using var grant = new NpgsqlCommand(
                $"GRANT CONNECT ON DATABASE \"{database.DatabaseName}\" TO \"{roleName}\";",
                connection
            );
            await grant.ExecuteNonQueryAsync();
        }

        var builder = new NpgsqlConnectionStringBuilder(database.AdminConnectionString)
        {
            Database = database.DatabaseName,
            Username = roleName,
            Password = rolePassword,
        };

        return (roleName, builder.ConnectionString);
    }

    private static async Task DropRoleAsync(
        string adminConnectionString,
        string databaseName,
        string roleName
    )
    {
        NpgsqlConnection.ClearAllPools();
        await using var connection = new NpgsqlConnection(adminConnectionString);
        await connection.OpenAsync();

        await using var command = new NpgsqlCommand(
            $"""
            REVOKE ALL PRIVILEGES ON DATABASE "{databaseName}" FROM "{roleName}";
            DROP ROLE IF EXISTS "{roleName}";
            """,
            connection
        );
        await command.ExecuteNonQueryAsync();
        NpgsqlConnection.ClearAllPools();
    }

    private sealed class TestDbContext(DbContextOptions<TestDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.ConfigureCohortTables();
    }

    private sealed class ReadinessAnonymiseHook : IAnonymiseUpdateHook
    {
        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context) =>
            [new ColumnAssignment.Increment("Version")];
    }

    private sealed class ReadinessOtherProviderExtension : IDbContextOptionsExtension
    {
        public DbContextOptionsExtensionInfo Info => new ProbeExtensionInfo(this);

        public void ApplyServices(IServiceCollection services) { }

        public void Validate(IDbContextOptions options) { }

        private sealed class ProbeExtensionInfo(ReadinessOtherProviderExtension extension)
            : DbContextOptionsExtensionInfo(extension)
        {
            public override bool IsDatabaseProvider => true;

            public override string LogFragment => "sqlite (readiness probe)";

            public override int GetServiceProviderHashCode() => 0;

            public override bool ShouldUseSameServiceProvider(
                DbContextOptionsExtensionInfo other
            ) => other is ProbeExtensionInfo;

            public override void PopulateDebugInfo(IDictionary<string, string> debugInfo) =>
                debugInfo["ProbeProvider"] = "sqlite";
        }
    }
}

[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessEntityIdProbe;

file sealed class ReadinessSharedTableContext(DbContextOptions<ReadinessSharedTableContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessSharedTableEntityA>(entity =>
        {
            entity.ToTable(ReadinessOracleTests.SharedTableName);
            entity.Property(e => e.CreatedAt).HasColumnName("created_at_a");
        });
        modelBuilder.Entity<ReadinessSharedTableEntityB>(entity =>
        {
            entity.ToTable(ReadinessOracleTests.SharedTableName);
            entity.Property(e => e.CreatedAt).HasColumnName("created_at_b");
            entity
                .HasOne<ReadinessSharedTableEntityA>()
                .WithOne()
                .HasForeignKey<ReadinessSharedTableEntityB>(e => e.Id);
        });
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("items", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessSharedTableEntityA
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

[Retain("items", "CreatedAt")]
[RetentionEntityId("22222222-2222-2222-2222-222222222222")]
file sealed class ReadinessSharedTableEntityB
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessConflictingRetainAndExemptContext(
    DbContextOptions<ReadinessConflictingRetainAndExemptContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessConflictingRetainAndExemptEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("invoices", "CreatedAt")]
[ExemptFromRetention("conflicting readiness probe")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessConflictingRetainAndExemptEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessDuplicateIdContext(DbContextOptions<ReadinessDuplicateIdContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessDuplicateIdEntityA>();
        modelBuilder.Entity<ReadinessDuplicateIdEntityB>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessDuplicateIdEntityA
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessDuplicateIdEntityB
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessEmptySubjectContext(
    DbContextOptions<ReadinessEmptySubjectContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessEmptySubjectEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("subjects", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessEmptySubjectEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }

    [ErasureSubject("")]
    public string SubjectKey { get; set; } = string.Empty;
}

file sealed class ReadinessErasureSubjectOnNonRetainedContext(
    DbContextOptions<ReadinessErasureSubjectOnNonRetainedContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessErasureSubjectOnNonRetainedEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

file sealed class ReadinessErasureSubjectOnNonRetainedEntity
{
    public int Id { get; set; }

    [ErasureSubject("email")]
    public string Email { get; set; } = string.Empty;
}

file sealed class ReadinessInvalidAnonymiseContext(
    DbContextOptions<ReadinessInvalidAnonymiseContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessNullLiteralAnonymiseEntity>();
        modelBuilder.Entity<ReadinessInvalidFactoryAnonymiseEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("anonymise-null-literal", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessNullLiteralAnonymiseEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }

    [Anonymise(AnonymiseMethod.FixedLiteral)]
    public string? Email { get; set; }

    public DateTimeOffset? AnonymisedAt { get; set; }
}

[Retain("anonymise-invalid-factory", "CreatedAt")]
[RetentionEntityId("22222222-2222-2222-2222-222222222222")]
file sealed class ReadinessInvalidFactoryAnonymiseEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }

    [AnonymiseWith(typeof(object))]
    public string? Email { get; set; }

    public DateTimeOffset? AnonymisedAt { get; set; }
}

file sealed class ReadinessNoCohortTablesContext(
    DbContextOptions<ReadinessNoCohortTablesContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<ReadinessPlainRetainedEntity>();
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessPlainRetainedEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessEntityIdIssuesContext(
    DbContextOptions<ReadinessEntityIdIssuesContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessMissingEntityIdEntity>();
        modelBuilder.Entity<ReadinessInvalidEntityIdEntity>();
        modelBuilder.Entity<ReadinessEmptyGuidEntityIdEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("invoices", "CreatedAt")]
file sealed class ReadinessMissingEntityIdEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("not-a-guid")]
file sealed class ReadinessInvalidEntityIdEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("00000000-0000-0000-0000-000000000000")]
file sealed class ReadinessEmptyGuidEntityIdEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessNoTenantContext(DbContextOptions<ReadinessNoTenantContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessNoTenantEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessNoTenantEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessKeylessContext(DbContextOptions<ReadinessKeylessContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessKeylessEntity>().HasNoKey();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("invoices", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessKeylessEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessAnchorContext(DbContextOptions<ReadinessAnchorContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessStringAnchorEntity>();
        modelBuilder.Entity<ReadinessMissingAnchorEntity>();
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("invoices", "Anchor")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessStringAnchorEntity
{
    public int Id { get; set; }
    public string Anchor { get; set; } = string.Empty;
}

[Retain("invoices", "MissingAnchor")]
[RetentionEntityId("22222222-2222-2222-2222-222222222222")]
file sealed class ReadinessMissingAnchorEntity
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}

file sealed class ReadinessOtherProviderContext(
    DbContextOptions<ReadinessOtherProviderContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.ConfigureCohortTables();
}

file sealed class ReadinessCohortTablesContext(
    DbContextOptions<ReadinessCohortTablesContext> options
) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReadinessHostItem>().ToTable(ReadinessOracleTests.HostTableName);
        modelBuilder.ConfigureCohortTables();
    }
}

[Retain("items", "CreatedAt")]
[RetentionEntityId("11111111-1111-1111-1111-111111111111")]
file sealed class ReadinessHostItem
{
    public int Id { get; set; }
    public DateTime CreatedAt { get; set; }
}
