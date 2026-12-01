using System.Data.Common;
using System.Text.RegularExpressions;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Cohort.Tests.Modules.Registry;

public sealed class RetentionInventoryTests
{
    private const string UnreachableConnectionString =
        "Host=127.0.0.1;Port=1;Database=cohort_inventory_unreachable;Username=probe;Password=probe;Timeout=1";

    private static readonly Guid _plainEntityId = Guid.Parse(
        "c1000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _splitPrimaryId = Guid.Parse(
        "c1000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _tphBaseId = Guid.Parse("c1000000-0000-0000-0000-000000000004");
    private static readonly Guid _tphSubId = Guid.Parse("c1000000-0000-0000-0000-000000000005");
    private static readonly Guid _tptBaseId = Guid.Parse("c1000000-0000-0000-0000-000000000006");
    private static readonly Guid _tptSubId = Guid.Parse("c1000000-0000-0000-0000-000000000007");
    private static readonly Guid _tpcBaseId = Guid.Parse("c1000000-0000-0000-0000-000000000008");
    private static readonly Guid _tenantScopedId = Guid.Parse(
        "c2000000-0000-0000-0000-000000000001"
    );
    private static readonly Guid _tenantlessOnlyId = Guid.Parse(
        "c2000000-0000-0000-0000-000000000002"
    );
    private static readonly Guid _mixedScopedId = Guid.Parse(
        "c2000000-0000-0000-0000-000000000003"
    );
    private static readonly Guid _mixedTenantlessId = Guid.Parse(
        "c2000000-0000-0000-0000-000000000004"
    );

    [Fact]
    public void GetSnapshot_succeeds_with_unreachable_connection_and_zero_connection_openings()
    {
        var interceptor = new CountingConnectionInterceptor();
        using var context = CreateContext<AllShapesInventoryContext>(interceptor);
        var inventory = new EfRetentionInventory(
            new DirectDbContextAccessor(context),
            BuildOptions(o => o.SingleTenant())
        );

        var snapshot = inventory.GetSnapshot();

        snapshot.Entities.Should().NotBeEmpty();
        interceptor.OpeningCount.Should().Be(0);
    }

    [Fact]
    public void GetSnapshot_matches_EfRetentionRegistry_across_plain_table_splitting_tph_tpt_and_tpc()
    {
        using var context = CreateContext<AllShapesInventoryContext>();
        var options = BuildOptions(o => o.SingleTenant());
        var registry = EfRetentionRegistry.Build(context.Model, options);
        var inventory = new EfRetentionInventory(new DirectDbContextAccessor(context), options);

        var snapshot = inventory.GetSnapshot();

        snapshot.Entities.Should().HaveCount(7);
        snapshot
            .Entities.Select(e => e.EntityId)
            .Should()
            .BeEquivalentTo([
                _plainEntityId,
                _splitPrimaryId,
                _tphBaseId,
                _tphSubId,
                _tptBaseId,
                _tptSubId,
                _tpcBaseId,
            ]);

        foreach (var descriptor in snapshot.Entities)
        {
            registry.TryGetByEntityId(descriptor.EntityId, out var meta).Should().BeTrue();
            descriptor.ClrType.Should().Be(meta!.EntityType);
            descriptor.Category.Should().Be(meta.Category);
            descriptor.AnchorMember.Should().Be(meta.AnchorMember);
            descriptor.AnchorColumn.Should().Be(meta.AnchorColumn.ColumnName);
            descriptor
                .Tables.Should()
                .Equal(
                    meta.PhysicalTables.Select(t => new RetainedTableDescriptor(
                            t.Schema,
                            t.TableName
                        ))
                        .OrderBy(t => t.Schema, StringComparer.Ordinal)
                        .ThenBy(t => t.TableName, StringComparer.Ordinal)
                );
            descriptor
                .AnonymisedColumns.Should()
                .Equal(
                    meta.AnonymiseMembers.Select(m => m.Column.ColumnName)
                        .Distinct(StringComparer.Ordinal)
                        .Order(StringComparer.Ordinal)
                );
            descriptor
                .ErasureSubjectKinds.Should()
                .Equal(
                    meta.ErasureSubjectColumns.Select(s => s.Kind)
                        .Distinct(StringComparer.Ordinal)
                        .Order(StringComparer.Ordinal)
                );
            descriptor.SupportsErasure.Should().Be(descriptor.ErasureSubjectKinds.Count > 0);
        }

        var plain = snapshot.Entities.Single(e => e.EntityId == _plainEntityId);
        plain.AnchorMember.Should().Be(nameof(PlainRetainedRecord.RecordedAt));
        plain.AnchorColumn.Should().Be("recorded_at_utc");
        plain.Tables.Should().Equal(new RetainedTableDescriptor("app", "plain_records"));
        plain.AnonymisedColumns.Should().Equal("contact_email", "display_name");
        plain.ErasureSubjectKinds.Should().Equal("applicant", "customer");
        plain.SupportsErasure.Should().BeTrue();

        var splitPrimary = snapshot.Entities.Single(e => e.EntityId == _splitPrimaryId);
        splitPrimary.Tables.Should().Equal(new RetainedTableDescriptor("public", "split_shared"));
        splitPrimary.SupportsErasure.Should().BeFalse();

        var tphBase = snapshot.Entities.Single(e => e.EntityId == _tphBaseId);
        var tphSub = snapshot.Entities.Single(e => e.EntityId == _tphSubId);
        tphBase.Tables.Should().Equal(new RetainedTableDescriptor("public", "tph_items"));
        tphSub.Tables.Should().Equal(new RetainedTableDescriptor("public", "tph_items"));

        var tptBase = snapshot.Entities.Single(e => e.EntityId == _tptBaseId);
        var tptSub = snapshot.Entities.Single(e => e.EntityId == _tptSubId);
        tptBase
            .Tables.Should()
            .Equal(
                new RetainedTableDescriptor("public", "tpt_bases"),
                new RetainedTableDescriptor("public", "tpt_unmarked_children")
            );
        tptSub
            .Tables.Should()
            .Equal(
                new RetainedTableDescriptor("public", "tpt_bases"),
                new RetainedTableDescriptor("public", "tpt_marked_children")
            );

        var tpcBase = snapshot.Entities.Single(e => e.EntityId == _tpcBaseId);
        tpcBase
            .Tables.Should()
            .Equal(
                new RetainedTableDescriptor("alpha", "tpc_a_rows"),
                new RetainedTableDescriptor("public", "tpc_b_rows")
            );
    }

    [Fact]
    public void GetSnapshot_derives_tenancy_scope_and_category_RequiresTenant_for_single_and_multi_tenant()
    {
        using var context = CreateContext<TenancyInventoryContext>();

        var singleTenantSnapshot = new EfRetentionInventory(
            new DirectDbContextAccessor(context),
            BuildOptions(o => o.SingleTenant())
        ).GetSnapshot();

        singleTenantSnapshot
            .Entities.Should()
            .OnlyContain(e => e.Tenancy == RetentionTenancyScope.Tenantless);
        singleTenantSnapshot.Categories.Should().OnlyContain(c => !c.RequiresTenant);

        var multiTenantSnapshot = new EfRetentionInventory(
            new DirectDbContextAccessor(context),
            BuildOptions(o => o.MultiTenant("TenantId"))
        ).GetSnapshot();

        multiTenantSnapshot
            .Entities.Single(e => e.EntityId == _tenantScopedId)
            .Tenancy.Should()
            .Be(RetentionTenancyScope.TenantScoped);
        multiTenantSnapshot
            .Entities.Single(e => e.EntityId == _tenantlessOnlyId)
            .Tenancy.Should()
            .Be(RetentionTenancyScope.Tenantless);
        multiTenantSnapshot
            .Entities.Single(e => e.EntityId == _mixedScopedId)
            .Tenancy.Should()
            .Be(RetentionTenancyScope.TenantScoped);
        multiTenantSnapshot
            .Entities.Single(e => e.EntityId == _mixedTenantlessId)
            .Tenancy.Should()
            .Be(RetentionTenancyScope.Tenantless);

        multiTenantSnapshot
            .Categories.Single(c => c.Category == "scoped-only")
            .RequiresTenant.Should()
            .BeTrue();
        multiTenantSnapshot
            .Categories.Single(c => c.Category == "tenantless-only")
            .RequiresTenant.Should()
            .BeFalse();
        multiTenantSnapshot
            .Categories.Single(c => c.Category == "mixed")
            .RequiresTenant.Should()
            .BeTrue();
    }

    [Fact]
    public void GetSnapshot_discovers_exempt_entities_and_excludes_unmarked_owned_and_cohort_internal_tables()
    {
        using var context = CreateContext<ExemptAndExclusionsContext>();
        var snapshot = new EfRetentionInventory(
            new DirectDbContextAccessor(context),
            BuildOptions(o => o.SingleTenant())
        ).GetSnapshot();

        snapshot.Entities.Should().ContainSingle(e => e.ClrType == typeof(PlainRetainedRecord));

        snapshot.ExemptEntities.Should().HaveCount(2);

        var abstractExempt = snapshot.ExemptEntities.Single(e =>
            e.ClrType == typeof(UnmappedAbstractExemptBase)
        );
        abstractExempt.Reason.Should().Be("Abstract base with no own table");
        abstractExempt.Tables.Should().BeEmpty();

        var mappedExempt = snapshot.ExemptEntities.Single(e =>
            e.ClrType == typeof(MappedExemptReference)
        );
        mappedExempt.Reason.Should().Be("Static reference catalog");
        mappedExempt
            .Tables.Should()
            .Equal(new RetainedTableDescriptor("refdata", "exempt_reference"));

        var allReportedClrTypes = snapshot
            .Entities.Select(e => e.ClrType)
            .Concat(snapshot.ExemptEntities.Select(e => e.ClrType))
            .ToArray();

        allReportedClrTypes.Should().NotContain(typeof(UnmarkedScratchEntity));
        allReportedClrTypes.Should().NotContain(typeof(OwnedAddress));
        allReportedClrTypes
            .Should()
            .NotContain(typeof(CohortTableSchema.CohortRetentionHoldRecord));
        allReportedClrTypes.Should().NotContain(typeof(CohortTableSchema.CohortRetentionRunRecord));
        allReportedClrTypes
            .Should()
            .NotContain(typeof(CohortTableSchema.CohortRetentionRunEntitySummaryRecord));
        allReportedClrTypes
            .Should()
            .NotContain(typeof(CohortTableSchema.CohortRetentionRunRowRecord));
    }

    [Fact]
    public void GetSnapshot_orders_categories_entities_tables_and_exempt_entities_deterministically()
    {
        using var context = CreateContext<DeterministicOrderingContext>();
        var snapshot = new EfRetentionInventory(
            new DirectDbContextAccessor(context),
            BuildOptions(o => o.SingleTenant())
        ).GetSnapshot();

        snapshot.Categories.Select(c => c.Category).Should().Equal("alpha", "zeta");

        snapshot
            .Entities.Select(e => e.ClrType)
            .Should()
            .Equal(
                typeof(AlphaOrderingEntity),
                typeof(MiddleOrderingEntity),
                typeof(ZetaOrderingEntity)
            );

        snapshot
            .Categories.Single(c => c.Category == "alpha")
            .Entities.Select(e => e.ClrType)
            .Should()
            .Equal(typeof(AlphaOrderingEntity), typeof(ZetaOrderingEntity));

        snapshot
            .ExemptEntities.Select(e => e.ClrType)
            .Should()
            .Equal(typeof(AlphaExemptEntity), typeof(ZetaExemptEntity));

        var orderedEntity = snapshot.Entities.Single(e => e.ClrType == typeof(AlphaOrderingEntity));
        orderedEntity.AnonymisedColumns.Should().Equal("a_col", "z_col");
        orderedEntity.ErasureSubjectKinds.Should().Equal("alpha_subject", "zeta_subject");
    }

    [Fact]
    public void GetSnapshot_throws_CohortReadinessException_for_invalid_provider_options_or_model_without_opening_connection()
    {
        // 1. Non-Postgres provider detected via IDbContextOptions before DbContext construction.
        var probeOptions = new DbContextOptionsBuilder<PlainModelContext>()
            .UseInventoryOtherProviderProbe()
            .Options;
        var optionsOnlyInventory = new EfRetentionInventory(
            new OptionsOnlyDbContextAccessor(probeOptions),
            BuildOptions(o => o.SingleTenant())
        );

        var providerEx = optionsOnlyInventory
            .Invoking(i => i.GetSnapshot())
            .Should()
            .Throw<CohortReadinessException>()
            .Which;
        providerEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "sqlite|npgsql|provider", RegexOptions.IgnoreCase));

        // 2. Non-Postgres / unconfigured provider detected via DbContext when
        // GetDbContextOptions() returns null.
        using var unconfiguredProviderContext = new UnconfiguredProviderDbContext();
        var contextProviderEx = new EfRetentionInventory(
            new DirectDbContextAccessor(unconfiguredProviderContext),
            BuildOptions(o => o.SingleTenant())
        )
            .Invoking(i => i.GetSnapshot())
            .Should()
            .Throw<CohortReadinessException>()
            .Which;
        contextProviderEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "npgsql|provider", RegexOptions.IgnoreCase));

        // 3. Invalid CohortOptions with unreachable Npgsql connection.
        var optionsInterceptor = new CountingConnectionInterceptor();
        using var validContext = CreateContext<PlainModelContext>(optionsInterceptor);
        var optionsEx = new EfRetentionInventory(
            new DirectDbContextAccessor(validContext),
            BuildOptions(o => o.BatchSize(0))
        )
            .Invoking(i => i.GetSnapshot())
            .Should()
            .Throw<CohortReadinessException>()
            .Which;
        optionsEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "unconfigured", RegexOptions.IgnoreCase));
        optionsEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "batch.?size", RegexOptions.IgnoreCase));
        optionsInterceptor.OpeningCount.Should().Be(0);

        // 4. Invalid EF model (missing [RetentionEntityId] and conflicting [Retain] +
        // [ExemptFromRetention]).
        var modelInterceptor = new CountingConnectionInterceptor();
        using var invalidContext = CreateContext<InvalidModelContext>(modelInterceptor);
        var modelEx = new EfRetentionInventory(
            new DirectDbContextAccessor(invalidContext),
            BuildOptions(o => o.SingleTenant())
        )
            .Invoking(i => i.GetSnapshot())
            .Should()
            .Throw<CohortReadinessException>()
            .Which;
        modelEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "RetentionEntityId", RegexOptions.IgnoreCase));
        modelEx
            .Errors.Should()
            .Contain(e => Regex.IsMatch(e, "ExemptFromRetention", RegexOptions.IgnoreCase));
        modelInterceptor.OpeningCount.Should().Be(0);
    }

    [Fact]
    public void AddCohort_wires_IRetentionInventory_without_rule_provider_and_caches_snapshot_across_scopes()
    {
        var interceptor = new CountingConnectionInterceptor();
        var services = new ServiceCollection();
        services.AddDbContext<PlainModelContext>(builder =>
            builder.UseNpgsql(UnreachableConnectionString).AddInterceptors(interceptor)
        );
        services.AddCohort<PlainModelContext>(o => o.SingleTenant());

        using var provider = services.BuildServiceProvider();

        RetentionInventorySnapshot firstSnapshot;
        using (var scope1 = provider.CreateScope())
        {
            scope1.ServiceProvider.GetService<IRetentionRuleProvider>().Should().BeNull();
            var inventory1 = scope1.ServiceProvider.GetRequiredService<IRetentionInventory>();
            firstSnapshot = inventory1.GetSnapshot();
        }

        RetentionInventorySnapshot secondSnapshot;
        using (var scope2 = provider.CreateScope())
        {
            var inventory2 = scope2.ServiceProvider.GetRequiredService<IRetentionInventory>();
            secondSnapshot = inventory2.GetSnapshot();
        }

        secondSnapshot.Should().BeSameAs(firstSnapshot);
        firstSnapshot.Entities.Should().ContainSingle(e => e.EntityId == _plainEntityId);
        interceptor.OpeningCount.Should().Be(0);

        // Distinct CohortOptions produces a separate cached snapshot for the same IModel.
        using var sharedModelContext = CreateContext<PlainModelContext>();
        var sharedCache = new CohortInventoryCache();
        var optionsA = BuildOptions(o => o.SingleTenant());
        var optionsB = BuildOptions(o => o.SingleTenant());

        var snapA = new EfRetentionInventory(
            new DirectDbContextAccessor(sharedModelContext),
            optionsA,
            sharedCache
        ).GetSnapshot();
        var snapARepeat = new EfRetentionInventory(
            new DirectDbContextAccessor(sharedModelContext),
            optionsA,
            sharedCache
        ).GetSnapshot();
        var snapB = new EfRetentionInventory(
            new DirectDbContextAccessor(sharedModelContext),
            optionsB,
            sharedCache
        ).GetSnapshot();

        snapARepeat.Should().BeSameAs(snapA);
        snapB.Should().NotBeSameAs(snapA);
    }

    private static TContext CreateContext<TContext>(DbConnectionInterceptor? interceptor = null)
        where TContext : DbContext
    {
        var builder = new DbContextOptionsBuilder<TContext>().UseNpgsql(
            UnreachableConnectionString
        );
        if (interceptor is not null)
        {
            builder.AddInterceptors(interceptor);
        }

        return (TContext)Activator.CreateInstance(typeof(TContext), builder.Options)!;
    }

    private static CohortOptions BuildOptions(Action<CohortOptionsBuilder> configure)
    {
        var builder = new CohortOptionsBuilder();
        configure(builder);
        return builder.Build();
    }

    private sealed class CountingConnectionInterceptor : DbConnectionInterceptor
    {
        private int _openingCount;

        public int OpeningCount => Volatile.Read(ref _openingCount);

        public override InterceptionResult ConnectionOpening(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            Interlocked.Increment(ref _openingCount);
            return base.ConnectionOpening(connection, eventData, result);
        }

        public override ValueTask<InterceptionResult> ConnectionOpeningAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _openingCount);
            return base.ConnectionOpeningAsync(connection, eventData, result, cancellationToken);
        }
    }

    private sealed class DirectDbContextAccessor(DbContext dbContext) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => dbContext;
    }

    private sealed class OptionsOnlyDbContextAccessor(IDbContextOptions contextOptions)
        : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() =>
            throw new InvalidOperationException(
                "DbContext must not be constructed when IDbContextOptions fails provider validation."
            );

        public IDbContextOptions? GetDbContextOptions() => contextOptions;
    }

    private sealed class UnconfiguredProviderDbContext : DbContext;

    [Retain("plain-cat", nameof(RecordedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000001")]
    private sealed class PlainRetainedRecord
    {
        public Guid Id { get; set; }
        public DateTime RecordedAt { get; set; }

        [Anonymise(AnonymiseMethod.EmptyString)]
        public string DisplayName { get; set; } = string.Empty;

        [Anonymise(AnonymiseMethod.Null)]
        public string? ContactEmail { get; set; }

        [ErasureSubject("customer")]
        public Guid CustomerId { get; set; }

        [ErasureSubject("applicant")]
        public Guid ApplicantId { get; set; }

        [ErasureSubject("customer")]
        public Guid SecondaryCustomerId { get; set; }
    }

    [Retain("split-cat", nameof(CreatedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000002")]
    private sealed class SplitPrimaryEntity
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
        public SplitDetailEntity? Detail { get; set; }
    }

    private sealed class SplitDetailEntity
    {
        public Guid Id { get; set; }
        public DateTime UpdatedAt { get; set; }
    }

    [Retain("tph-cat", nameof(CreatedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000004")]
    private class TphBaseItem
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("tph-sub-cat", nameof(CreatedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000005")]
    private sealed class TphSubItem : TphBaseItem
    {
        public string? Extra { get; set; }
    }

    [Retain("tpt-cat", nameof(CreatedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000006")]
    private class TptBaseItem
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    private sealed class TptUnmarkedChildItem : TptBaseItem
    {
        public string? Notes { get; set; }
    }

    [Retain("tpt-sub-cat", nameof(CreatedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000007")]
    private sealed class TptMarkedChildItem : TptBaseItem
    {
        public string? Detail { get; set; }
    }

    [Retain("tpc-cat", nameof(CreatedAt))]
    [RetentionEntityId("c1000000-0000-0000-0000-000000000008")]
    private abstract class TpcBaseItem
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    private sealed class TpcChildB : TpcBaseItem
    {
        public string? Code { get; set; }
    }

    private sealed class TpcChildA : TpcBaseItem
    {
        public string? Label { get; set; }
    }

    private sealed class AllShapesInventoryContext(
        DbContextOptions<AllShapesInventoryContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();

            modelBuilder.Entity<PlainRetainedRecord>(e =>
            {
                e.ToTable("plain_records", "app");
                e.HasKey(x => x.Id);
                e.Property(x => x.RecordedAt).HasColumnName("recorded_at_utc");
                e.Property(x => x.DisplayName).HasColumnName("display_name");
                e.Property(x => x.ContactEmail).HasColumnName("contact_email");
            });

            modelBuilder.Entity<SplitPrimaryEntity>(e =>
            {
                e.ToTable("split_shared");
                e.HasKey(x => x.Id);
                e.HasOne(x => x.Detail).WithOne().HasForeignKey<SplitDetailEntity>(x => x.Id);
            });

            modelBuilder.Entity<SplitDetailEntity>(e =>
            {
                e.ToTable("split_shared");
                e.HasKey(x => x.Id);
            });

            modelBuilder.Entity<TphBaseItem>(e =>
            {
                e.ToTable("tph_items");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TphSubItem>();

            modelBuilder.Entity<TptBaseItem>(e =>
            {
                e.ToTable("tpt_bases");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TptUnmarkedChildItem>(e => e.ToTable("tpt_unmarked_children"));
            modelBuilder.Entity<TptMarkedChildItem>(e => e.ToTable("tpt_marked_children"));

            modelBuilder.Entity<TpcBaseItem>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TpcChildB>(e => e.ToTable("tpc_b_rows", "public"));
            modelBuilder.Entity<TpcChildA>(e => e.ToTable("tpc_a_rows", "alpha"));
        }
    }

    [Retain("scoped-only", nameof(CreatedAt))]
    [RetentionEntityId("c2000000-0000-0000-0000-000000000001")]
    private sealed class TenantScopedEntity
    {
        public Guid Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("tenantless-only", nameof(CreatedAt))]
    [RetentionEntityId("c2000000-0000-0000-0000-000000000002")]
    [RetentionTenantless]
    private sealed class TenantlessOnlyEntity
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("mixed", nameof(CreatedAt))]
    [RetentionEntityId("c2000000-0000-0000-0000-000000000003")]
    private sealed class MixedScopedEntity
    {
        public Guid Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("mixed", nameof(CreatedAt))]
    [RetentionEntityId("c2000000-0000-0000-0000-000000000004")]
    [RetentionTenantless]
    private sealed class MixedTenantlessEntity
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    private sealed class TenancyInventoryContext(DbContextOptions<TenancyInventoryContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TenantScopedEntity>(e =>
            {
                e.ToTable("tenant_scoped");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TenantlessOnlyEntity>(e =>
            {
                e.ToTable("tenantless_only");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MixedScopedEntity>(e =>
            {
                e.ToTable("mixed_scoped");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MixedTenantlessEntity>(e =>
            {
                e.ToTable("mixed_tenantless");
                e.HasKey(x => x.Id);
            });
        }
    }

    [ExemptFromRetention("Static reference catalog")]
    private sealed class MappedExemptReference
    {
        public Guid Id { get; set; }
        public string Code { get; set; } = string.Empty;
    }

    [ExemptFromRetention("Abstract base with no own table")]
    private abstract class UnmappedAbstractExemptBase
    {
        public Guid Id { get; set; }
    }

    private sealed class UnmappedAbstractExemptChild : UnmappedAbstractExemptBase
    {
        public string Value { get; set; } = string.Empty;
    }

    private sealed class OwnedAddress
    {
        public string Line1 { get; set; } = string.Empty;
    }

    private sealed class UnmarkedScratchEntity
    {
        public Guid Id { get; set; }
        public OwnedAddress Address { get; set; } = new();
    }

    private sealed class ExemptAndExclusionsContext(
        DbContextOptions<ExemptAndExclusionsContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<PlainRetainedRecord>(e =>
            {
                e.ToTable("plain_records");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MappedExemptReference>(e =>
            {
                e.ToTable("exempt_reference", "refdata");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<UnmappedAbstractExemptBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<UnmappedAbstractExemptChild>(e => e.ToTable("exempt_tpc_children"));
            modelBuilder.Entity<UnmarkedScratchEntity>(e =>
            {
                e.ToTable("unmarked_scratch");
                e.HasKey(x => x.Id);
                e.OwnsOne(x => x.Address);
            });
        }
    }

    [Retain("alpha", nameof(CreatedAt))]
    [RetentionEntityId("c3000000-0000-0000-0000-000000000001")]
    private sealed class ZetaOrderingEntity
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("alpha", nameof(CreatedAt))]
    [RetentionEntityId("c3000000-0000-0000-0000-000000000002")]
    private sealed class AlphaOrderingEntity
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? ZCol { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? ACol { get; set; }

        [ErasureSubject("zeta_subject")]
        public Guid ZetaSubjectId { get; set; }

        [ErasureSubject("alpha_subject")]
        public Guid AlphaSubjectId { get; set; }
    }

    [Retain("zeta", nameof(CreatedAt))]
    [RetentionEntityId("c3000000-0000-0000-0000-000000000003")]
    private sealed class MiddleOrderingEntity
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [ExemptFromRetention("Zeta exemption")]
    private sealed class ZetaExemptEntity
    {
        public Guid Id { get; set; }
    }

    [ExemptFromRetention("Alpha exemption")]
    private sealed class AlphaExemptEntity
    {
        public Guid Id { get; set; }
    }

    private sealed class DeterministicOrderingContext(
        DbContextOptions<DeterministicOrderingContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();

            modelBuilder.Entity<ZetaOrderingEntity>(e =>
            {
                e.ToTable("zeta_ordering");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MiddleOrderingEntity>(e =>
            {
                e.ToTable("middle_ordering");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<AlphaOrderingEntity>(e =>
            {
                e.ToTable("alpha_ordering");
                e.HasKey(x => x.Id);
                e.Property(x => x.ZCol).HasColumnName("z_col");
                e.Property(x => x.ACol).HasColumnName("a_col");
            });
            modelBuilder.Entity<ZetaExemptEntity>(e =>
            {
                e.ToTable("zeta_exempt");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<AlphaExemptEntity>(e =>
            {
                e.ToTable("alpha_exempt");
                e.HasKey(x => x.Id);
            });
        }
    }

    private sealed class PlainModelContext(DbContextOptions<PlainModelContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<PlainRetainedRecord>(e =>
            {
                e.ToTable("plain_records");
                e.HasKey(x => x.Id);
            });
        }
    }

    [Retain("invalid-cat", nameof(CreatedAt))]
    private sealed class MissingEntityIdRecord
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    [Retain("conflict-cat", nameof(CreatedAt))]
    [RetentionEntityId("c4000000-0000-0000-0000-000000000001")]
    [ExemptFromRetention("Conflicting exemption")]
    private sealed class ConflictingRetainAndExemptRecord
    {
        public Guid Id { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    private sealed class InvalidModelContext(DbContextOptions<InvalidModelContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MissingEntityIdRecord>(e =>
            {
                e.ToTable("missing_entity_id");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<ConflictingRetainAndExemptRecord>(e =>
            {
                e.ToTable("conflicting_record");
                e.HasKey(x => x.Id);
            });
        }
    }
}

file static class InventoryProviderProbeExtensions
{
    public static DbContextOptionsBuilder<TContext> UseInventoryOtherProviderProbe<TContext>(
        this DbContextOptionsBuilder<TContext> builder
    )
        where TContext : DbContext
    {
        ((IDbContextOptionsBuilderInfrastructure)builder).AddOrUpdateExtension(
            new FakeInventoryOtherProviderExtension()
        );
        return builder;
    }

    private sealed class FakeInventoryOtherProviderExtension : IDbContextOptionsExtension
    {
        public DbContextOptionsExtensionInfo Info => new ExtensionInfo(this);

        public void ApplyServices(IServiceCollection services) { }

        public void Validate(IDbContextOptions options) { }

        private sealed class ExtensionInfo(FakeInventoryOtherProviderExtension extension)
            : DbContextOptionsExtensionInfo(extension)
        {
            public override bool IsDatabaseProvider => true;

            public override string LogFragment => "sqlite (inventory unit probe)";

            public override int GetServiceProviderHashCode() => 0;

            public override bool ShouldUseSameServiceProvider(
                DbContextOptionsExtensionInfo other
            ) => other is ExtensionInfo;

            public override void PopulateDebugInfo(IDictionary<string, string> debugInfo) =>
                debugInfo["ProbeProvider"] = "sqlite";
        }
    }
}
