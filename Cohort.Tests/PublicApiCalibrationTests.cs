using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Cohort.Tests;

public sealed class PublicApiCalibrationTests
{
    private static readonly Guid _sampleEntityId = Guid.Parse(
        "11111111-1111-1111-1111-111111111111"
    );
    private static readonly Guid _sampleTenantId = Guid.Parse(
        "22222222-2222-2222-2222-222222222222"
    );
    private static readonly Guid _sampleHoldId = Guid.Parse("33333333-3333-3333-3333-333333333333");
    private static readonly DateTimeOffset _sampleNow = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public void ElevenMarkerAttributes_CanBeConstructedAndRead()
    {
        var retain = new RetainAttribute("invoices", "CreatedAt");
        retain.Category.Should().Be("invoices");
        retain.AnchorMember.Should().Be("CreatedAt");

        var entityId = new RetentionEntityIdAttribute(_sampleEntityId.ToString());
        entityId.Id.Should().Be(_sampleEntityId);

        var exempt = new ExemptFromRetentionAttribute("regulatory audit log");
        exempt.Reason.Should().Be("regulatory audit log");

        var anonymise = new AnonymiseAttribute(AnonymiseMethod.FixedLiteral, "[redacted]");
        anonymise.Method.Should().Be(AnonymiseMethod.FixedLiteral);
        anonymise.Literal.Should().Be("[redacted]");

        var anonymiseWith = new AnonymiseWithAttribute(typeof(FakeAnonymiseValueFactory));
        anonymiseWith.FactoryType.Should().Be<FakeAnonymiseValueFactory>();

        var subject = new ErasureSubjectAttribute("user");
        subject.Kind.Should().Be("user");

        var whitespaceSubject = new ErasureSubjectAttribute("   ");
        whitespaceSubject.Kind.Should().Be("   ");

        _ = new RetentionTenantAttribute();
        _ = new RetentionSoftDeleteAttribute();
        _ = new RetentionDeletedAtAttribute();
        _ = new RetentionAnonymisedAtAttribute();
        _ = new RetentionTenantlessAttribute();
    }

    [Fact]
    public void PublicEnums_ExposePinnedMembers()
    {
        Enum.GetNames<AnonymiseMethod>()
            .Should()
            .BeEquivalentTo(["Null", "EmptyString", "FixedLiteral"]);
        Enum.GetNames<RetentionStrategy>()
            .Should()
            .BeEquivalentTo(["Purge", "SoftDelete", "Anonymise"]);
        Enum.GetNames<PlaceHoldOutcome>()
            .Should()
            .BeEquivalentTo(["Placed", "RowNotFound", "HoldIdInUse"]);
        Enum.GetNames<AnonymiseFactoryExecutionMode>()
            .Should()
            .BeEquivalentTo(["Static", "PerRow", "PerRowWithOriginalValue"]);
        Enum.GetNames<HostDeleteOutcome>().Should().BeEquivalentTo(["Executed", "Protected"]);
        Enum.GetNames<RetentionSystemWork>()
            .Should()
            .BeEquivalentTo(["Readiness", "TenantlessPass"]);
        Enum.GetNames<ErasureTransaction>().Should().BeEquivalentTo(["Owned", "Caller"]);
        Enum.GetNames<TenancyMode>()
            .Should()
            .BeEquivalentTo(["Unconfigured", "SingleTenant", "MultiTenant"]);
    }

    [Fact]
    public void PureValueTypes_ConstructAndPreserveValues()
    {
        var row = RetainedRow.ForKey(_sampleEntityId, _sampleTenantId, "k1", 42);
        row.EntityId.Should().Be(_sampleEntityId);
        row.TenantId.Should().Be(_sampleTenantId);
        row.KeyValues.Should().Equal("k1", 42);

        var defaultTenant = new TenantContext(_sampleTenantId);
        defaultTenant.Id.Should().Be(_sampleTenantId);
        defaultTenant.Jurisdiction.Should().BeNull();
        defaultTenant.Tags.Should().BeEmpty();

        var taggedTenant = new TenantContext(
            _sampleTenantId,
            "GB",
            new Dictionary<string, string> { ["tier"] = "enterprise" }
        );
        taggedTenant.Jurisdiction.Should().Be("GB");
        taggedTenant.Tags.Should().ContainKey("tier").WhoseValue.Should().Be("enterprise");

        RetentionPeriod.Zero.Should().Be(new RetentionPeriod(0, 0, 0));
        RetentionPeriod.FromDays(30).Should().Be(new RetentionPeriod(0, 0, 30));
        RetentionPeriod.FromMonths(6).Should().Be(new RetentionPeriod(0, 6, 0));
        RetentionPeriod.FromYears(7).Should().Be(new RetentionPeriod(7, 0, 0));

        var tenantedSweep = RetentionSweepRequest.Tenanted(taggedTenant, _sampleNow);
        tenantedSweep.Tenant.Should().Be(taggedTenant);
        tenantedSweep.At.Should().Be(_sampleNow);

        var untenantedSweep = RetentionSweepRequest.Untenanted(_sampleNow);
        untenantedSweep.At.Should().Be(_sampleNow);

        var scope = ErasureScope.For("user", "subject-42");
        scope.Kind.Should().Be("user");
        scope.Subject.Should().Be("subject-42");

        var tenantedErasure = RetentionErasureRequest.Tenanted(
            taggedTenant,
            scope,
            _sampleNow,
            ErasureTransaction.Caller
        );
        tenantedErasure.Tenant.Should().Be(taggedTenant);
        tenantedErasure.Scope.Should().Be(scope);
        tenantedErasure.At.Should().Be(_sampleNow);
        tenantedErasure.Transaction.Should().Be(ErasureTransaction.Caller);

        var untenantedErasure = RetentionErasureRequest.Untenanted(scope, _sampleNow);
        untenantedErasure.Scope.Should().Be(scope);
        untenantedErasure.At.Should().Be(_sampleNow);
        untenantedErasure.Transaction.Should().Be(ErasureTransaction.Owned);

        var readinessException = new CohortReadinessException(["err-1", "err-2"]);
        readinessException.Errors.Should().Equal("err-1", "err-2");

        var executionTenant = new RetentionExecutionContext.Tenant(_sampleTenantId);
        executionTenant.TenantId.Should().Be(_sampleTenantId);

        var executionSystem = new RetentionExecutionContext.System(RetentionSystemWork.Readiness);
        executionSystem.Work.Should().Be(RetentionSystemWork.Readiness);

        var holdRequest = new PlaceHoldRequest(_sampleHoldId, row, "litigation", _sampleNow);
        holdRequest.HoldId.Should().Be(_sampleHoldId);

        var hold = new RetentionHold(
            _sampleHoldId,
            _sampleEntityId,
            "k1",
            _sampleTenantId,
            "litigation",
            _sampleNow,
            null,
            null
        );
        hold.RecordKey.Should().Be("k1");

        var rule = new RetentionRule(
            RetentionPeriod.FromYears(7),
            RetentionStrategy.Purge,
            RetentionPeriod.FromYears(1)
        );
        rule.LegalMin.Should().Be(RetentionPeriod.FromYears(1));

        var resolutionContext = new RetentionResolutionContext(
            "invoices",
            taggedTenant,
            _sampleNow
        );
        resolutionContext.Category.Should().Be("invoices");

        var sweepCount = new EntitySweepCount(
            typeof(SampleRetainedEntity),
            "invoices",
            _sampleTenantId,
            RetentionStrategy.Purge,
            1,
            2,
            3,
            4,
            5,
            6,
            7
        );
        var sweepResult = new RetentionSweepResult(
            Guid.NewGuid(),
            _sampleNow,
            _sampleNow,
            [sweepCount],
            []
        );
        sweepResult.Counts.Should().ContainSingle().Which.Should().Be(sweepCount);

        var erasureResult = new ErasureResult(
            Guid.NewGuid(),
            _sampleNow,
            _sampleNow,
            scope,
            [sweepCount],
            [],
            true
        );
        erasureResult.Complete.Should().BeTrue();

        var anonymiseContext = new AnonymiseValueContext(
            typeof(SampleRetainedEntity),
            "Email",
            "a@b.example",
            _sampleNow,
            _sampleTenantId
        );
        anonymiseContext.MemberName.Should().Be("Email");

        var stepContext = new RetirementStepContext(
            Guid.NewGuid(),
            "invoices",
            RetentionStrategy.SoftDelete,
            _sampleTenantId,
            _sampleNow
        );
        stepContext.Strategy.Should().Be(RetentionStrategy.SoftDelete);
    }

    [Fact]
    public void SoftDeleteWritersAndColumnAssignments_ProduceExpectedAssignments()
    {
        var context = new ColumnAssignmentContext(
            typeof(SampleRetainedEntity),
            "invoices",
            _sampleTenantId,
            _sampleNow
        );

        var set = new ColumnAssignment.Set("DeletedBy", "cohort");
        set.PropertyName.Should().Be("DeletedBy");
        set.Value.Should().Be("cohort");

        var defaultIncrement = new ColumnAssignment.Increment("Version");
        defaultIncrement.PropertyName.Should().Be("Version");
        defaultIncrement.Delta.Should().Be(1);

        var customIncrement = new ColumnAssignment.Increment("Version", 3);
        customIncrement.Delta.Should().Be(3);

        var flagAndTimestamp = SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt", _ =>
            [set, defaultIncrement]
        );
        flagAndTimestamp.MarkerPropertyName.Should().Be("IsDeleted");
        flagAndTimestamp
            .GetAssignments(context)
            .Should()
            .Equal(
                new ColumnAssignment.Set("IsDeleted", true),
                new ColumnAssignment.Set("DeletedAt", _sampleNow),
                set,
                defaultIncrement
            );

        var timestampOnly = SoftDeleteWriters.TimestampOnly("DeletedAt", _ => [set]);
        timestampOnly.MarkerPropertyName.Should().Be("DeletedAt");
        timestampOnly
            .GetAssignments(context)
            .Should()
            .Equal(new ColumnAssignment.Set("DeletedAt", _sampleNow), set);

        var custom = SoftDeleteWriters.Custom("ArchivedAt", _ => [customIncrement]);
        custom.MarkerPropertyName.Should().Be("ArchivedAt");
        custom.GetAssignments(context).Should().Equal(customIncrement);
    }

    [Fact]
    public async Task CohortOptionsBuilderAndAddCohort_ConfigureOptionsAndResolveServices()
    {
        var context = new ColumnAssignmentContext(
            typeof(SampleRetainedEntity),
            "invoices",
            _sampleTenantId,
            _sampleNow
        );

        var services = new ServiceCollection();
        services.AddCohort<TestDbContext>(options =>
            options
                .SingleTenant()
                .MultiTenant("TenantId")
                .SoftDeleteTimestampOnly("DeletedAt")
                .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt")
                .SoftDelete(SoftDeleteWriters.TimestampOnly("DeletedAt"))
                .Anonymise("AnonymisedAt", (IAnonymiseUpdateHook?)null)
                .Anonymise("AnonymisedAt", _ => [new ColumnAssignment.Increment("Version")])
                .BatchSize(1000)
                .LockTimeout(TimeSpan.FromSeconds(10))
                .Schedule("0 2 * * *")
                .TimeZone("Europe/London")
        );

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();

        var resolvedOptions = scope.ServiceProvider.GetRequiredService<CohortOptions>();
        resolvedOptions.TenancyMode.Should().Be(TenancyMode.MultiTenant);
        resolvedOptions.TenantPropertyName.Should().Be("TenantId");
        resolvedOptions.SoftDeleteWriter.Should().NotBeNull();
        resolvedOptions.SoftDeleteWriter!.MarkerPropertyName.Should().Be("DeletedAt");
        resolvedOptions.AnonymisedAtPropertyName.Should().Be("AnonymisedAt");
        resolvedOptions.AnonymiseUpdateHook.Should().NotBeNull();
        resolvedOptions
            .AnonymiseUpdateHook!.GetAssignments(context)
            .Should()
            .Equal(new ColumnAssignment.Increment("Version"));
        resolvedOptions.BatchSize.Should().Be(1000);
        resolvedOptions.LockTimeout.Should().Be(TimeSpan.FromSeconds(10));
        resolvedOptions.Schedule.Should().Be("0 2 * * *");
        resolvedOptions.TimeZone.Should().Be("Europe/London");

        scope
            .ServiceProvider.GetRequiredService<TimeProvider>()
            .Should()
            .BeSameAs(TimeProvider.System);

        var executionScope = scope.ServiceProvider.GetRequiredService<IRetentionExecutionScope>();
        executionScope.Should().BeSameAs(RetentionExecutionScope.Unisolated);
        var ran = false;
        await executionScope.RunAsync(
            new RetentionExecutionContext.System(RetentionSystemWork.Readiness),
            () =>
            {
                ran = true;
                return Task.CompletedTask;
            }
        );
        ran.Should().BeTrue();

        scope.ServiceProvider.GetRequiredService<IRetentionHolds>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IRetentionSweep>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>().Should().NotBeNull();
        scope.ServiceProvider.GetRequiredService<IRetentionErasure>().Should().NotBeNull();
    }

    [Fact]
    public async Task StubbedEntryPoints_ThrowNotImplementedExceptionWithOwningSliceId()
    {
        var services = new ServiceCollection();
        services.AddCohort<TestDbContext>(options => options.SingleTenant());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();

        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var deleteGuard = scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>();
        var erasure = scope.ServiceProvider.GetRequiredService<IRetentionErasure>();

        var row = RetainedRow.ForKey(_sampleEntityId, null, 1);
        var holdRequest = new PlaceHoldRequest(_sampleHoldId, row, "hold");

        await FluentActions
            .Awaiting(() => holds.PlaceAsync(holdRequest))
            .Should()
            .ThrowAsync<NotImplementedException>()
            .WithMessage("*holds*");

        await FluentActions
            .Awaiting(() => holds.RemoveAsync(_sampleHoldId))
            .Should()
            .ThrowAsync<NotImplementedException>()
            .WithMessage("*holds*");

        await FluentActions
            .Awaiting(() => sweep.ExecuteAsync(RetentionSweepRequest.Untenanted()))
            .Should()
            .ThrowAsync<NotImplementedException>()
            .WithMessage("*sweep-purge*");

        await FluentActions
            .Awaiting(() => deleteGuard.ExecuteAsync([row], _ => Task.CompletedTask))
            .Should()
            .ThrowAsync<NotImplementedException>()
            .WithMessage("*host-delete*");

        await FluentActions
            .Awaiting(() =>
                erasure.ExecuteAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("user", 1))
                )
            )
            .Should()
            .ThrowAsync<NotImplementedException>()
            .WithMessage("*erasure*");

        FluentActions
            .Invoking(() => RetentionEntityIds.Of<SampleRetainedEntity>())
            .Should()
            .Throw<NotImplementedException>()
            .WithMessage("*readiness*");

        FluentActions
            .Invoking(() => services.AddCohortWorker())
            .Should()
            .Throw<NotImplementedException>()
            .WithMessage("*worker*");

        FluentActions
            .Invoking(() => services.AddRetirementStep<SampleRetainedEntity, FakeRetentionStep>())
            .Should()
            .Throw<NotImplementedException>()
            .WithMessage("*sweep-strategies*");

        var modelBuilder = new ModelBuilder();
        FluentActions
            .Invoking(() => modelBuilder.ConfigureCohortTables())
            .Should()
            .Throw<NotImplementedException>()
            .WithMessage("*readiness*");

        var migrationBuilder = new MigrationBuilder("Npgsql.EntityFrameworkCore.PostgreSQL");
        FluentActions
            .Invoking(() => migrationBuilder.CreateCohortHoldGuard())
            .Should()
            .Throw<NotImplementedException>()
            .WithMessage("*holds*");

        FluentActions
            .Invoking(() => migrationBuilder.GuardHeldRows("items", _sampleEntityId))
            .Should()
            .Throw<NotImplementedException>()
            .WithMessage("*holds*");
    }

    private sealed class TestDbContext : DbContext;

    private sealed class SampleRetainedEntity;

    private sealed class FakeAnonymiseValueFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context) => "[redacted]";
    }

    private sealed class FakeRetentionStep : IRetentionStep<SampleRetainedEntity>
    {
        public Task ExecuteAsync(
            SampleRetainedEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => Task.CompletedTask;
    }
}
