using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class SweepStrategiesIntegrationTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _sweepAt.AddDays(-30);
    private static readonly DateTimeOffset _oldStamp = new(2021, 3, 1, 8, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Anonymise_executes_as_single_UPDATE_against_reject_history_rewrite_trigger_and_skips_already_anonymised_on_rerun()
    {
        await using var host = await CreateHostAsync<ImmutableHistoryDbContext>(
            new StaticRuleProvider(
                (
                    "immutable-history",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options =>
                options
                    .SingleTenant()
                    .Anonymise("IgnoredFallback", _ =>
                        [
                            new ColumnAssignment.Set("UpdatedBy", "cohort"),
                            new ColumnAssignment.Increment("Version"),
                        ]
                    )
        );

        await TestSqlHelpers.ExecuteSqlAsync(
            host.Database.MigratorConnectionString,
            """
            CREATE OR REPLACE FUNCTION public.reject_history_rewrite()
            RETURNS trigger AS $$
            BEGIN
                IF OLD."RedactedOn" IS NOT NULL THEN
                    RAISE EXCEPTION 'reject_history_rewrite: already anonymised row cannot be updated again';
                END IF;
                IF NEW."RedactedOn" IS NULL
                   OR NEW."DisplayName" IS DISTINCT FROM '[redacted]'
                   OR NEW."Phone" IS NOT DISTINCT FROM OLD."Phone"
                   OR NEW."Email" IS NOT DISTINCT FROM OLD."Email"
                   OR NEW."UpdatedBy" IS DISTINCT FROM 'cohort'
                   OR NEW."Version" IS DISTINCT FROM OLD."Version" + 1 THEN
                    RAISE EXCEPTION 'reject_history_rewrite: partial anonymisation update rejected';
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_reject_history_rewrite
            BEFORE UPDATE ON public.it_immutable_history
            FOR EACH ROW
            EXECUTE FUNCTION public.reject_history_rewrite();
            """
        );

        host.Context.Set<ImmutableHistoryRow>()
            .AddRange([
                new ImmutableHistoryRow
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    DisplayName = "Alice",
                    Phone = "07111111111",
                    Email = "alice@example.com",
                    Version = 1,
                },
                new ImmutableHistoryRow
                {
                    Id = 2,
                    Anchor = _dueAnchor,
                    DisplayName = "Bob",
                    Phone = "07222222222",
                    Email = "bob@example.com",
                    Version = 4,
                },
            ]);
        await host.Context.SaveChangesAsync();

        var first = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        first.EntityFailures.Should().BeEmpty();
        var firstCount = first
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(ImmutableHistoryRow))
            .Subject;
        firstCount.Strategy.Should().Be(RetentionStrategy.Anonymise);
        firstCount.Affected.Should().Be(2);

        var rowsAfterFirst = await host
            .Context.Set<ImmutableHistoryRow>()
            .AsNoTracking()
            .OrderBy(r => r.Id)
            .ToListAsync();
        rowsAfterFirst.Should().HaveCount(2);
        rowsAfterFirst[0].DisplayName.Should().Be("[redacted]");
        rowsAfterFirst[0].Phone.Should().StartWith("anon-phone-");
        rowsAfterFirst[0].Email.Should().Be("redacted:alice@example.com");
        rowsAfterFirst[0].UpdatedBy.Should().Be("cohort");
        rowsAfterFirst[0].Version.Should().Be(2);
        rowsAfterFirst[0].RedactedOn.Should().Be(_sweepAt);

        rowsAfterFirst[1].DisplayName.Should().Be("[redacted]");
        rowsAfterFirst[1].Phone.Should().StartWith("anon-phone-");
        rowsAfterFirst[1].Phone.Should().NotBe(rowsAfterFirst[0].Phone);
        rowsAfterFirst[1].Email.Should().Be("redacted:bob@example.com");
        rowsAfterFirst[1].UpdatedBy.Should().Be("cohort");
        rowsAfterFirst[1].Version.Should().Be(5);
        rowsAfterFirst[1].RedactedOn.Should().Be(_sweepAt);

        // Rerun must skip already-anonymised rows without tripping reject_history_rewrite.
        var second = await host.Sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(_sweepAt.AddDays(1))
        );
        second.EntityFailures.Should().BeEmpty();
        var secondCount = second
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(ImmutableHistoryRow))
            .Subject;
        secondCount.Affected.Should().Be(0);
    }

    [Theory]
    [InlineData(RetentionStrategy.Purge)]
    [InlineData(RetentionStrategy.SoftDelete)]
    [InlineData(RetentionStrategy.Anonymise)]
    public async Task Retirement_step_failure_rolls_back_retiring_rows_run_rows_and_outbox_writes_across_all_strategies(
        RetentionStrategy strategy
    )
    {
        await using var host = await CreateHostAsync<StepRollbackDbContext>(
            new StaticRuleProvider(
                ("step-rollback", new RetentionRule(RetentionPeriod.Zero, strategy))
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt"))
                    .Anonymise("AnonymisedAt"),
            extraRegistrations: services =>
            {
                services.AddRetirementStep<StepRollbackEntity, RollbackOutboxStep>();
                services.AddRetirementStep<StepRollbackEntity, FailingStep>();
            }
        );

        host.Context.Set<StepRollbackEntity>()
            .Add(
                new StepRollbackEntity
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    Email = "original@example.com",
                }
            );
        await host.Context.SaveChangesAsync();

        var act = () => host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("step-failure-boom");

        // Verify retiring row is completely untouched on a fresh connection.
        await using var conn = new NpgsqlConnection(host.Database.AdminConnectionString);
        await conn.OpenAsync();

        await using (
            var rowCmd = new NpgsqlCommand(
                """
                SELECT "Email", "IsDeleted", "DeletedAt", "AnonymisedAt"
                FROM public.it_step_rollback_rows
                WHERE "Id" = 1;
                """,
                conn
            )
        )
        {
            await using var reader = await rowCmd.ExecuteReaderAsync();
            (await reader.ReadAsync()).Should().BeTrue("the retiring row must be rolled back");
            reader.GetString(0).Should().Be("original@example.com");
            reader.GetBoolean(1).Should().BeFalse();
            reader.IsDBNull(2).Should().BeTrue();
            reader.IsDBNull(3).Should().BeTrue();
        }

        // First step's outbox row must have rolled back with the batch transaction.
        (await ExecuteScalarInt64Async(conn, "SELECT COUNT(*) FROM public.it_step_outbox;"))
            .Should()
            .Be(0);

        // retention_run_rows must have rolled back with the batch transaction.
        (await ExecuteScalarInt64Async(conn, "SELECT COUNT(*) FROM public.retention_run_rows;"))
            .Should()
            .Be(0);

        // retention_runs must be marked failed.
        await using (
            var runCmd = new NpgsqlCommand(
                "SELECT status, completed_at IS NOT NULL FROM public.retention_runs;",
                conn
            )
        )
        {
            await using var reader = await runCmd.ExecuteReaderAsync();
            (await reader.ReadAsync()).Should().BeTrue();
            reader.GetString(0).Should().Be("failed");
            reader.GetBoolean(1).Should().BeTrue();
        }
    }

    [Theory]
    [InlineData(RetentionStrategy.SoftDelete)]
    [InlineData(RetentionStrategy.Anonymise)]
    public async Task Multiple_retirement_steps_run_in_registration_order_inside_batch_transaction_for_SoftDelete_and_Anonymise(
        RetentionStrategy strategy
    )
    {
        var observations = new StepObservationStore();
        await using var host = await CreateHostAsync<StepRollbackDbContext>(
            new StaticRuleProvider(
                ("step-rollback", new RetentionRule(RetentionPeriod.Zero, strategy))
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt"))
                    .Anonymise("AnonymisedAt"),
            extraRegistrations: services =>
            {
                services.AddSingleton(observations);
                services.AddRetirementStep<StepRollbackEntity, OrderedFirstStep>();
                services.AddRetirementStep<StepRollbackEntity, OrderedSecondStep>();
            }
        );

        observations.ExternalConnectionString = host.Database.AdminConnectionString;

        host.Context.Set<StepRollbackEntity>()
            .Add(
                new StepRollbackEntity
                {
                    Id = 7,
                    Anchor = _dueAnchor,
                    Email = "before@example.com",
                }
            );
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        result.EntityFailures.Should().BeEmpty();

        observations.ExecutionOrder.Should().Equal("first:7", "second:7");
        observations.Contexts.Should().HaveCount(2);
        observations
            .Contexts.Should()
            .OnlyContain(c =>
                c.SweepId == result.SweepId
                && c.Category == "step-rollback"
                && c.Strategy == strategy
                && c.TenantId == null
                && c.At == _sweepAt
            );

        observations.Step1SawPreMutationEntity.Should().BeTrue();
        observations.Step1SawUpdatedDatabaseInTransaction.Should().BeTrue();
        observations.ExternalConnSawUncommittedMutation.Should().BeFalse();

        observations.ExternalConnSawStep1OutboxMidSweep.Should().BeFalse();

        // After commit, both outbox rows are durably present.
        var outboxNotes = await host
            .Context.Set<StepOutboxRow>()
            .AsNoTracking()
            .OrderBy(o => o.Id)
            .Select(o => o.Note)
            .ToListAsync();
        outboxNotes.Should().Equal("first:7", "second:7");
    }

    [Fact]
    public async Task Already_soft_deleted_rows_are_skipped_by_SoftDelete_and_retired_by_Purge_and_Anonymise()
    {
        // 1. Bool flag + timestamp: SoftDelete skips already-deleted row without re-stamping,
        //    then Anonymise retires both rows.
        var strategy = RetentionStrategy.SoftDelete;
        await using (
            var flagHost = await CreateHostAsync<SoftDeleteLifecycleDbContext>(
                new DelegateRuleProvider(_ => new RetentionRule(RetentionPeriod.Zero, strategy)),
                options =>
                    options
                        .SingleTenant()
                        .SoftDelete(SoftDeleteWriters.FlagAndTimestamp("IsDeleted", "DeletedAt"))
                        .Anonymise("AnonymisedAt")
            )
        )
        {
            flagHost
                .Context.Set<SoftDeleteLifecycleRow>()
                .AddRange([
                    new SoftDeleteLifecycleRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Email = "already-sd@example.com",
                        IsDeleted = true,
                        DeletedAt = _oldStamp,
                    },
                    new SoftDeleteLifecycleRow
                    {
                        Id = 2,
                        Anchor = _dueAnchor,
                        Email = "active@example.com",
                        IsDeleted = false,
                        DeletedAt = null,
                    },
                ]);
            await flagHost.Context.SaveChangesAsync();

            var sdResult = await flagHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(_sweepAt)
            );
            sdResult.EntityFailures.Should().BeEmpty();
            sdResult.Counts.Should().ContainSingle().Which.Affected.Should().Be(1);

            var afterSd = await flagHost
                .Context.Set<SoftDeleteLifecycleRow>()
                .AsNoTracking()
                .OrderBy(r => r.Id)
                .ToListAsync();
            afterSd[0].DeletedAt.Should().Be(_oldStamp);
            afterSd[1].IsDeleted.Should().BeTrue();
            afterSd[1].DeletedAt.Should().Be(_sweepAt);

            strategy = RetentionStrategy.Anonymise;
            var anonResult = await flagHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(_sweepAt.AddDays(1))
            );
            anonResult.EntityFailures.Should().BeEmpty();
            anonResult.Counts.Should().ContainSingle().Which.Affected.Should().Be(2);

            var afterAnon = await flagHost
                .Context.Set<SoftDeleteLifecycleRow>()
                .AsNoTracking()
                .OrderBy(r => r.Id)
                .ToListAsync();
            afterAnon.Should().OnlyContain(r => r.Email == null && r.AnonymisedAt != null);
        }

        // 2. Timestamp-only marker: SoftDelete skips already-deleted row without re-stamping,
        //    then Purge deletes both rows.
        strategy = RetentionStrategy.SoftDelete;
        await using (
            var tsHost = await CreateHostAsync<SoftDeleteLifecycleDbContext>(
                new DelegateRuleProvider(_ => new RetentionRule(RetentionPeriod.Zero, strategy)),
                options =>
                    options.SingleTenant().SoftDelete(SoftDeleteWriters.TimestampOnly("DeletedAt"))
            )
        )
        {
            tsHost
                .Context.Set<SoftDeleteLifecycleRow>()
                .AddRange([
                    new SoftDeleteLifecycleRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Email = "already-sd@example.com",
                        DeletedAt = _oldStamp,
                    },
                    new SoftDeleteLifecycleRow
                    {
                        Id = 2,
                        Anchor = _dueAnchor,
                        Email = "active@example.com",
                        DeletedAt = null,
                    },
                ]);
            await tsHost.Context.SaveChangesAsync();

            var sdResult = await tsHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(_sweepAt)
            );
            sdResult.EntityFailures.Should().BeEmpty();
            sdResult.Counts.Should().ContainSingle().Which.Affected.Should().Be(1);

            var afterSd = await tsHost
                .Context.Set<SoftDeleteLifecycleRow>()
                .AsNoTracking()
                .OrderBy(r => r.Id)
                .ToListAsync();
            afterSd[0].DeletedAt.Should().Be(_oldStamp);
            afterSd[1].DeletedAt.Should().Be(_sweepAt);

            strategy = RetentionStrategy.Purge;
            var purgeResult = await tsHost.Sweep.ExecuteAsync(
                RetentionSweepRequest.Untenanted(_sweepAt.AddDays(1))
            );
            purgeResult.EntityFailures.Should().BeEmpty();
            purgeResult.Counts.Should().ContainSingle().Which.Affected.Should().Be(2);

            (await tsHost.Context.Set<SoftDeleteLifecycleRow>().CountAsync()).Should().Be(0);
        }
    }

    [Fact]
    public async Task Misconfigured_SoftDelete_and_Anonymise_record_loud_EntityFailures_without_touching_rows_and_continue_valid_entities()
    {
        // A: Unconfigured SoftDeleteWriter + missing AnonymisedAt marker + valid Purge entity.
        await using (
            var host = await CreateHostAsync<MisconfiguredEntitiesDbContext>(
                new StaticRuleProvider(
                    (
                        "misc-sd",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                    ),
                    (
                        "misc-anon",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                    ),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant()
            )
        )
        {
            host.Context.Set<MiscSoftDeleteRow>()
                .Add(new MiscSoftDeleteRow { Id = 1, Anchor = _dueAnchor });
            host.Context.Set<MiscAnonymiseRow>()
                .Add(
                    new MiscAnonymiseRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Email = "keep@example.com",
                    }
                );
            host.Context.Set<MiscValidPurgeRow>()
                .Add(new MiscValidPurgeRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result.EntityFailures.Should().HaveCount(2);
            result.EntityFailures.Should().Contain(f => f.Contains(nameof(MiscSoftDeleteRow)));
            result.EntityFailures.Should().Contain(f => f.Contains(nameof(MiscAnonymiseRow)));
            result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(MiscValidPurgeRow) && c.Affected == 1);

            (await host.Context.Set<MiscSoftDeleteRow>().CountAsync()).Should().Be(1);
            (await host.Context.Set<MiscAnonymiseRow>().AsNoTracking().SingleAsync())
                .Email.Should()
                .Be("keep@example.com");
            (await host.Context.Set<MiscValidPurgeRow>().CountAsync()).Should().Be(0);
        }

        // B: Missing SoftDelete marker column and missing Anonymise hook column.
        await using (
            var host = await CreateHostAsync<MisconfiguredEntitiesDbContext>(
                new StaticRuleProvider(
                    (
                        "misc-sd",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                    ),
                    (
                        "misc-anon",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                    ),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options =>
                    options
                        .SingleTenant()
                        .SoftDelete(
                            SoftDeleteWriters.FlagAndTimestamp("MissingFlagCol", "DeletedAt")
                        )
                        .Anonymise("AnonymisedAt", _ =>
                            [new ColumnAssignment.Set("MissingHookCol", "cohort")]
                        )
            )
        )
        {
            host.Context.Set<MiscSoftDeleteRow>()
                .Add(new MiscSoftDeleteRow { Id = 1, Anchor = _dueAnchor });
            host.Context.Set<MiscAnonymiseRow>()
                .Add(
                    new MiscAnonymiseRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Email = "keep@example.com",
                    }
                );
            host.Context.Set<MiscValidPurgeRow>()
                .Add(new MiscValidPurgeRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result.EntityFailures.Should().HaveCount(2);
            result
                .EntityFailures.Should()
                .Contain(f =>
                    f.Contains(nameof(MiscSoftDeleteRow)) && f.Contains("MissingFlagCol")
                );
            result
                .EntityFailures.Should()
                .Contain(f => f.Contains(nameof(MiscAnonymiseRow)) && f.Contains("MissingHookCol"));
            result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(MiscValidPurgeRow) && c.Affected == 1);

            (await host.Context.Set<MiscAnonymiseRow>().AsNoTracking().SingleAsync())
                .Email.Should()
                .Be("keep@example.com");
        }

        // C: Missing SoftDelete assignment column (marker exists, assignment target does not).
        await using (
            var host = await CreateHostAsync<MisconfiguredEntitiesDbContext>(
                new StaticRuleProvider(
                    (
                        "misc-sd",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                    ),
                    ("misc-anon", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options =>
                    options
                        .SingleTenant()
                        .SoftDelete(
                            SoftDeleteWriters.TimestampOnly("DeletedAt", _ =>
                                [new ColumnAssignment.Set("MissingAssignCol", "x")]
                            )
                        )
            )
        )
        {
            host.Context.Set<MiscSoftDeleteRow>()
                .Add(new MiscSoftDeleteRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result
                .EntityFailures.Should()
                .ContainSingle(f =>
                    f.Contains(nameof(MiscSoftDeleteRow)) && f.Contains("MissingAssignCol")
                );
            (await host.Context.Set<MiscSoftDeleteRow>().AsNoTracking().SingleAsync())
                .DeletedAt.Should()
                .BeNull();
        }

        // D: Custom SoftDeleteWriter omitting MarkerPropertyName records EntityFailures without
        //    touching rows and continues valid entities.
        await using (
            var host = await CreateHostAsync<MisconfiguredEntitiesDbContext>(
                new StaticRuleProvider(
                    (
                        "misc-sd",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                    ),
                    ("misc-anon", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant().SoftDelete(new MarkerOmittingSoftDeleteWriter())
            )
        )
        {
            host.Context.Set<MiscSoftDeleteRow>()
                .Add(
                    new MiscSoftDeleteRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Note = "untouched",
                    }
                );
            host.Context.Set<MiscValidPurgeRow>()
                .Add(new MiscValidPurgeRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result
                .EntityFailures.Should()
                .ContainSingle(f =>
                    f.Contains(nameof(MiscSoftDeleteRow)) && f.Contains("DeletedAt")
                );
            result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(MiscValidPurgeRow) && c.Affected == 1);

            var sdRow = await host.Context.Set<MiscSoftDeleteRow>().AsNoTracking().SingleAsync();
            sdRow.DeletedAt.Should().BeNull();
            sdRow.Note.Should().Be("untouched");
            (await host.Context.Set<MiscValidPurgeRow>().CountAsync()).Should().Be(0);
        }

        // E: Unresolvable [AnonymiseWith] factory records EntityFailures without failing the run
        //    or aborting other entities.
        await using (
            var host = await CreateHostAsync<UnresolvableFactoryDbContext>(
                new StaticRuleProvider(
                    (
                        "misc-unresolvable-factory",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                    ),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant().Anonymise("AnonymisedAt")
            )
        )
        {
            host.Context.Set<MiscUnresolvableFactoryRow>()
                .Add(
                    new MiscUnresolvableFactoryRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Secret = "keep-secret",
                    }
                );
            host.Context.Set<MiscValidPurgeRow>()
                .Add(new MiscValidPurgeRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result
                .EntityFailures.Should()
                .ContainSingle(f =>
                    f.Contains(nameof(MiscUnresolvableFactoryRow))
                    && f.Contains(nameof(UnresolvableAnonymiseFactory))
                );
            result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(MiscValidPurgeRow) && c.Affected == 1);

            var anonRow = await host
                .Context.Set<MiscUnresolvableFactoryRow>()
                .AsNoTracking()
                .SingleAsync();
            anonRow.Secret.Should().Be("keep-secret");
            anonRow.AnonymisedAt.Should().BeNull();
            (await host.Context.Set<MiscValidPurgeRow>().CountAsync()).Should().Be(0);

            await using var conn = new NpgsqlConnection(host.Database.AdminConnectionString);
            await conn.OpenAsync();
            await using var runCmd = new NpgsqlCommand(
                "SELECT status FROM public.retention_runs WHERE run_id = @runId;",
                conn
            );
            runCmd.Parameters.AddWithValue("runId", result.SweepId);
            (await runCmd.ExecuteScalarAsync()).Should().Be("completed");
        }

        // F: Unsupported RetentionStrategy enum value records EntityFailures without touching
        //    rows and continues valid entities.
        await using (
            var host = await CreateHostAsync<MisconfiguredEntitiesDbContext>(
                new StaticRuleProvider(
                    ("misc-sd", new RetentionRule(RetentionPeriod.Zero, (RetentionStrategy)999)),
                    ("misc-anon", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant()
            )
        )
        {
            host.Context.Set<MiscSoftDeleteRow>()
                .Add(
                    new MiscSoftDeleteRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Note = "untouched",
                    }
                );
            host.Context.Set<MiscValidPurgeRow>()
                .Add(new MiscValidPurgeRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result
                .EntityFailures.Should()
                .ContainSingle(f =>
                    f.Contains(nameof(MiscSoftDeleteRow), StringComparison.Ordinal)
                    && f.Contains("Unsupported retention strategy", StringComparison.Ordinal)
                    && f.Contains("999", StringComparison.Ordinal)
                );
            result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(MiscValidPurgeRow) && c.Affected == 1);

            var sdRow = await host.Context.Set<MiscSoftDeleteRow>().AsNoTracking().SingleAsync();
            sdRow.DeletedAt.Should().BeNull();
            sdRow.Note.Should().Be("untouched");
            (await host.Context.Set<MiscValidPurgeRow>().CountAsync()).Should().Be(0);
        }
    }

    [Fact]
    public async Task Custom_SoftDeleteWriter_returning_null_empty_or_whitespace_property_records_EntityFailure_without_touching_rows()
    {
        var cases = new (ISoftDeleteWriter Writer, string ExpectedMessageFragment)[]
        {
            (new WhitespaceMarkerSoftDeleteWriter(), "empty MarkerPropertyName"),
            (new NullAssignmentsSoftDeleteWriter(), "no column assignments"),
            (new EmptyAssignmentsSoftDeleteWriter(), "no column assignments"),
            (new WhitespacePropertySoftDeleteWriter(), "empty property name"),
        };

        foreach (var (writer, expectedFragment) in cases)
        {
            await using var host = await CreateHostAsync<MisconfiguredEntitiesDbContext>(
                new StaticRuleProvider(
                    (
                        "misc-sd",
                        new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                    ),
                    ("misc-anon", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
                    ("misc-valid", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant().SoftDelete(writer)
            );

            host.Context.Set<MiscSoftDeleteRow>()
                .Add(
                    new MiscSoftDeleteRow
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Note = "untouched",
                    }
                );
            host.Context.Set<MiscValidPurgeRow>()
                .Add(new MiscValidPurgeRow { Id = 1, Anchor = _dueAnchor });
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));

            result
                .EntityFailures.Should()
                .ContainSingle(f =>
                    f.Contains(nameof(MiscSoftDeleteRow), StringComparison.Ordinal)
                    && f.Contains(expectedFragment, StringComparison.Ordinal)
                );
            result
                .Counts.Should()
                .ContainSingle(c => c.EntityType == typeof(MiscValidPurgeRow) && c.Affected == 1);

            var sdRow = await host.Context.Set<MiscSoftDeleteRow>().AsNoTracking().SingleAsync();
            sdRow.DeletedAt.Should().BeNull();
            sdRow.Note.Should().Be("untouched");
            (await host.Context.Set<MiscValidPurgeRow>().CountAsync()).Should().Be(0);
        }
    }

    [Fact]
    public async Task Non_utc_asOf_offset_is_preserved_across_writer_hook_factory_and_steps_while_db_stores_equivalent_instant()
    {
        var callerAsOf = new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.FromHours(2));
        var observations = new OffsetObservationStore();

        await using var host = await CreateHostAsync<OffsetPropagationDbContext>(
            new StaticRuleProvider(
                (
                    "offset-sd",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.SoftDelete)
                ),
                (
                    "offset-anon",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                ),
                ("offset-purge", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
            ),
            options =>
                options
                    .SingleTenant()
                    .SoftDelete(new RecordingSoftDeleteWriter(observations))
                    .Anonymise("AnonymisedAt", ctx =>
                    {
                        observations.HookNow = ctx.Now;
                        return [new ColumnAssignment.Set("UpdatedBy", "cohort")];
                    }),
            extraRegistrations: services =>
            {
                services.AddSingleton(observations);
                services.AddSingleton<OffsetRecordingFactory>();
                services.AddRetirementStep<OffsetSoftDeleteRow, OffsetSoftDeleteStep>();
                services.AddRetirementStep<OffsetAnonymiseRow, OffsetAnonymiseStep>();
                services.AddRetirementStep<OffsetPurgeRow, OffsetPurgeStep>();
            }
        );

        host.Context.Set<OffsetSoftDeleteRow>()
            .Add(new OffsetSoftDeleteRow { Id = 1, Anchor = _dueAnchor });
        host.Context.Set<OffsetAnonymiseRow>()
            .Add(
                new OffsetAnonymiseRow
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    Email = "user@example.com",
                }
            );
        host.Context.Set<OffsetPurgeRow>().Add(new OffsetPurgeRow { Id = 1, Anchor = _dueAnchor });
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(callerAsOf));
        result.EntityFailures.Should().BeEmpty();
        result.Counts.Should().HaveCount(3);
        result.Counts.Should().OnlyContain(c => c.Affected == 1);

        observations.WriterNow.Should().Be(callerAsOf);
        observations.WriterNow!.Value.Offset.Should().Be(TimeSpan.FromHours(2));

        observations.HookNow.Should().Be(callerAsOf);
        observations.HookNow!.Value.Offset.Should().Be(TimeSpan.FromHours(2));

        observations.FactoryNow.Should().Be(callerAsOf);
        observations.FactoryNow!.Value.Offset.Should().Be(TimeSpan.FromHours(2));

        observations.SoftDeleteStepAt.Should().Be(callerAsOf);
        observations.SoftDeleteStepAt!.Value.Offset.Should().Be(TimeSpan.FromHours(2));

        observations.AnonymiseStepAt.Should().Be(callerAsOf);
        observations.AnonymiseStepAt!.Value.Offset.Should().Be(TimeSpan.FromHours(2));

        observations.PurgeStepAt.Should().Be(callerAsOf);
        observations.PurgeStepAt!.Value.Offset.Should().Be(TimeSpan.FromHours(2));

        var sdRow = await host.Context.Set<OffsetSoftDeleteRow>().AsNoTracking().SingleAsync();
        sdRow.DeletedAt.Should().Be(callerAsOf.ToUniversalTime());

        var anonRow = await host.Context.Set<OffsetAnonymiseRow>().AsNoTracking().SingleAsync();
        anonRow.AnonymisedAt.Should().Be(callerAsOf.ToUniversalTime());
        anonRow.Email.Should().Be("offset:+02:00");
        anonRow.UpdatedBy.Should().Be("cohort");
    }

    [Fact]
    public async Task Tpt_purge_executes_retirement_steps_in_transaction_and_rolls_back_on_failure()
    {
        // Happy path: step receives TPT entity before DELETE and writes outbox in-transaction.
        var observations = new TptStepObservationStore();
        await using (
            var host = await CreateHostAsync<TptStepDbContext>(
                new StaticRuleProvider(
                    ("tpt-step", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant(),
                extraRegistrations: services =>
                {
                    services.AddSingleton(observations);
                    services.AddRetirementStep<TptStepBase, TptStepOutboxRecorder>();
                }
            )
        )
        {
            observations.ExternalConnectionString = host.Database.AdminConnectionString;

            host.Context.Set<TptStepBase>()
                .Add(
                    new TptStepDerived
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Label = "derived-payload",
                    }
                );
            await host.Context.SaveChangesAsync();

            var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
            result.EntityFailures.Should().BeEmpty();
            result.Counts.Should().ContainSingle().Which.Affected.Should().Be(1);

            observations.CapturedIds.Should().Equal(1);
            observations.ExternalConnSawOutboxMidSweep.Should().BeFalse();

            (await host.Context.Set<TptStepBase>().CountAsync()).Should().Be(0);
            (await host.Context.Set<StepOutboxRow>().CountAsync()).Should().Be(1);
        }

        // Rollback path: second step throws -> TPT rows and outbox roll back atomically.
        await using (
            var failHost = await CreateHostAsync<TptStepDbContext>(
                new StaticRuleProvider(
                    ("tpt-step", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
                ),
                options => options.SingleTenant(),
                extraRegistrations: services =>
                {
                    services.AddSingleton(new TptStepObservationStore());
                    services.AddRetirementStep<TptStepBase, TptStepOutboxRecorder>();
                    services.AddRetirementStep<TptStepBase, TptFailingStep>();
                }
            )
        )
        {
            failHost
                .Context.Set<TptStepBase>()
                .Add(
                    new TptStepDerived
                    {
                        Id = 1,
                        Anchor = _dueAnchor,
                        Label = "derived-payload",
                    }
                );
            await failHost.Context.SaveChangesAsync();

            var act = () => failHost.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
            await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("tpt-step-boom");

            (await failHost.Context.Set<TptStepBase>().AsNoTracking().CountAsync()).Should().Be(1);
            (await failHost.Context.Set<StepOutboxRow>().AsNoTracking().CountAsync())
                .Should()
                .Be(0);
        }
    }

    [Fact]
    public async Task Anonymise_binds_non_null_typed_and_precision_qualified_postgres_arrays()
    {
        await using var host = await CreateHostAsync<TypedArrayColumnsDbContext>(
            new StaticRuleProvider(
                (
                    "typed-arrays",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            extraRegistrations: services =>
            {
                services.AddSingleton<NonNullJsonbArrayFactory>();
                services.AddSingleton<NonNullCitextArrayFactory>();
                services.AddSingleton<NonNullVarcharArrayFactory>();
                services.AddSingleton<NonNullTimestampTzArrayFactory>();
            },
            beforeEnsureCreatedAsync: async connStr =>
            {
                await using var conn = new NpgsqlConnection(connStr);
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand(
                    "CREATE EXTENSION IF NOT EXISTS citext;",
                    conn
                );
                await cmd.ExecuteNonQueryAsync();
                await conn.ReloadTypesAsync();
            }
        );

        host.Context.Set<TypedArrayColumnsRow>()
            .Add(
                new TypedArrayColumnsRow
                {
                    Id = 1,
                    Anchor = _dueAnchor,
                    Docs = ["{\"secret\":\"alice\"}"],
                    Emails = ["Alice@Example.com"],
                    Tags = ["vip", "eu"],
                    Stamps = [_oldStamp],
                }
            );
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        result.EntityFailures.Should().BeEmpty();
        result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TypedArrayColumnsRow) && c.Affected == 1);

        var updated = await host.Context.Set<TypedArrayColumnsRow>().AsNoTracking().SingleAsync();
        updated.Docs.Should().Equal("{\"redacted\": true}");
        updated.Emails.Should().Equal("redacted@example.invalid");
        updated.Tags.Should().Equal("redacted-tag");
        updated.Stamps.Should().Equal(_sweepAt);
        updated.AnonymisedAt.Should().Be(_sweepAt);
    }

    [Fact]
    public async Task Anchor_ValueConverter_entities_pass_readiness_and_sweep_due_rows_accurately()
    {
        // 2026-06-15T02:00:00Z is 2026-06-14T22:00:00-04:00 in America/New_York:
        // 30-day cutoff is 2026-05-16T02:00:00Z (DateTimeOffset) and 2026-05-15 (DateOnly).
        var asOf = new DateTimeOffset(2026, 6, 15, 2, 0, 0, TimeSpan.Zero);
        var dtoCutoff = new DateTimeOffset(2026, 5, 16, 2, 0, 0, TimeSpan.Zero);
        var dateCutoff = new DateOnly(2026, 5, 15);

        await using var host = await CreateHostAsync<AnchorConverterSweepDbContext>(
            new StaticRuleProvider(
                (
                    "vc-dto",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "vc-dateonly",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                ),
                (
                    "vc-nullable-dateonly",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().TimeZone("America/New_York")
        );

        var readiness = host.Services.GetRequiredService<IRetentionReadiness>();
        await readiness.EnsureReadyAsync();

        host.Context.Set<ConvertedDtoAnchorRow>()
            .AddRange([
                new ConvertedDtoAnchorRow { Id = 1, Anchor = new MyAnchorDto(dtoCutoff) },
                new ConvertedDtoAnchorRow
                {
                    Id = 2,
                    Anchor = new MyAnchorDto(dtoCutoff.AddSeconds(1)),
                },
            ]);
        host.Context.Set<ConvertedDateOnlyAnchorRow>()
            .AddRange([
                new ConvertedDateOnlyAnchorRow
                {
                    Id = 1,
                    Anchor = new MyAnchorDateOnly(dateCutoff),
                },
                new ConvertedDateOnlyAnchorRow
                {
                    Id = 2,
                    Anchor = new MyAnchorDateOnly(dateCutoff.AddDays(1)),
                },
            ]);
        host.Context.Set<ConvertedNullableDateOnlyAnchorRow>()
            .AddRange([
                new ConvertedNullableDateOnlyAnchorRow
                {
                    Id = 1,
                    Anchor = new MyAnchorDateOnly(dateCutoff),
                },
                new ConvertedNullableDateOnlyAnchorRow { Id = 2, Anchor = null },
                new ConvertedNullableDateOnlyAnchorRow
                {
                    Id = 3,
                    Anchor = new MyAnchorDateOnly(dateCutoff.AddDays(1)),
                },
            ]);
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(asOf));
        result.EntityFailures.Should().BeEmpty();

        var dtoCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(ConvertedDtoAnchorRow))
            .Subject;
        dtoCount.Affected.Should().Be(1);

        var dateCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(ConvertedDateOnlyAnchorRow))
            .Subject;
        dateCount.Affected.Should().Be(1);

        var nullableDateCount = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(ConvertedNullableDateOnlyAnchorRow))
            .Subject;
        nullableDateCount.Affected.Should().Be(1);
        nullableDateCount.NullAnchorCount.Should().Be(1);

        var remainingDtoIds = await host
            .Context.Set<ConvertedDtoAnchorRow>()
            .AsNoTracking()
            .Select(r => r.Id)
            .ToListAsync();
        remainingDtoIds.Should().Equal(2);

        var remainingDateIds = await host
            .Context.Set<ConvertedDateOnlyAnchorRow>()
            .AsNoTracking()
            .Select(r => r.Id)
            .ToListAsync();
        remainingDateIds.Should().Equal(2);

        var remainingNullableDateIds = await host
            .Context.Set<ConvertedNullableDateOnlyAnchorRow>()
            .AsNoTracking()
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();
        remainingNullableDateIds.Should().Equal(2, 3);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Purge_blocks_parent_referenced_by_on_delete_set_default_child_without_crashing(
        bool useDanglingDefaultValue
    )
    {
        await using var host = await CreateHostAsync<SetDefaultFkDbContext>(
            new StaticRuleProvider(
                (
                    "set-default-parent",
                    new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant(),
            beforeEnsureCreatedAsync: null
        );

        var alterSql = useDanglingDefaultValue
            ? """
                ALTER TABLE public.it_set_default_children
                    ALTER COLUMN "ParentId" SET DEFAULT -1,
                    DROP CONSTRAINT fk_set_default_child_parent,
                    ADD CONSTRAINT fk_set_default_child_parent
                        FOREIGN KEY ("ParentId")
                        REFERENCES public.it_set_default_parents ("Id")
                        ON DELETE SET DEFAULT;
                """
            : """
                ALTER TABLE public.it_set_default_children
                    DROP CONSTRAINT fk_set_default_child_parent,
                    ADD CONSTRAINT fk_set_default_child_parent
                        FOREIGN KEY ("ParentId")
                        REFERENCES public.it_set_default_parents ("Id")
                        ON DELETE SET DEFAULT;
                """;
        await TestSqlHelpers.ExecuteSqlAsync(host.Database.MigratorConnectionString, alterSql);

        host.Context.Set<SetDefaultParentRow>()
            .AddRange([
                new SetDefaultParentRow { Id = 1, Anchor = _dueAnchor },
                new SetDefaultParentRow { Id = 2, Anchor = _dueAnchor },
            ]);
        host.Context.Set<SetDefaultChildRow>()
            .Add(new SetDefaultChildRow { Id = 10, ParentId = 1 });
        await host.Context.SaveChangesAsync();

        var result = await host.Sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        result.EntityFailures.Should().BeEmpty();

        var count = result
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(SetDefaultParentRow))
            .Subject;
        count.Strategy.Should().Be(RetentionStrategy.Purge);
        count.Affected.Should().Be(1);
        count.BlockedCount.Should().Be(1);

        var remainingParents = await host
            .Context.Set<SetDefaultParentRow>()
            .AsNoTracking()
            .Select(p => p.Id)
            .ToListAsync();
        remainingParents.Should().Equal(1);

        var remainingChildren = await host
            .Context.Set<SetDefaultChildRow>()
            .AsNoTracking()
            .Select(c => c.Id)
            .ToListAsync();
        remainingChildren.Should().Equal(10);
    }

    private async Task<IntegrationHost<TContext>> CreateHostAsync<TContext>(
        IRetentionRuleProvider ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Action<IServiceCollection>? extraRegistrations = null,
        Func<string, Task>? beforeEnsureCreatedAsync = null
    )
        where TContext : DbContext
    {
        var database = await fixture.CreateDatabaseAsync();
        if (beforeEnsureCreatedAsync is not null)
        {
            await beforeEnsureCreatedAsync(database.MigratorConnectionString);
        }

        var services = new ServiceCollection();
        services.AddDbContext<TContext>(builder =>
            builder.UseNpgsql(database.MigratorConnectionString)
        );
        services.AddCohort<TContext>(configureOptions);
        services.AddSingleton(ruleProvider);
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_sweepAt));
        extraRegistrations?.Invoke(services);

        var provider = services.BuildServiceProvider();
        var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TContext>();
        await context.Database.EnsureCreatedAsync();

        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        return new IntegrationHost<TContext>(database, provider, scope, context, sweep);
    }

    private static async Task<long> ExecuteScalarInt64Async(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        var result = await cmd.ExecuteScalarAsync();
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private sealed class IntegrationHost<TContext>(
        TestPostgresDatabase database,
        ServiceProvider provider,
        AsyncServiceScope scope,
        TContext context,
        IRetentionSweep sweep
    ) : IAsyncDisposable
        where TContext : DbContext
    {
        public TestPostgresDatabase Database => database;
        public IServiceProvider Services => scope.ServiceProvider;
        public TContext Context => context;
        public IRetentionSweep Sweep => sweep;

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await provider.DisposeAsync();
            await database.DisposeAsync();
        }
    }

    private sealed class PerRowPhoneFactory : IAnonymiseValueFactory
    {
        private int _counter;

        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context) =>
            $"anon-phone-{Interlocked.Increment(ref _counter).ToString(CultureInfo.InvariantCulture)}";
    }

    private sealed class WithOriginalEmailFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context) => $"redacted:{context.OriginalValue}";
    }

    [Retain("immutable-history", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000001")]
    private sealed class ImmutableHistoryRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string DisplayName { get; set; } = string.Empty;

        [AnonymiseWith(typeof(PerRowPhoneFactory))]
        public string Phone { get; set; } = string.Empty;

        [AnonymiseWith(typeof(WithOriginalEmailFactory))]
        public string Email { get; set; } = string.Empty;

        [RetentionAnonymisedAt]
        public DateTimeOffset? RedactedOn { get; set; }

        public string? UpdatedBy { get; set; }
        public int Version { get; set; }
    }

    private sealed class ImmutableHistoryDbContext(
        DbContextOptions<ImmutableHistoryDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ImmutableHistoryRow>(e =>
            {
                e.ToTable("it_immutable_history", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    [Retain("step-rollback", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000002")]
    private sealed class StepRollbackEntity
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string Email { get; set; } = string.Empty;

        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class StepOutboxRow
    {
        public int Id { get; set; }
        public string Note { get; set; } = string.Empty;
    }

    private sealed class StepRollbackDbContext(DbContextOptions<StepRollbackDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<StepRollbackEntity>(e =>
            {
                e.ToTable("it_step_rollback_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<StepOutboxRow>(e =>
            {
                e.ToTable("it_step_outbox", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    private sealed class RollbackOutboxStep(StepRollbackDbContext dbContext)
        : IRetentionStep<StepRollbackEntity>
    {
        public async Task ExecuteAsync(
            StepRollbackEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            dbContext.Set<StepOutboxRow>().Add(new StepOutboxRow { Note = $"step1:{row.Id}" });
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class FailingStep : IRetentionStep<StepRollbackEntity>
    {
        public Task ExecuteAsync(
            StepRollbackEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("step-failure-boom");
    }

    private sealed class StepObservationStore
    {
        public string ExternalConnectionString { get; set; } = string.Empty;
        public List<string> ExecutionOrder { get; } = [];
        public List<RetirementStepContext> Contexts { get; } = [];
        public bool Step1SawPreMutationEntity { get; set; }
        public bool Step1SawUpdatedDatabaseInTransaction { get; set; }
        public bool ExternalConnSawUncommittedMutation { get; set; }
        public bool ExternalConnSawStep1OutboxMidSweep { get; set; }
    }

    private sealed class OrderedFirstStep(
        StepRollbackDbContext dbContext,
        StepObservationStore store
    ) : IRetentionStep<StepRollbackEntity>
    {
        public async Task ExecuteAsync(
            StepRollbackEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            store.ExecutionOrder.Add($"first:{row.Id}");
            store.Contexts.Add(context);
            store.Step1SawPreMutationEntity =
                context.Strategy == RetentionStrategy.SoftDelete
                    ? !row.IsDeleted && row.DeletedAt is null
                    : row.Email == "before@example.com" && row.AnonymisedAt is null;

            var dbRow = await dbContext
                .Set<StepRollbackEntity>()
                .AsNoTracking()
                .SingleAsync(r => r.Id == row.Id, cancellationToken);
            store.Step1SawUpdatedDatabaseInTransaction =
                context.Strategy == RetentionStrategy.SoftDelete
                    ? dbRow.IsDeleted && dbRow.DeletedAt is not null
                    : dbRow.Email == "[redacted]" && dbRow.AnonymisedAt is not null;

            await using var conn = new NpgsqlConnection(store.ExternalConnectionString);
            await conn.OpenAsync(cancellationToken);
            await using var checkCmd = new NpgsqlCommand(
                """
                SELECT "IsDeleted", "AnonymisedAt" IS NOT NULL
                FROM public.it_step_rollback_rows
                WHERE "Id" = @id;
                """,
                conn
            );
            checkCmd.Parameters.AddWithValue("id", row.Id);
            await using var reader = await checkCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                store.ExternalConnSawUncommittedMutation =
                    context.Strategy == RetentionStrategy.SoftDelete
                        ? reader.GetBoolean(0)
                        : reader.GetBoolean(1);
            }

            dbContext.Set<StepOutboxRow>().Add(new StepOutboxRow { Note = $"first:{row.Id}" });
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class OrderedSecondStep(
        StepRollbackDbContext dbContext,
        StepObservationStore store
    ) : IRetentionStep<StepRollbackEntity>
    {
        public async Task ExecuteAsync(
            StepRollbackEntity row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            store.ExecutionOrder.Add($"second:{row.Id}");
            store.Contexts.Add(context);

            await using var conn = new NpgsqlConnection(store.ExternalConnectionString);
            await conn.OpenAsync(cancellationToken);
            var visibleOutbox = await ExecuteScalarInt64Async(
                conn,
                "SELECT COUNT(*) FROM public.it_step_outbox;"
            );
            store.ExternalConnSawStep1OutboxMidSweep = visibleOutbox > 0;

            dbContext.Set<StepOutboxRow>().Add(new StepOutboxRow { Note = $"second:{row.Id}" });
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    [Retain("sd-lifecycle", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000003")]
    private sealed class SoftDeleteLifecycleRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class SoftDeleteLifecycleDbContext(
        DbContextOptions<SoftDeleteLifecycleDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<SoftDeleteLifecycleRow>(e =>
            {
                e.ToTable("it_sd_lifecycle_rows", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    [Retain("misc-sd", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000004")]
    private sealed class MiscSoftDeleteRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
        public string? Note { get; set; }
    }

    [Retain("misc-anon", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000005")]
    private sealed class MiscAnonymiseRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.Null)]
        public string? Email { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("misc-valid", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000006")]
    private sealed class MiscValidPurgeRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MisconfiguredEntitiesDbContext(
        DbContextOptions<MisconfiguredEntitiesDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MiscSoftDeleteRow>(e =>
            {
                e.ToTable("it_misc_sd_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MiscAnonymiseRow>(e =>
            {
                e.ToTable("it_misc_anon_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MiscValidPurgeRow>(e =>
            {
                e.ToTable("it_misc_valid_rows", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    [Retain("tpt-step", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000007")]
    private class TptStepBase
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TptStepDerived : TptStepBase
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class TptStepDbContext(DbContextOptions<TptStepDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TptStepBase>(e =>
            {
                e.ToTable("it_tpt_step_bases", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TptStepDerived>(e =>
            {
                e.ToTable("it_tpt_step_derived", "public");
            });
            modelBuilder.Entity<StepOutboxRow>(e =>
            {
                e.ToTable("it_tpt_step_outbox", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    private sealed class TptStepObservationStore
    {
        public string ExternalConnectionString { get; set; } = string.Empty;
        public List<int> CapturedIds { get; } = [];
        public bool ExternalConnSawOutboxMidSweep { get; set; }
    }

    private sealed class TptStepOutboxRecorder(
        TptStepDbContext dbContext,
        TptStepObservationStore store
    ) : IRetentionStep<TptStepBase>
    {
        public async Task ExecuteAsync(
            TptStepBase row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            store.CapturedIds.Add(row.Id);
            dbContext.Set<StepOutboxRow>().Add(new StepOutboxRow { Note = $"tpt:{row.Id}" });
            await dbContext.SaveChangesAsync(cancellationToken);

            if (!string.IsNullOrEmpty(store.ExternalConnectionString))
            {
                await using var conn = new NpgsqlConnection(store.ExternalConnectionString);
                await conn.OpenAsync(cancellationToken);
                var count = await ExecuteScalarInt64Async(
                    conn,
                    "SELECT COUNT(*) FROM public.it_tpt_step_outbox;"
                );
                store.ExternalConnSawOutboxMidSweep = count > 0;
            }
        }
    }

    private sealed class TptFailingStep : IRetentionStep<TptStepBase>
    {
        public Task ExecuteAsync(
            TptStepBase row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("tpt-step-boom");
    }

    private sealed class MarkerOmittingSoftDeleteWriter : ISoftDeleteWriter
    {
        public string MarkerPropertyName => "DeletedAt";

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context) =>
            [new ColumnAssignment.Set("Note", "should-not-write")];
    }

    private sealed class NullAssignmentsSoftDeleteWriter : ISoftDeleteWriter
    {
        public string MarkerPropertyName => "DeletedAt";

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context) =>
            null!;
    }

    private sealed class EmptyAssignmentsSoftDeleteWriter : ISoftDeleteWriter
    {
        public string MarkerPropertyName => "DeletedAt";

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context) =>
            [];
    }

    private sealed class WhitespaceMarkerSoftDeleteWriter : ISoftDeleteWriter
    {
        public string MarkerPropertyName => "   ";

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context) =>
            [new ColumnAssignment.Set("DeletedAt", context.Now)];
    }

    private sealed class WhitespacePropertySoftDeleteWriter : ISoftDeleteWriter
    {
        public string MarkerPropertyName => "DeletedAt";

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context) =>
            [
                new ColumnAssignment.Set("   ", "bad"),
                new ColumnAssignment.Set("DeletedAt", context.Now),
            ];
    }

    private sealed class UnregisteredDependency;

    private sealed class UnresolvableAnonymiseFactory(UnregisteredDependency dependency)
        : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context) => dependency.ToString();
    }

    [Retain("misc-unresolvable-factory", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000008")]
    private sealed class MiscUnresolvableFactoryRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(UnresolvableAnonymiseFactory))]
        public string Secret { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class UnresolvableFactoryDbContext(
        DbContextOptions<UnresolvableFactoryDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MiscUnresolvableFactoryRow>(e =>
            {
                e.ToTable("it_misc_unresolvable_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MiscValidPurgeRow>(e =>
            {
                e.ToTable("it_misc_valid_rows", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    private sealed class OffsetObservationStore
    {
        public DateTimeOffset? WriterNow { get; set; }
        public DateTimeOffset? HookNow { get; set; }
        public DateTimeOffset? FactoryNow { get; set; }
        public DateTimeOffset? SoftDeleteStepAt { get; set; }
        public DateTimeOffset? AnonymiseStepAt { get; set; }
        public DateTimeOffset? PurgeStepAt { get; set; }
    }

    private sealed class RecordingSoftDeleteWriter(OffsetObservationStore store) : ISoftDeleteWriter
    {
        public string MarkerPropertyName => "DeletedAt";

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)
        {
            store.WriterNow = context.Now;
            return [new ColumnAssignment.Set("DeletedAt", context.Now)];
        }
    }

    private sealed class OffsetRecordingFactory(OffsetObservationStore store)
        : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context)
        {
            store.FactoryNow = context.Now;
            var sign = context.Now.Offset < TimeSpan.Zero ? "-" : "+";
            var abs = context.Now.Offset.Duration();
            return $"offset:{sign}{abs:hh\\:mm}";
        }
    }

    [Retain("offset-sd", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000009")]
    private sealed class OffsetSoftDeleteRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [Retain("offset-anon", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-00000000000a")]
    private sealed class OffsetAnonymiseRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(OffsetRecordingFactory))]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
        public string? UpdatedBy { get; set; }
    }

    [Retain("offset-purge", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-00000000000b")]
    private sealed class OffsetPurgeRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class OffsetPropagationDbContext(
        DbContextOptions<OffsetPropagationDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<OffsetSoftDeleteRow>(e =>
            {
                e.ToTable("it_offset_sd_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<OffsetAnonymiseRow>(e =>
            {
                e.ToTable("it_offset_anon_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<OffsetPurgeRow>(e =>
            {
                e.ToTable("it_offset_purge_rows", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    private sealed class OffsetSoftDeleteStep(OffsetObservationStore store)
        : IRetentionStep<OffsetSoftDeleteRow>
    {
        public Task ExecuteAsync(
            OffsetSoftDeleteRow row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            store.SoftDeleteStepAt = context.At;
            return Task.CompletedTask;
        }
    }

    private sealed class OffsetAnonymiseStep(OffsetObservationStore store)
        : IRetentionStep<OffsetAnonymiseRow>
    {
        public Task ExecuteAsync(
            OffsetAnonymiseRow row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            store.AnonymiseStepAt = context.At;
            return Task.CompletedTask;
        }
    }

    private sealed class OffsetPurgeStep(OffsetObservationStore store)
        : IRetentionStep<OffsetPurgeRow>
    {
        public Task ExecuteAsync(
            OffsetPurgeRow row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            store.PurgeStepAt = context.At;
            return Task.CompletedTask;
        }
    }

    private sealed class NonNullJsonbArrayFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context) => new[] { "{\"redacted\": true}" };
    }

    private sealed class NonNullCitextArrayFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context) =>
            new[] { "redacted@example.invalid" };
    }

    private sealed class NonNullVarcharArrayFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context) => new[] { "redacted-tag" };
    }

    private sealed class NonNullTimestampTzArrayFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.PerRow;

        public object? Create(AnonymiseValueContext context) => new[] { _sweepAt };
    }

    [Retain("typed-arrays", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-00000000000c")]
    private sealed class TypedArrayColumnsRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }

        [AnonymiseWith(typeof(NonNullJsonbArrayFactory))]
        public string[] Docs { get; set; } = [];

        [AnonymiseWith(typeof(NonNullCitextArrayFactory))]
        public string[] Emails { get; set; } = [];

        [AnonymiseWith(typeof(NonNullVarcharArrayFactory))]
        public string[] Tags { get; set; } = [];

        [AnonymiseWith(typeof(NonNullTimestampTzArrayFactory))]
        public DateTimeOffset[] Stamps { get; set; } = [];

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class TypedArrayColumnsDbContext(
        DbContextOptions<TypedArrayColumnsDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TypedArrayColumnsRow>(e =>
            {
                e.ToTable("it_typed_array_columns", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Docs).HasColumnType("jsonb[]");
                e.Property(x => x.Emails).HasColumnType("citext[]");
                e.Property(x => x.Tags).HasColumnType("varchar(50)[]");
                e.Property(x => x.Stamps).HasColumnType("timestamp(6) with time zone[]");
            });
        }
    }

    private readonly record struct MyAnchorDto(DateTimeOffset Value);

    private readonly record struct MyAnchorDateOnly(DateOnly Value);

    [Retain("vc-dto", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-00000000000d")]
    private sealed class ConvertedDtoAnchorRow
    {
        public int Id { get; set; }
        public MyAnchorDto Anchor { get; set; }
    }

    [Retain("vc-dateonly", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-00000000000e")]
    private sealed class ConvertedDateOnlyAnchorRow
    {
        public int Id { get; set; }
        public MyAnchorDateOnly Anchor { get; set; }
    }

    [Retain("vc-nullable-dateonly", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-00000000000f")]
    private sealed class ConvertedNullableDateOnlyAnchorRow
    {
        public int Id { get; set; }
        public MyAnchorDateOnly? Anchor { get; set; }
    }

    private sealed class AnchorConverterSweepDbContext(
        DbContextOptions<AnchorConverterSweepDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<ConvertedDtoAnchorRow>(e =>
            {
                e.ToTable("it_vc_dto_rows", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.Anchor).HasConversion(v => v.Value, v => new MyAnchorDto(v));
            });
            modelBuilder.Entity<ConvertedDateOnlyAnchorRow>(e =>
            {
                e.ToTable("it_vc_dateonly_rows", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.Anchor).HasConversion(v => v.Value, v => new MyAnchorDateOnly(v));
            });
            modelBuilder.Entity<ConvertedNullableDateOnlyAnchorRow>(e =>
            {
                e.ToTable("it_vc_nullable_dateonly_rows", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.Property(x => x.Anchor)
                    .HasConversion(
                        v => v.HasValue ? v.Value.Value : (DateOnly?)null,
                        v => v.HasValue ? new MyAnchorDateOnly(v.Value) : null
                    );
            });
        }
    }

    [Retain("set-default-parent", "Anchor")]
    [RetentionEntityId("d6000000-0000-0000-0000-000000000010")]
    private sealed class SetDefaultParentRow
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class SetDefaultChildRow
    {
        public int Id { get; set; }
        public int ParentId { get; set; }
    }

    private sealed class SetDefaultFkDbContext(DbContextOptions<SetDefaultFkDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<SetDefaultParentRow>(e =>
            {
                e.ToTable("it_set_default_parents", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<SetDefaultChildRow>(e =>
            {
                e.ToTable("it_set_default_children", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Id).ValueGeneratedNever();
                e.HasOne<SetDefaultParentRow>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .HasConstraintName("fk_set_default_child_parent")
                    .OnDelete(DeleteBehavior.Restrict);
            });
        }
    }
}
