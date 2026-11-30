using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Holds.Infrastructure;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Cohort.Modules.Retention.Application;
using Cohort.Modules.Retention.Application.Ports;
using Cohort.Modules.Retention.Infrastructure;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using NpgsqlTypes;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class RetentionErasurePipelineTests(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Caller_transaction_throws_without_active_tx_and_commits_or_rolls_back_atomically_when_active()
    {
        var subjectId = Guid.Parse("11111111-1111-1111-1111-111111111111");
        var otherSubjectId = Guid.Parse("22222222-2222-2222-2222-222222222222");

        await using var host = await CreateHostAsync<CallerTxDbContext>(
            new StaticRuleProvider(
                (
                    "caller-purge",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.SoftDelete)
                ),
                (
                    "caller-anon",
                    new RetentionRule(RetentionPeriod.FromYears(7), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt")
        );

        host.Context.Set<CallerPurgeRow>()
            .AddRange([
                new CallerPurgeRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(10),
                },
                new CallerPurgeRow
                {
                    Id = 2,
                    UserId = otherSubjectId,
                    Anchor = _asOf.AddDays(10),
                },
            ]);
        host.Context.Set<CallerAnonRow>()
            .AddRange([
                new CallerAnonRow
                {
                    Id = 10,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(10),
                    Email = "alice@example.com",
                },
                new CallerAnonRow
                {
                    Id = 11,
                    UserId = otherSubjectId,
                    Anchor = _asOf.AddDays(10),
                    Email = "bob@example.com",
                },
            ]);
        await host.Context.SaveChangesAsync();

        // 1. No active caller transaction -> throws InvalidOperationException, 0 rows touched,
        // 0 retention_runs rows.
        var scope = ErasureScope.For("user", subjectId);
        var noTxAct = () =>
            host.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    scope,
                    at: _asOf,
                    transaction: ErasureTransaction.Caller
                )
            );
        await noTxAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*ErasureTransaction.Caller*");

        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.ep_caller_purge"
            )
        )
            .Should()
            .Be(2);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.retention_runs"
            )
        )
            .Should()
            .Be(0);

        // 2. Active caller transaction rolled back -> erased rows and ledger rows roll back
        // atomically.
        Guid rolledBackRunId;
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            var rolledBack = await host.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    scope,
                    at: _asOf,
                    transaction: ErasureTransaction.Caller
                )
            );
            rolledBackRunId = rolledBack.SweepId;
            rolledBack.Complete.Should().BeTrue();
            rolledBack.Scope.Should().Be(scope);
            rolledBack.EntityFailures.Should().BeEmpty();
            rolledBack.Counts.Should().HaveCount(2);
            rolledBack
                .Counts.Single(c => c.EntityType == typeof(CallerPurgeRow))
                .Affected.Should()
                .Be(1);
            rolledBack
                .Counts.Single(c => c.EntityType == typeof(CallerAnonRow))
                .Affected.Should()
                .Be(1);

            await tx.RollbackAsync();
        }

        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.ep_caller_purge"
            )
        )
            .Should()
            .Be(2);
        (await ReadEmailAsync(host.Database.AdminConnectionString, "public.ep_caller_anon", 10))
            .Should()
            .Be("alice@example.com");
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_runs",
                rolledBackRunId
            )
        )
            .Should()
            .Be(0);
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_entity_summaries",
                rolledBackRunId
            )
        )
            .Should()
            .Be(0);

        // 3. Active caller transaction committed -> erased rows + count-only ledger commit with
        // 0 retention_run_rows.
        Guid committedRunId;
        await using (var tx = await host.Context.Database.BeginTransactionAsync())
        {
            var committed = await host.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(
                    scope,
                    at: _asOf,
                    transaction: ErasureTransaction.Caller
                )
            );
            committedRunId = committed.SweepId;
            committed.Complete.Should().BeTrue();
            committed.Scope.Should().Be(scope);
            committed.EntityFailures.Should().BeEmpty();
            committed
                .Counts.Single(c => c.EntityType == typeof(CallerPurgeRow))
                .Strategy.Should()
                .Be(RetentionStrategy.Purge);
            committed
                .Counts.Single(c => c.EntityType == typeof(CallerAnonRow))
                .Strategy.Should()
                .Be(RetentionStrategy.Anonymise);

            await tx.CommitAsync();
        }

        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.ep_caller_purge"
            )
        )
            .Should()
            .Be(1);
        (await ReadEmailAsync(host.Database.AdminConnectionString, "public.ep_caller_anon", 10))
            .Should()
            .Be("[redacted]");
        (await ReadEmailAsync(host.Database.AdminConnectionString, "public.ep_caller_anon", 11))
            .Should()
            .Be("bob@example.com");
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_runs",
                committedRunId
            )
        )
            .Should()
            .Be(1);
        (await ReadRunKindAndStatusAsync(host.Database.AdminConnectionString, committedRunId))
            .Should()
            .Be(("erasure", "completed"));
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_entity_summaries",
                committedRunId
            )
        )
            .Should()
            .Be(2);
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows",
                committedRunId
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Erases_across_multi_subject_columns_value_converter_tph_tpt_and_tpc_with_zero_run_rows()
    {
        var subjectId = Guid.Parse("33333333-3333-3333-3333-333333333333");
        var otherId = Guid.Parse("44444444-4444-4444-4444-444444444444");
        var tagSubject = new SubjectTag("tag-alice");
        var tagOther = new SubjectTag("tag-bob");

        await using var host = await CreateHostAsync<ShapesDbContext>(
            new StaticRuleProvider(
                (
                    "multi-col",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "vc-subject",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "tph-base",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "tph-child",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "tpt-purge-base",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "tpt-purge",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "tpt-anon-base",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Anonymise)
                ),
                (
                    "tpt-anon",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Anonymise)
                ),
                (
                    "tpc-base",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "single-factory-anon",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            extraRegistrations: services => services.AddSingleton<PrefixTokenFactory>()
        );
        host.Context.Set<MultiSubjectMessage>()
            .AddRange([
                new MultiSubjectMessage
                {
                    Id = 1,
                    SenderId = subjectId,
                    RecipientId = otherId,
                    Anchor = _asOf,
                },
                new MultiSubjectMessage
                {
                    Id = 2,
                    SenderId = otherId,
                    RecipientId = subjectId,
                    Anchor = _asOf,
                },
                new MultiSubjectMessage
                {
                    Id = 3,
                    SenderId = otherId,
                    RecipientId = otherId,
                    Anchor = _asOf,
                },
            ]);

        // ValueConverter-backed subject column (separate kind "tag").
        host.Context.Set<ConvertedSubjectRow>()
            .AddRange([
                new ConvertedSubjectRow
                {
                    Id = 1,
                    Tag = tagSubject,
                    Anchor = _asOf,
                },
                new ConvertedSubjectRow
                {
                    Id = 2,
                    Tag = tagOther,
                    Anchor = _asOf,
                },
            ]);

        // TPH hierarchy.
        host.Context.Set<TphErasureBase>()
            .AddRange([
                new TphErasureBase
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
                new TphErasureBase
                {
                    Id = 2,
                    UserId = otherId,
                    Anchor = _asOf,
                },
                new TphErasureChild
                {
                    Id = 3,
                    UserId = subjectId,
                    Anchor = _asOf,
                    Extra = "child-match",
                },
                new TphErasureChild
                {
                    Id = 4,
                    UserId = otherId,
                    Anchor = _asOf,
                    Extra = "child-other",
                },
            ]);

        // TPT Purge (subject on ancestor table AND subject on owning table).
        host.Context.Set<TptPurgeChild>()
            .AddRange([
                new TptPurgeChild
                {
                    Id = 1,
                    AncestorUserId = subjectId,
                    OwningUserId = otherId,
                    Anchor = _asOf,
                },
                new TptPurgeChild
                {
                    Id = 2,
                    AncestorUserId = otherId,
                    OwningUserId = subjectId,
                    Anchor = _asOf,
                },
                new TptPurgeChild
                {
                    Id = 3,
                    AncestorUserId = otherId,
                    OwningUserId = otherId,
                    Anchor = _asOf,
                },
            ]);

        // TPT Anonymise (subject on ancestor table, anonymise member on owning table + factory).
        host.Context.Set<TptAnonChild>()
            .AddRange([
                new TptAnonChild
                {
                    Id = 1,
                    AncestorUserId = subjectId,
                    Anchor = _asOf,
                    SecretNote = "secret-alice",
                    Token = "tok-1",
                },
                new TptAnonChild
                {
                    Id = 2,
                    AncestorUserId = otherId,
                    Anchor = _asOf,
                    SecretNote = "secret-bob",
                    Token = "tok-2",
                },
            ]);

        // TPC abstract base with concrete tables and custom column names.
        host.Context.Set<TpcErasureAlpha>()
            .AddRange([
                new TpcErasureAlpha
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
                new TpcErasureAlpha
                {
                    Id = 2,
                    UserId = otherId,
                    Anchor = _asOf,
                },
            ]);
        host.Context.Set<TpcErasureBeta>()
            .AddRange([
                new TpcErasureBeta
                {
                    Id = 3,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
                new TpcErasureBeta
                {
                    Id = 4,
                    UserId = otherId,
                    Anchor = _asOf,
                },
            ]);

        // Single-table per-row factory anonymisation (exercises ExecuteSingleTableValuesUpdateAsync
        // with RecordRowKeys = false).
        host.Context.Set<SingleTableFactoryAnonRow>()
            .AddRange([
                new SingleTableFactoryAnonRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                    Email = "alice-factory@example.com",
                    Token = "single-tok-1",
                },
                new SingleTableFactoryAnonRow
                {
                    Id = 2,
                    UserId = otherId,
                    Anchor = _asOf,
                    Email = "bob-factory@example.com",
                    Token = "single-tok-2",
                },
            ]);

        await host.Context.SaveChangesAsync();

        var userScope = ErasureScope.For("user", subjectId);
        var userResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(userScope, at: _asOf)
        );

        userResult.Complete.Should().BeTrue();
        userResult.Scope.Should().Be(userScope);
        userResult.EntityFailures.Should().BeEmpty();
        userResult
            .Counts.Single(c => c.EntityType == typeof(MultiSubjectMessage))
            .Affected.Should()
            .Be(2);
        userResult
            .Counts.Single(c => c.EntityType == typeof(TphErasureBase))
            .Affected.Should()
            .Be(1);
        userResult
            .Counts.Single(c => c.EntityType == typeof(TphErasureChild))
            .Affected.Should()
            .Be(1);
        userResult
            .Counts.Single(c => c.EntityType == typeof(TptPurgeChild))
            .Affected.Should()
            .Be(2);
        userResult.Counts.Single(c => c.EntityType == typeof(TptAnonChild)).Affected.Should().Be(1);
        userResult
            .Counts.Single(c => c.EntityType == typeof(TpcErasureBase))
            .Affected.Should()
            .Be(2);
        userResult
            .Counts.Single(c => c.EntityType == typeof(SingleTableFactoryAnonRow))
            .Affected.Should()
            .Be(1);

        // Verify post-states.
        var remainingMessages = await host
            .Context.Set<MultiSubjectMessage>()
            .AsNoTracking()
            .Select(m => m.Id)
            .ToListAsync();
        remainingMessages.Should().Equal([3]);

        var remainingTptPurge = await host
            .Context.Set<TptPurgeChild>()
            .AsNoTracking()
            .Select(x => x.Id)
            .ToListAsync();
        remainingTptPurge.Should().Equal([3]);

        var tptAnonRows = await host
            .Context.Set<TptAnonChild>()
            .AsNoTracking()
            .OrderBy(x => x.Id)
            .ToListAsync();
        tptAnonRows[0].SecretNote.Should().Be("[redacted]");
        tptAnonRows[0].Token.Should().Be("factory:tok-1");
        tptAnonRows[0].AnonymisedAt.Should().Be(_asOf);
        tptAnonRows[1].SecretNote.Should().Be("secret-bob");
        tptAnonRows[1].Token.Should().Be("tok-2");
        tptAnonRows[1].AnonymisedAt.Should().BeNull();

        (await host.Context.Set<TpcErasureAlpha>().AsNoTracking().Select(x => x.Id).ToListAsync())
            .Should()
            .Equal([2]);
        (await host.Context.Set<TpcErasureBeta>().AsNoTracking().Select(x => x.Id).ToListAsync())
            .Should()
            .Equal([4]);

        var singleFactoryRows = await host
            .Context.Set<SingleTableFactoryAnonRow>()
            .AsNoTracking()
            .OrderBy(x => x.Id)
            .ToListAsync();
        singleFactoryRows[0].Email.Should().Be("[redacted]");
        singleFactoryRows[0].Token.Should().Be("factory:single-tok-1");
        singleFactoryRows[0].AnonymisedAt.Should().Be(_asOf);
        singleFactoryRows[1].Email.Should().Be("bob-factory@example.com");
        singleFactoryRows[1].Token.Should().Be("single-tok-2");
        singleFactoryRows[1].AnonymisedAt.Should().BeNull();

        // ValueConverter subject kind "tag" should have been untouched by "user" erasure.
        (await host.Context.Set<ConvertedSubjectRow>().AsNoTracking().CountAsync()).Should().Be(2);

        var tagScope = ErasureScope.For("tag", tagSubject);
        var tagResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(tagScope, at: _asOf)
        );
        tagResult.Complete.Should().BeTrue();
        tagResult.Scope.Should().Be(tagScope);
        tagResult.EntityFailures.Should().BeEmpty();
        tagResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(ConvertedSubjectRow))
            .Which.Affected.Should()
            .Be(1);
        (
            await host
                .Context.Set<ConvertedSubjectRow>()
                .AsNoTracking()
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2]);

        // Zero retention_run_rows across both erasure runs.
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows",
                userResult.SweepId
            )
        )
            .Should()
            .Be(0);
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows",
                tagResult.SweepId
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Positive_LegalMin_protects_rows_after_cutoff_and_null_anchors_while_erasing_boundary_and_zero_legal_min_rows()
    {
        var subjectId = Guid.Parse("55555555-5555-5555-5555-555555555555");
        var otherId = Guid.Parse("66666666-6666-6666-6666-666666666666");

        // asOf = 2026-06-15T12:00:00Z, LegalMin = 30 days -> cutoff = 2026-05-16T12:00:00Z
        // (DateOnly: 2026-05-16).
        var cutoffUtc = new DateTimeOffset(2026, 5, 16, 12, 0, 0, TimeSpan.Zero);
        var cutoffDate = new DateOnly(2026, 5, 16);

        await using var host = await CreateHostAsync<LegalMinDbContext>(
            new StaticRuleProvider(
                (
                    "lm-ts",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(30)
                    )
                ),
                (
                    "lm-zero",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.Zero
                    )
                ),
                (
                    "lm-date",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(30)
                    )
                ),
                (
                    "lm-tpt-base",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(30)
                    )
                ),
                (
                    "lm-tpt",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(30)
                    )
                )
            ),
            options => options.SingleTenant().TimeZone("UTC")
        );

        host.Context.Set<LegalMinTimestampRow>()
            .AddRange([
                // Exact boundary (anchor == cutoff) -> erased.
                new LegalMinTimestampRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = cutoffUtc,
                },
                // 1 second after cutoff -> protected (RetainedCount).
                new LegalMinTimestampRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = cutoffUtc.AddSeconds(1),
                },
                // NULL anchor with positive LegalMin -> protected (RetainedCount).
                new LegalMinTimestampRow
                {
                    Id = 3,
                    UserId = subjectId,
                    Anchor = null,
                },
                // Other subject after cutoff -> must NOT be counted in RetainedCount or erased.
                new LegalMinTimestampRow
                {
                    Id = 4,
                    UserId = otherId,
                    Anchor = cutoffUtc.AddDays(5),
                },
            ]);

        host.Context.Set<LegalMinZeroRow>()
            .AddRange([
                // Future anchor + NULL anchor with LegalMin == Zero -> both erased.
                new LegalMinZeroRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddYears(2),
                },
                new LegalMinZeroRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = null,
                },
                new LegalMinZeroRow
                {
                    Id = 3,
                    UserId = otherId,
                    Anchor = _asOf.AddYears(2),
                },
            ]);

        host.Context.Set<LegalMinDateOnlyRow>()
            .AddRange([
                new LegalMinDateOnlyRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = cutoffDate,
                },
                new LegalMinDateOnlyRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = cutoffDate.AddDays(1),
                },
                new LegalMinDateOnlyRow
                {
                    Id = 3,
                    UserId = subjectId,
                    Anchor = null,
                },
                new LegalMinDateOnlyRow
                {
                    Id = 4,
                    UserId = otherId,
                    Anchor = cutoffDate.AddDays(1),
                },
            ]);

        host.Context.Set<LegalMinTptChild>()
            .AddRange([
                new LegalMinTptChild
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = cutoffUtc,
                },
                new LegalMinTptChild
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = cutoffUtc.AddSeconds(1),
                },
                new LegalMinTptChild
                {
                    Id = 3,
                    UserId = subjectId,
                    Anchor = null,
                },
                new LegalMinTptChild
                {
                    Id = 4,
                    UserId = otherId,
                    Anchor = cutoffUtc.AddDays(1),
                },
            ]);

        await host.Context.SaveChangesAsync();

        var result = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );

        result.EntityFailures.Should().BeEmpty();
        result.Complete.Should().BeFalse();

        var tsCount = result.Counts.Single(c => c.EntityType == typeof(LegalMinTimestampRow));
        tsCount.Affected.Should().Be(1);
        tsCount.RetainedCount.Should().Be(2);
        tsCount.NullAnchorCount.Should().Be(0);
        (
            await host
                .Context.Set<LegalMinTimestampRow>()
                .AsNoTracking()
                .OrderBy(x => x.Id)
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2, 3, 4]);

        var zeroCount = result.Counts.Single(c => c.EntityType == typeof(LegalMinZeroRow));
        zeroCount.Affected.Should().Be(2);
        zeroCount.RetainedCount.Should().Be(0);
        zeroCount.NullAnchorCount.Should().Be(0);
        (await host.Context.Set<LegalMinZeroRow>().AsNoTracking().Select(x => x.Id).ToListAsync())
            .Should()
            .Equal([3]);

        var dateCount = result.Counts.Single(c => c.EntityType == typeof(LegalMinDateOnlyRow));
        dateCount.Affected.Should().Be(1);
        dateCount.RetainedCount.Should().Be(2);
        dateCount.NullAnchorCount.Should().Be(0);
        (
            await host
                .Context.Set<LegalMinDateOnlyRow>()
                .AsNoTracking()
                .OrderBy(x => x.Id)
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2, 3, 4]);

        var tptCount = result.Counts.Single(c => c.EntityType == typeof(LegalMinTptChild));
        tptCount.Affected.Should().Be(1);
        tptCount.RetainedCount.Should().Be(2);
        tptCount.NullAnchorCount.Should().Be(0);
        (
            await host
                .Context.Set<LegalMinTptChild>()
                .AsNoTracking()
                .OrderBy(x => x.Id)
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2, 3, 4]);

        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows",
                result.SweepId
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Missing_rule_records_entity_failure_touches_zero_rows_and_continues_remaining_entities()
    {
        var subjectId = Guid.Parse("77777777-7777-7777-7777-777777777777");

        await using var host = await CreateHostAsync<MissingRuleDbContext>(
            new StaticRuleProvider(
                ("missing-rule", null),
                (
                    "present-rule",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant()
        );

        host.Context.Set<MissingRuleRow>()
            .Add(
                new MissingRuleRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                }
            );
        host.Context.Set<PresentRuleRow>()
            .Add(
                new PresentRuleRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                }
            );
        await host.Context.SaveChangesAsync();

        var result = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );

        result
            .EntityFailures.Should()
            .ContainSingle(f => f.Contains("missing-rule", StringComparison.Ordinal));
        result.Counts.Should().ContainSingle(c => c.EntityType == typeof(PresentRuleRow));
        result.Counts.Single().Affected.Should().Be(1);

        (await host.Context.Set<MissingRuleRow>().AsNoTracking().CountAsync()).Should().Be(1);
        (await host.Context.Set<PresentRuleRow>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task Missing_rule_provider_throws_InvalidOperationException()
    {
        var subjectId = Guid.Parse("77777777-7777-7777-7777-777777777778");

        await using var host = await CreateHostAsync<MissingRuleDbContext>(
            ruleProvider: null,
            options => options.SingleTenant()
        );

        var act = () =>
            host.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
            );

        await act.Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*IRetentionRuleProvider*");
    }

    [Fact]
    public async Task In_transaction_steps_receive_pre_mutation_entities_and_actual_erasure_strategy_with_zero_run_rows()
    {
        var subjectId = Guid.Parse("88888888-8888-8888-8888-888888888888");
        var recorder = new StepRecorder();

        await using var host = await CreateHostAsync<StepErasureDbContext>(
            new StaticRuleProvider(
                // Rule says SoftDelete, but erasure overrides to Purge and passes Purge to step.
                (
                    "step-purge",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.SoftDelete)
                ),
                // Rule says Purge, but [Anonymise] forces erasure to override to Anonymise.
                (
                    "step-anon",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            extraRegistrations: services =>
            {
                services.AddSingleton(recorder);
                services.AddRetirementStep<StepPurgeRow, RecordingPurgeStep>();
                services.AddRetirementStep<StepAnonRow, RecordingAnonStep>();
            }
        );

        host.Context.Set<StepPurgeRow>()
            .Add(
                new StepPurgeRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                    Label = "pre-purge",
                }
            );
        host.Context.Set<StepAnonRow>()
            .Add(
                new StepAnonRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = _asOf,
                    Email = "pre-anon@example.com",
                }
            );
        await host.Context.SaveChangesAsync();

        var result = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );

        result.EntityFailures.Should().BeEmpty();
        recorder
            .Events.Should()
            .ContainSingle(e =>
                e.Entity == "StepPurgeRow"
                && e.Payload == "pre-purge"
                && e.Strategy == RetentionStrategy.Purge
            );
        recorder
            .Events.Should()
            .ContainSingle(e =>
                e.Entity == "StepAnonRow"
                && e.Payload == "pre-anon@example.com"
                && e.Strategy == RetentionStrategy.Anonymise
            );

        (await host.Context.Set<StepPurgeRow>().AsNoTracking().CountAsync()).Should().Be(0);
        (await host.Context.Set<StepAnonRow>().AsNoTracking().SingleAsync())
            .Email.Should()
            .Be("[redacted]");
        (
            await CountRunRowsByRunIdAsync(
                host.Database.AdminConnectionString,
                "public.retention_run_rows",
                result.SweepId
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task Multi_tenant_isolation_and_single_tenant_validation_are_enforced()
    {
        var tenantA = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var tenantB = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var subjectId = Guid.Parse("99999999-9999-9999-9999-999999999999");

        await using var multiHost = await CreateHostAsync<MultiTenantErasureDbContext>(
            new StaticRuleProvider(
                (
                    "mt-tenanted",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                ),
                (
                    "mt-tenantless",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                )
            ),
            options => options.MultiTenant("TenantId")
        );

        multiHost
            .Context.Set<TenantedErasureRow>()
            .AddRange([
                new TenantedErasureRow
                {
                    Id = 1,
                    TenantId = tenantA,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
                new TenantedErasureRow
                {
                    Id = 2,
                    TenantId = tenantB,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
            ]);
        multiHost
            .Context.Set<TenantlessErasureRow>()
            .Add(
                new TenantlessErasureRow
                {
                    Id = 10,
                    UserId = subjectId,
                    Anchor = _asOf,
                }
            );
        await multiHost.Context.SaveChangesAsync();

        // Empty Tenant.Id throws ArgumentException.
        var emptyTenantAct = () =>
            multiHost.Erasure.ExecuteAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(Guid.Empty),
                    ErasureScope.For("user", subjectId),
                    at: _asOf
                )
            );
        await emptyTenantAct.Should().ThrowAsync<ArgumentException>();

        // Tenanted erasure erases only tenantA's rows; tenantB and tenantless rows stay intact.
        var tenantedResult = await multiHost.Erasure.ExecuteAsync(
            RetentionErasureRequest.Tenanted(
                new TenantContext(tenantA),
                ErasureScope.For("user", subjectId),
                at: _asOf
            )
        );
        tenantedResult.Complete.Should().BeTrue();
        tenantedResult.EntityFailures.Should().BeEmpty();
        tenantedResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TenantedErasureRow));
        tenantedResult.Counts.Single().Affected.Should().Be(1);
        tenantedResult.Counts.Single().TenantId.Should().Be(tenantA);

        (
            await multiHost
                .Context.Set<TenantedErasureRow>()
                .AsNoTracking()
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2]);
        (await multiHost.Context.Set<TenantlessErasureRow>().AsNoTracking().CountAsync())
            .Should()
            .Be(1);

        // Untenanted erasure in MultiTenant mode erases only [RetentionTenantless] entities.
        var untenantedResult = await multiHost.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );
        untenantedResult.Complete.Should().BeTrue();
        untenantedResult.EntityFailures.Should().BeEmpty();
        untenantedResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(TenantlessErasureRow));
        untenantedResult.Counts.Single().Affected.Should().Be(1);

        (
            await multiHost
                .Context.Set<TenantedErasureRow>()
                .AsNoTracking()
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([2]);
        (await multiHost.Context.Set<TenantlessErasureRow>().AsNoTracking().CountAsync())
            .Should()
            .Be(0);

        // Tenanted request in SingleTenant mode throws InvalidOperationException.
        await using var singleHost = await CreateHostAsync<MissingRuleDbContext>(
            new StaticRuleProvider(
                ("missing-rule", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
                ("present-rule", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
            ),
            options => options.SingleTenant()
        );
        var singleAct = () =>
            singleHost.Erasure.ExecuteAsync(
                RetentionErasureRequest.Tenanted(
                    new TenantContext(tenantA),
                    ErasureScope.For("user", subjectId),
                    at: _asOf
                )
            );
        await singleAct
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*SingleTenant*");
    }

    [Fact]
    public async Task Child_first_ordering_and_active_hold_block_parent_purge()
    {
        var subjectId = Guid.Parse("cccccccc-cccc-cccc-cccc-cccccccccccc");

        await using var host = await CreateHostAsync<FkOrderingDbContext>(
            new StaticRuleProvider(
                (
                    "fk-parent",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                ),
                (
                    "fk-child",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant()
        );

        host.Context.Set<FkParentRow>()
            .AddRange([
                new FkParentRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
                new FkParentRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
            ]);
        host.Context.Set<FkChildRow>()
            .AddRange([
                new FkChildRow
                {
                    Id = 10,
                    ParentId = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
                new FkChildRow
                {
                    Id = 20,
                    ParentId = 2,
                    UserId = subjectId,
                    Anchor = _asOf,
                },
            ]);
        await host.Context.SaveChangesAsync();

        // Hold child 20 so parent 2 is blocked by FK while child 10 + parent 1 erase cleanly
        // child-first.
        var holdOutcome = await host.Holds.PlaceAsync(
            new PlaceHoldRequest(
                HoldId: Guid.NewGuid(),
                Row: RetainedRow.ForKey(
                    Guid.Parse("e4000000-0000-0000-0000-000000000022"),
                    null,
                    20
                ),
                Reason: "legal hold",
                ExpiresAt: _asOf.AddDays(30)
            )
        );
        holdOutcome.Should().Be(PlaceHoldOutcome.Placed);

        var result = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
        );

        result.EntityFailures.Should().BeEmpty();
        var childCount = result.Counts.Single(c => c.EntityType == typeof(FkChildRow));
        childCount.Affected.Should().Be(1);
        childCount.HeldCount.Should().Be(1);

        var parentCount = result.Counts.Single(c => c.EntityType == typeof(FkParentRow));
        parentCount.Affected.Should().Be(1);
        parentCount.BlockedCount.Should().Be(1);

        (await host.Context.Set<FkChildRow>().AsNoTracking().Select(x => x.Id).ToListAsync())
            .Should()
            .Equal([20]);
        (await host.Context.Set<FkParentRow>().AsNoTracking().Select(x => x.Id).ToListAsync())
            .Should()
            .Equal([2]);
    }

    [Fact]
    public async Task Unhandled_exception_during_erasure_marks_run_failed_in_ledger()
    {
        var subjectId = Guid.Parse("dddddddd-dddd-dddd-dddd-dddddddddddd");

        await using var host = await CreateHostAsync<StepErasureDbContext>(
            new StaticRuleProvider(
                (
                    "step-purge",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Purge)
                ),
                (
                    "step-anon",
                    new RetentionRule(RetentionPeriod.FromYears(5), RetentionStrategy.Anonymise)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            extraRegistrations: services =>
                services.AddRetirementStep<StepPurgeRow, ThrowingPurgeStep>()
        );

        host.Context.Set<StepPurgeRow>()
            .Add(
                new StepPurgeRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                    Label = "will-fail",
                }
            );
        await host.Context.SaveChangesAsync();

        var act = () =>
            host.Erasure.ExecuteAsync(
                RetentionErasureRequest.Untenanted(ErasureScope.For("user", subjectId), at: _asOf)
            );

        await act.Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("Simulated step failure");

        // The batch transaction rolled back so the row remains intact, and the ledger run is
        // recorded as failed with a non-null completed_at timestamp.
        (await host.Context.Set<StepPurgeRow>().AsNoTracking().CountAsync()).Should().Be(1);
        (await ReadLatestRunStatusAsync(host.Database.AdminConnectionString))
            .Should()
            .Be(("erasure", "failed", true));
    }

    [Fact]
    public async Task Erases_mixed_subject_column_types_sharing_one_kind()
    {
        var guidSubject = Guid.Parse("77777777-7777-7777-7777-777777777771");
        var uuidStringSubject = Guid.Parse("77777777-7777-7777-7777-777777777772");
        var keptGuid = Guid.Parse("77777777-7777-7777-7777-777777777779");

        await using var host = await CreateHostAsync<MixedSubjectTypesDbContext>(
            new StaticRuleProvider(
                (
                    "mixed-guid",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "mixed-string",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "mixed-vc-guid",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant()
        );

        host.Context.Set<MixedGuidSubjectRow>()
            .AddRange([
                new MixedGuidSubjectRow
                {
                    Id = 1,
                    SubjectId = guidSubject,
                    Anchor = _asOf,
                },
                new MixedGuidSubjectRow
                {
                    Id = 2,
                    SubjectId = uuidStringSubject,
                    Anchor = _asOf,
                },
                new MixedGuidSubjectRow
                {
                    Id = 3,
                    SubjectId = keptGuid,
                    Anchor = _asOf,
                },
            ]);

        host.Context.Set<MixedStringSubjectRow>()
            .AddRange([
                new MixedStringSubjectRow
                {
                    Id = 10,
                    SubjectId = guidSubject.ToString("D"),
                    Anchor = _asOf,
                },
                new MixedStringSubjectRow
                {
                    Id = 11,
                    SubjectId = uuidStringSubject.ToString("D"),
                    Anchor = _asOf,
                },
                new MixedStringSubjectRow
                {
                    Id = 12,
                    SubjectId = "usr_123",
                    Anchor = _asOf,
                },
                new MixedStringSubjectRow
                {
                    Id = 13,
                    SubjectId = "usr_keep",
                    Anchor = _asOf,
                },
            ]);

        host.Context.Set<MixedConvertedGuidSubjectRow>()
            .AddRange([
                new MixedConvertedGuidSubjectRow
                {
                    Id = 20,
                    SubjectId = new StrongUserId(guidSubject),
                    Anchor = _asOf,
                },
                new MixedConvertedGuidSubjectRow
                {
                    Id = 21,
                    SubjectId = new StrongUserId(uuidStringSubject),
                    Anchor = _asOf,
                },
                new MixedConvertedGuidSubjectRow
                {
                    Id = 22,
                    SubjectId = new StrongUserId(keptGuid),
                    Anchor = _asOf,
                },
            ]);

        await host.Context.SaveChangesAsync();

        // 1. Guid subject across Guid + string + ValueConverter<StrongUserId, Guid> columns.
        var guidResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("mixed-user", guidSubject),
                at: _asOf
            )
        );
        guidResult.EntityFailures.Should().BeEmpty();
        guidResult
            .Counts.Single(c => c.EntityType == typeof(MixedGuidSubjectRow))
            .Affected.Should()
            .Be(1);
        guidResult
            .Counts.Single(c => c.EntityType == typeof(MixedStringSubjectRow))
            .Affected.Should()
            .Be(1);
        guidResult
            .Counts.Single(c => c.EntityType == typeof(MixedConvertedGuidSubjectRow))
            .Affected.Should()
            .Be(1);

        // 2. UUID string subject across string + Guid + ValueConverter<StrongUserId, Guid> columns.
        var uuidStringResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("mixed-user", uuidStringSubject.ToString("D")),
                at: _asOf
            )
        );
        uuidStringResult.EntityFailures.Should().BeEmpty();
        uuidStringResult
            .Counts.Single(c => c.EntityType == typeof(MixedGuidSubjectRow))
            .Affected.Should()
            .Be(1);
        uuidStringResult
            .Counts.Single(c => c.EntityType == typeof(MixedStringSubjectRow))
            .Affected.Should()
            .Be(1);
        uuidStringResult
            .Counts.Single(c => c.EntityType == typeof(MixedConvertedGuidSubjectRow))
            .Affected.Should()
            .Be(1);

        // 3. Non-UUID string subject across string + Guid + ValueConverter<StrongUserId, Guid>:
        // erases string row and leaves Guid rows intact with 0 errors.
        var nonUuidStringResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("mixed-user", "usr_123"), at: _asOf)
        );
        nonUuidStringResult.EntityFailures.Should().BeEmpty();
        nonUuidStringResult
            .Counts.Single(c => c.EntityType == typeof(MixedStringSubjectRow))
            .Affected.Should()
            .Be(1);
        nonUuidStringResult
            .Counts.Single(c => c.EntityType == typeof(MixedGuidSubjectRow))
            .Affected.Should()
            .Be(0);
        nonUuidStringResult
            .Counts.Single(c => c.EntityType == typeof(MixedConvertedGuidSubjectRow))
            .Affected.Should()
            .Be(0);

        (
            await host
                .Context.Set<MixedGuidSubjectRow>()
                .AsNoTracking()
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([3]);
        (
            await host
                .Context.Set<MixedStringSubjectRow>()
                .AsNoTracking()
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([13]);
        (
            await host
                .Context.Set<MixedConvertedGuidSubjectRow>()
                .AsNoTracking()
                .Select(x => x.Id)
                .ToListAsync()
        )
            .Should()
            .Equal([22]);
    }

    [Fact]
    public void BuildSubjectPredicate_throws_ArgumentException_when_SubjectColumns_is_empty()
    {
        var emptyFilter = new ErasureFilter([], "x", HasLegalMinCutoff: false);

        var pkCol = new ColumnMetadata("Id", typeof(int), "integer", null);
        var anchorCol = new ColumnMetadata(
            "Anchor",
            typeof(DateTimeOffset),
            "timestamp with time zone",
            null
        );
        var target = new PhysicalTableTarget("public", "tpt_empty_guard", [pkCol], anchorCol, null);
        var hierarchy = new TptHierarchyMetadata(
            [],
            [],
            [],
            [],
            AnchorTableIndex: -1,
            TenantTableIndex: null
        );
        var entity = new RetainedEntityMetadata(
            typeof(CallerPurgeRow),
            Guid.Parse("e4000000-0000-0000-0000-000000000099"),
            "empty-subject-guard",
            "tpt_empty_guard",
            "public",
            [pkCol],
            anchorCol,
            TenantColumn: null,
            IsTenantless: true,
            EntityMappingKind.Tpt,
            [target],
            TphFilter: null,
            hierarchy,
            new Dictionary<string, MappedPropertyMetadata>(),
            [],
            null,
            []
        );

        var singleTableSource = SweepRowSource.ForSingleTable(
            entity,
            target,
            tphFilter: null,
            scopedTenantId: null
        );
        var singleTableAct = () =>
            PostgresBatchSweepEngine.BuildSubjectPredicate(singleTableSource, emptyFilter);
        singleTableAct.Should().Throw<ArgumentException>();

        var plan = TptSqlPlanBuilder.BuildTptSqlPlan(entity, hierarchy, isTenanted: false);
        var tptSource = SweepRowSource.ForTpt(entity, hierarchy, plan);

        var tptAct = () => PostgresBatchSweepEngine.BuildSubjectPredicate(tptSource, emptyFilter);
        tptAct.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task Tpt_entity_without_hierarchy_metadata_throws_InvalidOperationException_across_all_three_stores()
    {
        await using var db = await fixture.CreateDatabaseAsync();
        var dbOptions = new DbContextOptionsBuilder<FkSkipDbContext>()
            .UseNpgsql(db.MigratorConnectionString)
            .Options;
        await using var context = new FkSkipDbContext(dbOptions);

        var options = new CohortOptionsBuilder().SingleTenant().Build();
        var accessor = new DirectDbContextAccessor(context);
        var holdSql = new HoldSqlContract();
        var stepExecutor = new RetentionStepBatchExecutor([]);

        var pkCol = new ColumnMetadata("Id", typeof(int), "integer", null);
        var anchorCol = new ColumnMetadata(
            "Anchor",
            typeof(DateTimeOffset),
            "timestamp with time zone",
            null
        );
        var missingHierarchyEntity = new RetainedEntityMetadata(
            typeof(CallerPurgeRow),
            Guid.Parse("e4000000-0000-0000-0000-000000000097"),
            "missing-tpt-hierarchy",
            "missing_tpt_hierarchy",
            "public",
            [pkCol],
            anchorCol,
            TenantColumn: null,
            IsTenantless: true,
            EntityMappingKind.Tpt,
            [new PhysicalTableTarget("public", "missing_tpt_hierarchy", [pkCol], anchorCol, null)],
            TphFilter: null,
            TptHierarchy: null,
            new Dictionary<string, MappedPropertyMetadata>(),
            [],
            null,
            []
        );

        var cutoffDate = DateOnly.FromDateTime(_asOf.UtcDateTime);
        var runId = Guid.NewGuid();

        var purgeStore = new PostgresPurgeBatchStore(accessor, options, holdSql, stepExecutor);
        var purgeAct = () =>
            purgeStore.ExecuteEntityAsync(
                "public",
                runId,
                tenantId: null,
                _asOf,
                new PurgeEntityWorkItem(
                    missingHierarchyEntity,
                    _asOf,
                    cutoffDate,
                    BlockingGraphs: []
                )
            );
        await purgeAct.Should().ThrowAsync<InvalidOperationException>();

        var softDeleteStore = new PostgresSoftDeleteBatchStore(
            accessor,
            options,
            holdSql,
            stepExecutor
        );
        var softDeleteAct = () =>
            softDeleteStore.ExecuteEntityAsync(
                "public",
                runId,
                tenantId: null,
                _asOf,
                new SoftDeleteEntityWorkItem(
                    missingHierarchyEntity,
                    _asOf,
                    cutoffDate,
                    "DeletedAt",
                    [],
                    TimeZoneInfo.Utc
                )
            );
        await softDeleteAct.Should().ThrowAsync<InvalidOperationException>();

        var anonymiseStore = new PostgresAnonymiseBatchStore(
            accessor,
            options,
            holdSql,
            stepExecutor
        );
        var anonymiseAct = () =>
            anonymiseStore.ExecuteEntityAsync(
                "public",
                runId,
                tenantId: null,
                _asOf,
                new AnonymiseEntityWorkItem(
                    missingHierarchyEntity,
                    _asOf,
                    cutoffDate,
                    "AnonymisedAt",
                    [],
                    TimeZoneInfo.Utc,
                    new Dictionary<Type, IAnonymiseValueFactory>()
                )
            );
        await anonymiseAct.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task ExecuteAsync_skips_foreign_key_graph_read_for_empty_and_single_entity_non_purge_runs()
    {
        var subjectId = Guid.Parse("88888888-8888-8888-8888-888888888881");
        var counter = new ForeignKeyGraphReadCounter();

        await using var host = await CreateHostAsync<FkSkipDbContext>(
            new StaticRuleProvider(
                (
                    "fk-skip-anon",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "fk-skip-purge",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().Anonymise("AnonymisedAt"),
            extraRegistrations: services =>
            {
                services.AddScoped<PostgresForeignKeyGraphReader>();
                services.AddScoped<IForeignKeyGraphReader>(sp => new CountingForeignKeyGraphReader(
                    sp.GetRequiredService<PostgresForeignKeyGraphReader>(),
                    counter
                ));
            }
        );

        host.Context.Set<FkSkipAnonRow>()
            .Add(
                new FkSkipAnonRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf,
                    Email = "anon@example.com",
                }
            );
        host.Context.Set<FkSkipPurgeRow>()
            .Add(
                new FkSkipPurgeRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = _asOf,
                }
            );
        await host.Context.SaveChangesAsync();

        // 1. Empty erasure run (0 matching entities) -> 0 FK graph reads.
        var emptyResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(
                ErasureScope.For("unknown-kind", subjectId),
                at: _asOf
            )
        );
        emptyResult.EntityFailures.Should().BeEmpty();
        emptyResult.Counts.Should().BeEmpty();
        counter.ReadCount.Should().Be(0);

        // 2. Single-entity anonymise-only erasure run -> 0 FK graph reads.
        var anonResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("anon-only", subjectId), at: _asOf)
        );
        anonResult.EntityFailures.Should().BeEmpty();
        anonResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(FkSkipAnonRow))
            .Which.Strategy.Should()
            .Be(RetentionStrategy.Anonymise);
        anonResult.Counts.Single().Affected.Should().Be(1);
        counter.ReadCount.Should().Be(0);
        (await ReadEmailAsync(host.Database.AdminConnectionString, "public.ep_fk_skip_anon", 1))
            .Should()
            .Be("[redacted]");

        // 3. Single-entity purge erasure run -> 1 FK graph read.
        var purgeResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(ErasureScope.For("purge-only", subjectId), at: _asOf)
        );
        purgeResult.EntityFailures.Should().BeEmpty();
        purgeResult
            .Counts.Should()
            .ContainSingle(c => c.EntityType == typeof(FkSkipPurgeRow))
            .Which.Strategy.Should()
            .Be(RetentionStrategy.Purge);
        purgeResult.Counts.Single().Affected.Should().Be(1);
        counter.ReadCount.Should().Be(1);
        (
            await TestSqlHelpers.CountRowsAsync(
                host.Database.AdminConnectionString,
                "public.ep_fk_skip_purge"
            )
        )
            .Should()
            .Be(0);
    }

    [Fact]
    public async Task RetentionRunPipeline_preserves_original_exception_when_FailRunAsync_throws_and_logs_warning()
    {
        var originalFailure = new InvalidOperationException("primary batch failure");
        var secondaryFailure = new IOException("connection dropped during FailRunAsync");
        var ledger = new FailingFailRunLedger(secondaryFailure);
        var logger = new RecordingLogger<RetentionRunPipeline>();

        var pipeline = new RetentionRunPipeline(
            new EmptyForeignKeyGraphReader(),
            ledger,
            new ThrowingPurgeBatchStore(originalFailure),
            new NoOpSoftDeleteBatchStore(),
            new NoOpAnonymiseBatchStore(),
            new FakeTimeProvider(_asOf),
            logger
        );

        var pkCol = new ColumnMetadata("Id", typeof(int), "integer", null);
        var anchorCol = new ColumnMetadata(
            "Anchor",
            typeof(DateTimeOffset),
            "timestamp with time zone",
            null
        );
        var entity = new RetainedEntityMetadata(
            typeof(CallerPurgeRow),
            Guid.Parse("e4000000-0000-0000-0000-000000000098"),
            "fail-run-test",
            "fail_run_test",
            "public",
            [pkCol],
            anchorCol,
            TenantColumn: null,
            IsTenantless: true,
            EntityMappingKind.Plain,
            [new PhysicalTableTarget("public", "fail_run_test", [pkCol], anchorCol, null)],
            TphFilter: null,
            TptHierarchy: null,
            new Dictionary<string, MappedPropertyMetadata>(),
            [],
            null,
            []
        );
        var registry = new InMemoryRetentionRegistry("public", [entity]);
        var workItem = new PurgeRetentionWorkItem(
            new PurgeEntityWorkItem(
                entity,
                _asOf,
                DateOnly.FromDateTime(_asOf.UtcDateTime),
                BlockingGraphs: []
            )
        );

        var act = () =>
            pipeline.ExecuteRunAsync(registry, null, "sweep", _asOf, [workItem], default);

        var thrown = await act.Should().ThrowAsync<InvalidOperationException>();
        thrown.Which.Should().BeSameAs(originalFailure);
        ledger.FailRunAttempted.Should().BeTrue();
        logger
            .Warnings.Should()
            .ContainSingle(w =>
                w.Exception == secondaryFailure
                && w.Message.Contains("primary batch failure", StringComparison.Ordinal)
            );
    }

    [Fact]
    public async Task Sweep_and_erasure_validate_request_arguments_before_calling_readiness()
    {
        var readiness = new ThrowingReadiness();
        var pipeline = new RetentionRunPipeline(
            new EmptyForeignKeyGraphReader(),
            new FailingFailRunLedger(new InvalidOperationException("unused")),
            new ThrowingPurgeBatchStore(new InvalidOperationException("unused")),
            new NoOpSoftDeleteBatchStore(),
            new NoOpAnonymiseBatchStore(),
            new FakeTimeProvider(_asOf)
        );
        var singleOptions = new CohortOptionsBuilder().SingleTenant().Build();
        var multiOptions = new CohortOptionsBuilder().MultiTenant("TenantId").Build();
        var ruleProvider = new StaticRuleProvider();

        var singleSweep = new RetentionSweepService(
            readiness,
            pipeline,
            RetentionExecutionScope.Unisolated,
            singleOptions,
            new FakeTimeProvider(_asOf),
            new NullFactoryResolver(),
            ruleProvider
        );
        var multiSweep = new RetentionSweepService(
            readiness,
            pipeline,
            RetentionExecutionScope.Unisolated,
            multiOptions,
            new FakeTimeProvider(_asOf),
            new NullFactoryResolver(),
            ruleProvider
        );
        var singleErasure = new RetentionErasureService(
            readiness,
            pipeline,
            RetentionExecutionScope.Unisolated,
            singleOptions,
            new FakeTimeProvider(_asOf),
            new NullFactoryResolver(),
            new FalseCallerTransactionCheck(),
            ruleProvider
        );
        var multiErasure = new RetentionErasureService(
            readiness,
            pipeline,
            RetentionExecutionScope.Unisolated,
            multiOptions,
            new FakeTimeProvider(_asOf),
            new NullFactoryResolver(),
            new FalseCallerTransactionCheck(),
            ruleProvider
        );
        var noRuleProviderErasure = new RetentionErasureService(
            readiness,
            pipeline,
            RetentionExecutionScope.Unisolated,
            singleOptions,
            new FakeTimeProvider(_asOf),
            new NullFactoryResolver(),
            new FalseCallerTransactionCheck(),
            ruleProvider: null
        );

        await FluentActions
            .Awaiting(() =>
                singleSweep.ExecuteAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(Guid.NewGuid()))
                )
            )
            .Should()
            .ThrowAsync<InvalidOperationException>();

        await FluentActions
            .Awaiting(() =>
                multiSweep.ExecuteAsync(
                    RetentionSweepRequest.Tenanted(new TenantContext(Guid.Empty))
                )
            )
            .Should()
            .ThrowAsync<ArgumentException>();

        await FluentActions
            .Awaiting(() => singleErasure.ExecuteAsync(null!))
            .Should()
            .ThrowAsync<ArgumentNullException>();

        await FluentActions
            .Awaiting(() =>
                singleErasure.ExecuteAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("   ", "a"))
                )
            )
            .Should()
            .ThrowAsync<ArgumentException>();

        await FluentActions
            .Awaiting(() =>
                singleErasure.ExecuteAsync(
                    RetentionErasureRequest.Tenanted(
                        new TenantContext(Guid.NewGuid()),
                        ErasureScope.For("user", "a")
                    )
                )
            )
            .Should()
            .ThrowAsync<InvalidOperationException>();

        await FluentActions
            .Awaiting(() =>
                multiErasure.ExecuteAsync(
                    RetentionErasureRequest.Tenanted(
                        new TenantContext(Guid.Empty),
                        ErasureScope.For("user", "a")
                    )
                )
            )
            .Should()
            .ThrowAsync<ArgumentException>();

        await FluentActions
            .Awaiting(() =>
                multiErasure.ExecuteAsync(
                    RetentionErasureRequest.Untenanted(
                        ErasureScope.For("user", "a"),
                        transaction: (ErasureTransaction)999
                    )
                )
            )
            .Should()
            .ThrowAsync<ArgumentOutOfRangeException>();

        await FluentActions
            .Awaiting(() =>
                noRuleProviderErasure.ExecuteAsync(
                    RetentionErasureRequest.Untenanted(ErasureScope.For("user", "a"))
                )
            )
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*IRetentionRuleProvider*");

        readiness.CallCount.Should().Be(0);
    }

    [Fact]
    public async Task Explicit_at_timestamp_overrides_TimeProvider_for_LegalMin_cutoff()
    {
        var subjectId = Guid.Parse("77777777-7777-7777-7777-777777777777");

        // Host TimeProvider is pinned to _asOf (2026-06-15T12:00:00Z), where LegalMin=30d
        // yields cutoff 2026-05-16T12:00:00Z.
        await using var host = await CreateHostAsync<LegalMinDbContext>(
            new StaticRuleProvider(
                (
                    "lm-ts",
                    new RetentionRule(
                        RetentionPeriod.FromYears(10),
                        RetentionStrategy.Purge,
                        LegalMin: RetentionPeriod.FromDays(30)
                    )
                ),
                (
                    "lm-zero",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "lm-date",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "lm-tpt-base",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                ),
                (
                    "lm-tpt",
                    new RetentionRule(RetentionPeriod.FromYears(10), RetentionStrategy.Purge)
                )
            ),
            options => options.SingleTenant().TimeZone("UTC")
        );

        host.Context.Set<LegalMinTimestampRow>()
            .AddRange([
                // 20 days before _asOf: blocked at _asOf, allowed at _asOf + 20d.
                new LegalMinTimestampRow
                {
                    Id = 1,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-20),
                },
                // 40 days before _asOf: allowed at _asOf, blocked at _asOf - 20d.
                new LegalMinTimestampRow
                {
                    Id = 2,
                    UserId = subjectId,
                    Anchor = _asOf.AddDays(-40),
                },
            ]);
        await host.Context.SaveChangesAsync();

        var scope = ErasureScope.For("user", subjectId);

        // Explicit earlier `at` (_asOf - 20d -> cutoff _asOf - 50d): both rows are protected.
        var earlierResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(scope, at: _asOf.AddDays(-20))
        );
        earlierResult.EntityFailures.Should().BeEmpty();
        var earlierCount = earlierResult.Counts.Single(c =>
            c.EntityType == typeof(LegalMinTimestampRow)
        );
        earlierCount.Affected.Should().Be(0);
        earlierCount.RetainedCount.Should().Be(2);

        // Explicit later `at` (_asOf + 20d -> cutoff _asOf - 10d): both rows are erased.
        var laterResult = await host.Erasure.ExecuteAsync(
            RetentionErasureRequest.Untenanted(scope, at: _asOf.AddDays(20))
        );
        laterResult.EntityFailures.Should().BeEmpty();
        var laterCount = laterResult.Counts.Single(c =>
            c.EntityType == typeof(LegalMinTimestampRow)
        );
        laterCount.Affected.Should().Be(2);
        laterCount.RetainedCount.Should().Be(0);

        (await host.Context.Set<LegalMinTimestampRow>().AsNoTracking().CountAsync()).Should().Be(0);
    }

    private async Task<TestHost<TContext>> CreateHostAsync<TContext>(
        IRetentionRuleProvider? ruleProvider,
        Action<CohortOptionsBuilder> configureOptions,
        Action<IServiceCollection>? extraRegistrations = null
    )
        where TContext : DbContext
    {
        var db = await fixture.CreateDatabaseAsync();

        var services = new ServiceCollection();
        services.AddDbContext<TContext>(o => o.UseNpgsql(db.MigratorConnectionString));
        services.AddCohort<TContext>(configureOptions);
        if (ruleProvider is not null)
        {
            services.AddSingleton(ruleProvider);
        }

        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));
        extraRegistrations?.Invoke(services);

        var provider = services.BuildServiceProvider();
        var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<TContext>();
        await context.Database.EnsureCreatedAsync();

        var erasure = scope.ServiceProvider.GetRequiredService<IRetentionErasure>();
        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();
        return new TestHost<TContext>(db, provider, scope, context, erasure, holds);
    }

    private static Task<long> CountRunRowsByRunIdAsync(
        string connectionString,
        string qualifiedTable,
        Guid runId
    ) =>
        TestSqlHelpers.CountRowsAsync(
            connectionString,
            qualifiedTable,
            "run_id = @runId",
            new Dictionary<string, object?> { ["runId"] = runId }
        );

    private static async Task<(string RunKind, string Status)> ReadRunKindAndStatusAsync(
        string connectionString,
        Guid runId
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT run_kind, status FROM public.retention_runs WHERE run_id = @runId;",
            conn
        );
        cmd.Parameters.Add(new NpgsqlParameter("runId", NpgsqlDbType.Uuid) { Value = runId });
        await using var reader = await cmd.ExecuteReaderAsync();
        (await reader.ReadAsync()).Should().BeTrue();
        return (reader.GetString(0), reader.GetString(1));
    }

    private static async Task<(
        string RunKind,
        string Status,
        bool HasCompletedAt
    )> ReadLatestRunStatusAsync(string connectionString)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT run_kind, status, completed_at IS NOT NULL FROM public.retention_runs ORDER BY started_at DESC LIMIT 1;",
            conn
        );
        await using var reader = await cmd.ExecuteReaderAsync();
        (await reader.ReadAsync()).Should().BeTrue();
        return (reader.GetString(0), reader.GetString(1), reader.GetBoolean(2));
    }

    private static async Task<string> ReadEmailAsync(
        string connectionString,
        string qualifiedTable,
        int id
    )
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"SELECT \"Email\" FROM {qualifiedTable} WHERE \"Id\" = @id;",
            conn
        );
        cmd.Parameters.Add(new NpgsqlParameter("id", NpgsqlDbType.Integer) { Value = id });
        return (string)(await cmd.ExecuteScalarAsync())!;
    }

    private sealed class TestHost<TContext>(
        TestPostgresDatabase database,
        ServiceProvider provider,
        AsyncServiceScope scope,
        TContext context,
        IRetentionErasure erasure,
        IRetentionHolds holds
    ) : IAsyncDisposable
        where TContext : DbContext
    {
        public TestPostgresDatabase Database => database;
        public TContext Context => context;
        public IRetentionErasure Erasure => erasure;
        public IRetentionHolds Holds => holds;

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await provider.DisposeAsync();
            await database.DisposeAsync();
        }
    }

    private sealed class FailingFailRunLedger(Exception failRunException) : IRetentionRunLedger
    {
        public bool FailRunAttempted { get; private set; }

        public Task<Guid> BeginRunAsync(
            string cohortSchema,
            Guid? tenantId,
            string runKind,
            DateTimeOffset startedAt,
            CancellationToken cancellationToken = default
        ) => Task.FromResult(Guid.NewGuid());

        public Task RecordEntitySummaryAsync(
            string cohortSchema,
            Guid runId,
            RetainedEntityMetadata entity,
            EntitySweepCount count,
            CancellationToken cancellationToken = default
        ) => Task.CompletedTask;

        public Task CompleteRunAsync(
            string cohortSchema,
            Guid runId,
            DateTimeOffset completedAt,
            CancellationToken cancellationToken = default
        ) => Task.CompletedTask;

        public Task FailRunAsync(
            string cohortSchema,
            Guid runId,
            DateTimeOffset failedAt,
            CancellationToken cancellationToken = default
        )
        {
            FailRunAttempted = true;
            return Task.FromException(failRunException);
        }
    }

    private sealed class EmptyForeignKeyGraphReader : IForeignKeyGraphReader
    {
        public Task<IReadOnlyList<ForeignKeyEdge>> ReadEdgesAsync(
            CancellationToken cancellationToken = default
        ) => Task.FromResult<IReadOnlyList<ForeignKeyEdge>>([]);

        public Task<ForeignKeyGraph> ReadAsync(
            IRetentionRegistry registry,
            CancellationToken cancellationToken = default
        ) =>
            Task.FromResult(
                new ForeignKeyGraph(
                    [],
                    registry.Entities.Select(e => e.EntityId).ToList(),
                    new Dictionary<Guid, EntityForeignKeyPlan>()
                )
            );
    }

    private sealed class ThrowingPurgeBatchStore(Exception exception) : IPurgeBatchStore
    {
        public Task<EntitySweepCount> ExecuteEntityAsync(
            string cohortSchema,
            Guid runId,
            Guid? tenantId,
            DateTimeOffset asOf,
            PurgeEntityWorkItem workItem,
            CancellationToken cancellationToken = default
        ) => Task.FromException<EntitySweepCount>(exception);
    }

    private sealed class NoOpSoftDeleteBatchStore : ISoftDeleteBatchStore
    {
        public Task<EntitySweepCount> ExecuteEntityAsync(
            string cohortSchema,
            Guid runId,
            Guid? tenantId,
            DateTimeOffset asOf,
            SoftDeleteEntityWorkItem workItem,
            CancellationToken cancellationToken = default
        ) => throw new NotImplementedException();
    }

    private sealed class NoOpAnonymiseBatchStore : IAnonymiseBatchStore
    {
        public Task<EntitySweepCount> ExecuteEntityAsync(
            string cohortSchema,
            Guid runId,
            Guid? tenantId,
            DateTimeOffset asOf,
            AnonymiseEntityWorkItem workItem,
            CancellationToken cancellationToken = default
        ) => throw new NotImplementedException();
    }

    private sealed class InMemoryRetentionRegistry(
        string cohortSchema,
        IReadOnlyList<RetainedEntityMetadata> entities
    ) : IRetentionRegistry
    {
        public string CohortSchema => cohortSchema;
        public IReadOnlyList<RetainedEntityMetadata> Entities => entities;

        public bool TryGetByEntityId(Guid entityId, out RetainedEntityMetadata entity)
        {
            entity = entities.FirstOrDefault(e => e.EntityId == entityId)!;
            return entity is not null;
        }

        public bool TryGetByClrType(Type entityType, out RetainedEntityMetadata entity)
        {
            entity = entities.FirstOrDefault(e => e.EntityType == entityType)!;
            return entity is not null;
        }
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public List<(LogLevel Level, Exception? Exception, string Message)> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            if (logLevel == LogLevel.Warning)
            {
                Warnings.Add((logLevel, exception, formatter(state, exception)));
            }
        }
    }

    private sealed class ThrowingReadiness : ICohortReadiness
    {
        public int CallCount { get; private set; }

        public Task<IRetentionRegistry> EnsureReadyAsync(
            CancellationToken cancellationToken = default
        )
        {
            CallCount++;
            throw new InvalidOperationException("Readiness should not have been called.");
        }
    }

    private sealed class NullFactoryResolver : IAnonymiseValueFactoryResolver
    {
        public IAnonymiseValueFactory Resolve(Type factoryType) =>
            throw new NotImplementedException();
    }

    private sealed class FalseCallerTransactionCheck : ICallerTransactionCheck
    {
        public Task<bool> HasActiveCallerTransactionAsync(
            CancellationToken cancellationToken = default
        ) => Task.FromResult(false);
    }

    // --- Caller transaction entities ---

    [Retain("caller-purge", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000001")]
    private sealed class CallerPurgeRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("caller-anon", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000002")]
    private sealed class CallerAnonRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class CallerTxDbContext(DbContextOptions<CallerTxDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<CallerPurgeRow>(e =>
            {
                e.ToTable("ep_caller_purge", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<CallerAnonRow>(e =>
            {
                e.ToTable("ep_caller_anon", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    // --- Shapes entities (Multi-col, ValueConverter, TPH, TPT, TPC) ---

    private sealed record SubjectTag(string Value);

    private sealed class PrefixTokenFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context) => $"factory:{context.OriginalValue}";
    }

    [Retain("multi-col", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000003")]
    private sealed class MultiSubjectMessage
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid SenderId { get; set; }

        [ErasureSubject("user")]
        public Guid RecipientId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("vc-subject", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000004")]
    private sealed class ConvertedSubjectRow
    {
        public int Id { get; set; }

        [ErasureSubject("tag")]
        public SubjectTag Tag { get; set; } = new(string.Empty);

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tph-base", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000005")]
    private class TphErasureBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tph-child", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000006")]
    private sealed class TphErasureChild : TphErasureBase
    {
        public string Extra { get; set; } = string.Empty;
    }

    [Retain("tpt-purge-base", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000023")]
    private class TptPurgeBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid AncestorUserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tpt-purge", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000007")]
    private sealed class TptPurgeChild : TptPurgeBase
    {
        [ErasureSubject("user")]
        public Guid OwningUserId { get; set; }
    }

    [Retain("tpt-anon-base", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000024")]
    private class TptAnonBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid AncestorUserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("tpt-anon", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000008")]
    private sealed class TptAnonChild : TptAnonBase
    {
        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string SecretNote { get; set; } = string.Empty;

        [AnonymiseWith(typeof(PrefixTokenFactory))]
        public string Token { get; set; } = string.Empty;
    }

    [Retain("tpc-base", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000009")]
    private abstract class TpcErasureBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TpcErasureAlpha : TpcErasureBase { }

    private sealed class TpcErasureBeta : TpcErasureBase { }

    [Retain("single-factory-anon", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000026")]
    private sealed class SingleTableFactoryAnonRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string Email { get; set; } = string.Empty;

        [AnonymiseWith(typeof(PrefixTokenFactory))]
        public string Token { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class ShapesDbContext(DbContextOptions<ShapesDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MultiSubjectMessage>(e =>
            {
                e.ToTable("ep_multi_subject", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<ConvertedSubjectRow>(e =>
            {
                e.ToTable("ep_vc_subject", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.Tag)
                    .HasConversion(
                        new ValueConverter<SubjectTag, string>(v => v.Value, v => new SubjectTag(v))
                    );
            });
            modelBuilder.Entity<TphErasureBase>(e =>
            {
                e.ToTable("ep_tph_rows", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TphErasureChild>();
            modelBuilder.Entity<TptPurgeBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("ep_tpt_purge_base", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TptPurgeChild>(e => e.ToTable("ep_tpt_purge_child", "public"));
            modelBuilder.Entity<TptAnonBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("ep_tpt_anon_base", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TptAnonChild>(e => e.ToTable("ep_tpt_anon_child", "public"));
            modelBuilder.Entity<TpcErasureBase>(e =>
            {
                e.UseTpcMappingStrategy();
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TpcErasureAlpha>(e =>
            {
                e.ToTable("ep_tpc_alpha", "public");
                e.Property(x => x.UserId).HasColumnName("alpha_user_id");
            });
            modelBuilder.Entity<TpcErasureBeta>(e =>
            {
                e.ToTable("ep_tpc_beta", "public");
                e.Property(x => x.UserId).HasColumnName("beta_user_id");
            });
            modelBuilder.Entity<SingleTableFactoryAnonRow>(e =>
            {
                e.ToTable("ep_single_factory_anon", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    // --- LegalMin entities ---

    [Retain("lm-ts", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000010")]
    private sealed class LegalMinTimestampRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [Retain("lm-zero", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000011")]
    private sealed class LegalMinZeroRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [Retain("lm-date", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000012")]
    private sealed class LegalMinDateOnlyRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateOnly? Anchor { get; set; }
    }

    [Retain("lm-tpt-base", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000025")]
    private class LegalMinTptBase
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset? Anchor { get; set; }
    }

    [Retain("lm-tpt", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000013")]
    private sealed class LegalMinTptChild : LegalMinTptBase { }

    private sealed class LegalMinDbContext(DbContextOptions<LegalMinDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<LegalMinTimestampRow>(e =>
            {
                e.ToTable("ep_lm_ts", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<LegalMinZeroRow>(e =>
            {
                e.ToTable("ep_lm_zero", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<LegalMinDateOnlyRow>(e =>
            {
                e.ToTable("ep_lm_date", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<LegalMinTptBase>(e =>
            {
                e.UseTptMappingStrategy();
                e.ToTable("ep_lm_tpt_base", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<LegalMinTptChild>(e => e.ToTable("ep_lm_tpt_child", "public"));
        }
    }

    // --- Missing rule entities ---

    [Retain("missing-rule", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000014")]
    private sealed class MissingRuleRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("present-rule", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000015")]
    private sealed class PresentRuleRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MissingRuleDbContext(DbContextOptions<MissingRuleDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MissingRuleRow>(e =>
            {
                e.ToTable("ep_missing_rule", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<PresentRuleRow>(e =>
            {
                e.ToTable("ep_present_rule", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    // --- Step entities ---

    private sealed record StepEvent(string Entity, string Payload, RetentionStrategy Strategy);

    private sealed class StepRecorder
    {
        public List<StepEvent> Events { get; } = [];
    }

    [Retain("step-purge", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000016")]
    private sealed class StepPurgeRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
        public string Label { get; set; } = string.Empty;
    }

    [Retain("step-anon", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000017")]
    private sealed class StepAnonRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    private sealed class RecordingPurgeStep(StepRecorder recorder) : IRetentionStep<StepPurgeRow>
    {
        public Task ExecuteAsync(
            StepPurgeRow entity,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            recorder.Events.Add(
                new StepEvent(nameof(StepPurgeRow), entity.Label, context.Strategy)
            );
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingAnonStep(StepRecorder recorder) : IRetentionStep<StepAnonRow>
    {
        public Task ExecuteAsync(
            StepAnonRow entity,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            recorder.Events.Add(new StepEvent(nameof(StepAnonRow), entity.Email, context.Strategy));
            return Task.CompletedTask;
        }
    }

    private sealed class ThrowingPurgeStep : IRetentionStep<StepPurgeRow>
    {
        public Task ExecuteAsync(
            StepPurgeRow entity,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("Simulated step failure");
    }

    private sealed class StepErasureDbContext(DbContextOptions<StepErasureDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<StepPurgeRow>(e =>
            {
                e.ToTable("ep_step_purge", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<StepAnonRow>(e =>
            {
                e.ToTable("ep_step_anon", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    // --- Multi-tenant entities ---

    [Retain("mt-tenanted", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000018")]
    private sealed class TenantedErasureRow
    {
        public int Id { get; set; }

        [RetentionTenant]
        public Guid TenantId { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("mt-tenantless", "Anchor")]
    [RetentionTenantless]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000019")]
    private sealed class TenantlessErasureRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MultiTenantErasureDbContext(
        DbContextOptions<MultiTenantErasureDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TenantedErasureRow>(e =>
            {
                e.ToTable("ep_mt_tenanted", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<TenantlessErasureRow>(e =>
            {
                e.ToTable("ep_mt_tenantless", "public");
                e.HasKey(x => x.Id);
            });
        }
    }

    // --- FK ordering & hold blocking entities ---

    [Retain("fk-parent", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000021")]
    private sealed class FkParentRow
    {
        public int Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("fk-child", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000022")]
    private sealed class FkChildRow
    {
        public int Id { get; set; }
        public int ParentId { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class FkOrderingDbContext(DbContextOptions<FkOrderingDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<FkParentRow>(e =>
            {
                e.ToTable("ep_fk_parent", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<FkChildRow>(e =>
            {
                e.ToTable("ep_fk_child", "public");
                e.HasKey(x => x.Id);
                e.HasOne<FkParentRow>()
                    .WithMany()
                    .HasForeignKey(x => x.ParentId)
                    .OnDelete(DeleteBehavior.Restrict);
            });
        }
    }

    // --- Mixed subject column types entities ---

    private readonly record struct StrongUserId(Guid Value);

    [Retain("mixed-guid", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000030")]
    private sealed class MixedGuidSubjectRow
    {
        public int Id { get; set; }

        [ErasureSubject("mixed-user")]
        public Guid SubjectId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("mixed-string", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000031")]
    private sealed class MixedStringSubjectRow
    {
        public int Id { get; set; }

        [ErasureSubject("mixed-user")]
        public string SubjectId { get; set; } = string.Empty;

        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("mixed-vc-guid", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000032")]
    private sealed class MixedConvertedGuidSubjectRow
    {
        public int Id { get; set; }

        [ErasureSubject("mixed-user")]
        public StrongUserId SubjectId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class MixedSubjectTypesDbContext(
        DbContextOptions<MixedSubjectTypesDbContext> options
    ) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<MixedGuidSubjectRow>(e =>
            {
                e.ToTable("ep_mixed_guid", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MixedStringSubjectRow>(e =>
            {
                e.ToTable("ep_mixed_string", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<MixedConvertedGuidSubjectRow>(e =>
            {
                e.ToTable("ep_mixed_vc_guid", "public");
                e.HasKey(x => x.Id);
                e.Property(x => x.SubjectId)
                    .HasConversion(
                        new ValueConverter<StrongUserId, Guid>(
                            v => v.Value,
                            v => new StrongUserId(v)
                        )
                    );
            });
        }
    }

    // --- FK graph skip entities ---

    private sealed class ForeignKeyGraphReadCounter
    {
        public int ReadCount { get; private set; }

        public void Increment() => ReadCount++;
    }

    private sealed class CountingForeignKeyGraphReader(
        IForeignKeyGraphReader inner,
        ForeignKeyGraphReadCounter counter
    ) : IForeignKeyGraphReader
    {
        public Task<IReadOnlyList<ForeignKeyEdge>> ReadEdgesAsync(
            CancellationToken cancellationToken = default
        )
        {
            counter.Increment();
            return inner.ReadEdgesAsync(cancellationToken);
        }

        public Task<ForeignKeyGraph> ReadAsync(
            IRetentionRegistry registry,
            CancellationToken cancellationToken = default
        )
        {
            counter.Increment();
            return inner.ReadAsync(registry, cancellationToken);
        }
    }

    [Retain("fk-skip-anon", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000033")]
    private sealed class FkSkipAnonRow
    {
        public int Id { get; set; }

        [ErasureSubject("anon-only")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, "[redacted]")]
        public string Email { get; set; } = string.Empty;

        public DateTimeOffset? AnonymisedAt { get; set; }
    }

    [Retain("fk-skip-purge", "Anchor")]
    [RetentionEntityId("e4000000-0000-0000-0000-000000000034")]
    private sealed class FkSkipPurgeRow
    {
        public int Id { get; set; }

        [ErasureSubject("purge-only")]
        public Guid UserId { get; set; }

        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class DirectDbContextAccessor(DbContext context) : ICohortDbContextAccessor
    {
        public DbContext GetRequiredDbContext() => context;

        public Microsoft.EntityFrameworkCore.Infrastructure.IDbContextOptions? GetDbContextOptions() =>
            null;
    }

    private sealed class FkSkipDbContext(DbContextOptions<FkSkipDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<FkSkipAnonRow>(e =>
            {
                e.ToTable("ep_fk_skip_anon", "public");
                e.HasKey(x => x.Id);
            });
            modelBuilder.Entity<FkSkipPurgeRow>(e =>
            {
                e.ToTable("ep_fk_skip_purge", "public");
                e.HasKey(x => x.Id);
            });
        }
    }
}
