using Cohort.Application;
using Cohort.Domain;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class SpeechScribeStyleTemplateFixture(PostgresContainerFixture postgres)
    : LayerBTemplateFixture(postgres)
{
    internal const string TranscriptEntityId = "51000000-0000-0000-0000-000000000001";
    internal const string UserPreferenceEntityId = "51000000-0000-0000-0000-000000000002";

    protected override string TemplateDdl { get; } =
        """
            CREATE TABLE public.transcripts (
                id text PRIMARY KEY,
                user_id text NOT NULL,
                expires_at timestamptz NOT NULL,
                body text NOT NULL,
                created_at timestamptz NOT NULL
            );

            CREATE TABLE public.user_preferences (
                id text PRIMARY KEY,
                user_id text NOT NULL,
                locale text NOT NULL,
                updated_at timestamptz NOT NULL
            );
            """
        + "\n"
        + LayerBCohortTables.BuildCreateTablesAndGrantsSql("public");

    protected override IReadOnlyList<(string TableName, Guid EntityId)> GuardedTables { get; } =
    [
        ("transcripts", Guid.Parse(TranscriptEntityId)),
        ("user_preferences", Guid.Parse(UserPreferenceEntityId)),
    ];
}

[Collection(PostgresCollection.Name)]
[Trait("Category", "LayerB")]
public sealed class SpeechScribeStyleSuite(SpeechScribeStyleTemplateFixture fixture)
    : IClassFixture<SpeechScribeStyleTemplateFixture>
{
    private const string TranscriptEntityId = SpeechScribeStyleTemplateFixture.TranscriptEntityId;
    private const string UserPreferenceEntityId =
        SpeechScribeStyleTemplateFixture.UserPreferenceEntityId;

    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public Task ZeroPeriodBoundarySweepAsync()
    {
        const string userId = "usr_5101";
        const string pastDueId = "trn_past_due";
        const string exactBoundaryId = "trn_exact_boundary";
        const string futureId = "trn_future";

        return LayerBExecutionHelper.RunScenarioAsync<SpeechScribeDbContext>(
            fixture,
            db => BuildServiceProvider<SpeechScribeDbContext>(db, DefaultRules()),
            db =>
            {
                db.Transcripts.AddRange(
                    new SpeechScribeTranscript
                    {
                        Id = pastDueId,
                        UserId = userId,
                        ExpiresAt = _asOf.AddSeconds(-1),
                        Body = "past due transcript",
                        CreatedAt = _asOf.AddDays(-7),
                    },
                    new SpeechScribeTranscript
                    {
                        Id = exactBoundaryId,
                        UserId = userId,
                        ExpiresAt = _asOf,
                        Body = "exact boundary transcript",
                        CreatedAt = _asOf.AddDays(-7),
                    },
                    new SpeechScribeTranscript
                    {
                        Id = futureId,
                        UserId = userId,
                        ExpiresAt = _asOf.AddSeconds(1),
                        Body = "future transcript",
                        CreatedAt = _asOf.AddDays(-1),
                    }
                );
            },
            async (database, services) =>
            {
                var sweep = services.GetRequiredService<IRetentionSweep>();
                var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(at: _asOf));

                LayerBExecutionHelper.EnsureNoEntityFailures(
                    result.EntityFailures,
                    "zero-period boundary sweep"
                );

                var tableJudge = new TablePostStateJudge(database.AdminConnectionString);
                var tableResult = await tableJudge.VerifyAsync(
                    "public",
                    "transcripts",
                    [
                        RowExpectation.Purged(Key(pastDueId)),
                        RowExpectation.Purged(Key(exactBoundaryId)),
                        RowExpectation.Present(
                            Key(futureId),
                            TestSqlHelpers.Columns(("body", "future transcript"))
                        ),
                    ],
                    strictRowCount: true
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tableResult, "transcripts post-state");

                var ledgerJudge = new LedgerJudge(database.AdminConnectionString);
                var ledgerResult = await ledgerJudge.VerifyRunAsync(
                    "public",
                    new ExpectedRetentionRun(
                        result.SweepId,
                        TenantId: null,
                        RunKind: "sweep",
                        Status: "completed",
                        EntitySummaries:
                        [
                            new ExpectedEntitySummary(
                                TranscriptEntityId,
                                "transcripts",
                                "purge",
                                Affected: 2,
                                ExpectedRecordKeys: [pastDueId, exactBoundaryId]
                            ),
                            new ExpectedEntitySummary(
                                UserPreferenceEntityId,
                                "user-preferences",
                                "purge",
                                Affected: 0,
                                ExpectedRecordKeys: []
                            ),
                        ]
                    )
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "sweep ledger");
            }
        );
    }

    [Fact]
    public Task ErasureRetainedUserSubjectTablesAsync()
    {
        const string targetUserId = "usr_target";
        const string otherUserId = "usr_other";
        const string targetTranscriptId = "trn_target";
        const string otherTranscriptId = "trn_other";
        const string targetPreferenceId = "pref_target";
        const string otherPreferenceId = "pref_other";

        return LayerBExecutionHelper.RunScenarioAsync<SpeechScribeDbContext>(
            fixture,
            db => BuildServiceProvider<SpeechScribeDbContext>(db, DefaultRules()),
            db =>
            {
                db.Transcripts.AddRange(
                    new SpeechScribeTranscript
                    {
                        Id = targetTranscriptId,
                        UserId = targetUserId,
                        ExpiresAt = _asOf.AddDays(30),
                        Body = "target user transcript",
                        CreatedAt = _asOf.AddDays(-1),
                    },
                    new SpeechScribeTranscript
                    {
                        Id = otherTranscriptId,
                        UserId = otherUserId,
                        ExpiresAt = _asOf.AddDays(30),
                        Body = "other user transcript",
                        CreatedAt = _asOf.AddDays(-1),
                    }
                );

                db.UserPreferences.AddRange(
                    new SpeechScribeUserPreference
                    {
                        Id = targetPreferenceId,
                        UserId = targetUserId,
                        Locale = "en-GB",
                        UpdatedAt = _asOf.AddDays(-2),
                    },
                    new SpeechScribeUserPreference
                    {
                        Id = otherPreferenceId,
                        UserId = otherUserId,
                        Locale = "fr-FR",
                        UpdatedAt = _asOf.AddDays(-2),
                    }
                );
            },
            async (database, services) =>
            {
                var erasure = services.GetRequiredService<IRetentionErasure>();
                var result = await erasure.ExecuteAsync(
                    RetentionErasureRequest.Untenanted(
                        ErasureScope.For("user", targetUserId),
                        at: _asOf
                    )
                );

                LayerBExecutionHelper.EnsureNoEntityFailures(
                    result.EntityFailures,
                    "retained user-subject erasure"
                );
                if (!result.Complete)
                {
                    throw new InvalidOperationException(
                        "Expected ErasureResult.Complete == true for retained user-subject erasure."
                    );
                }

                var tableJudge = new TablePostStateJudge(database.AdminConnectionString);
                var transcriptsResult = await tableJudge.VerifyAsync(
                    "public",
                    "transcripts",
                    [
                        RowExpectation.Purged(Key(targetTranscriptId)),
                        RowExpectation.Present(
                            Key(otherTranscriptId),
                            TestSqlHelpers.Columns(("body", "other user transcript"))
                        ),
                    ],
                    strictRowCount: true
                );
                LayerBExecutionHelper.EnsureJudgeMatch(transcriptsResult, "transcripts post-state");

                var preferencesResult = await tableJudge.VerifyAsync(
                    "public",
                    "user_preferences",
                    [
                        RowExpectation.Purged(Key(targetPreferenceId)),
                        RowExpectation.Present(
                            Key(otherPreferenceId),
                            TestSqlHelpers.Columns(("locale", "fr-FR"))
                        ),
                    ],
                    strictRowCount: true
                );
                LayerBExecutionHelper.EnsureJudgeMatch(
                    preferencesResult,
                    "user_preferences post-state"
                );

                var ledgerJudge = new LedgerJudge(database.AdminConnectionString);
                var ledgerResult = await ledgerJudge.VerifyRunAsync(
                    "public",
                    new ExpectedRetentionRun(
                        result.SweepId,
                        TenantId: null,
                        RunKind: "erasure",
                        Status: "completed",
                        EntitySummaries:
                        [
                            new ExpectedEntitySummary(
                                TranscriptEntityId,
                                "transcripts",
                                "purge",
                                Affected: 1
                            ),
                            new ExpectedEntitySummary(
                                UserPreferenceEntityId,
                                "user-preferences",
                                "purge",
                                Affected: 1
                            ),
                        ]
                    )
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "erasure ledger");
            }
        );
    }

    [Fact]
    public Task UnmarkedErasureSubjectRefusedByReadinessAsync()
    {
        const string targetUserId = "usr_unmarked";

        return LayerBExecutionHelper.RunScenarioAsync<SpeechScribeUnmarkedErasureDbContext>(
            fixture,
            db =>
                BuildServiceProvider<SpeechScribeUnmarkedErasureDbContext>(
                    db,
                    new StaticRuleProvider(
                        (
                            "transcripts",
                            new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)
                        )
                    )
                ),
            db =>
            {
                db.Transcripts.Add(
                    new SpeechScribeTranscript
                    {
                        Id = "trn_unmarked",
                        UserId = targetUserId,
                        ExpiresAt = _asOf.AddDays(30),
                        Body = "unmarked subject transcript",
                        CreatedAt = _asOf.AddDays(-1),
                    }
                );

                db.UserPreferences.Add(
                    new SpeechScribeUnmarkedPreference
                    {
                        Id = "pref_unmarked",
                        UserId = targetUserId,
                        Locale = "en-GB",
                        UpdatedAt = _asOf.AddDays(-2),
                    }
                );
            },
            async (_, services) =>
            {
                var erasure = services.GetRequiredService<IRetentionErasure>();
                await Assert.ThrowsAsync<CohortReadinessException>(() =>
                    erasure.ExecuteAsync(
                        RetentionErasureRequest.Untenanted(
                            ErasureScope.For("user", targetUserId),
                            at: _asOf
                        )
                    )
                );
            }
        );
    }

    private static ServiceProvider BuildServiceProvider<TDbContext>(
        TestPostgresDatabase database,
        IRetentionRuleProvider ruleProvider
    )
        where TDbContext : DbContext =>
        LayerBExecutionHelper.BuildServiceProvider<TDbContext>(
            database.TenantRoleConnectionString,
            ruleProvider,
            options => options.SingleTenant(),
            _asOf
        );

    private static StaticRuleProvider DefaultRules() =>
        new(
            ("transcripts", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "user-preferences",
                new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
            )
        );

    private static Dictionary<string, object?> Key(string id) =>
        new(StringComparer.Ordinal) { ["id"] = id };

    private static void ConfigureHostModel<TPreference>(ModelBuilder modelBuilder)
        where TPreference : class, IUserPreferenceEntity
    {
        modelBuilder.Entity<SpeechScribeTranscript>(entity =>
        {
            entity.ToTable("transcripts", "public");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
            entity.Property(e => e.UserId).HasColumnName("user_id");
            entity.Property(e => e.ExpiresAt).HasColumnName("expires_at");
            entity.Property(e => e.Body).HasColumnName("body");
            entity.Property(e => e.CreatedAt).HasColumnName("created_at");
        });

        modelBuilder.Entity<TPreference>(entity =>
        {
            entity.ToTable("user_preferences", "public");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
            entity.Property(e => e.UserId).HasColumnName("user_id");
            entity.Property(e => e.Locale).HasColumnName("locale");
            entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
        });

        modelBuilder.ConfigureCohortTables();
    }

    private interface IUserPreferenceEntity
    {
        public string Id { get; set; }

        public string UserId { get; set; }

        public string Locale { get; set; }

        public DateTimeOffset UpdatedAt { get; set; }
    }

    private sealed class SpeechScribeDbContext(DbContextOptions<SpeechScribeDbContext> options)
        : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUserPreference> UserPreferences =>
            Set<SpeechScribeUserPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureHostModel<SpeechScribeUserPreference>(modelBuilder);
    }

    private sealed class SpeechScribeUnmarkedErasureDbContext(
        DbContextOptions<SpeechScribeUnmarkedErasureDbContext> options
    ) : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUnmarkedPreference> UserPreferences =>
            Set<SpeechScribeUnmarkedPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureHostModel<SpeechScribeUnmarkedPreference>(modelBuilder);
    }

    [Retain("transcripts", nameof(ExpiresAt))]
    [RetentionEntityId(TranscriptEntityId)]
    private sealed class SpeechScribeTranscript
    {
        public string Id { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string UserId { get; set; } = string.Empty;

        public DateTimeOffset ExpiresAt { get; set; }

        public string Body { get; set; } = string.Empty;

        public DateTimeOffset CreatedAt { get; set; }
    }

    [Retain("user-preferences", nameof(UpdatedAt))]
    [RetentionEntityId(UserPreferenceEntityId)]
    private sealed class SpeechScribeUserPreference : IUserPreferenceEntity
    {
        public string Id { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string UserId { get; set; } = string.Empty;

        public string Locale { get; set; } = string.Empty;

        public DateTimeOffset UpdatedAt { get; set; }
    }

    private sealed class SpeechScribeUnmarkedPreference : IUserPreferenceEntity
    {
        public string Id { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string UserId { get; set; } = string.Empty;

        public string Locale { get; set; } = string.Empty;

        public DateTimeOffset UpdatedAt { get; set; }
    }
}
