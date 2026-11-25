using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class SpeechScribeStyleSuite : ILayerBSuite
{
    private const string TranscriptEntityId = "51000000-0000-0000-0000-000000000001";

    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    private const string SchemaDdl = """
        CREATE TABLE public.transcripts (
            id uuid PRIMARY KEY,
            user_id uuid NOT NULL,
            expires_at timestamptz NOT NULL,
            body text NOT NULL,
            created_at timestamptz NOT NULL
        );

        CREATE TABLE public.user_preferences (
            id uuid PRIMARY KEY,
            user_id uuid NOT NULL,
            locale text NOT NULL,
            updated_at timestamptz NOT NULL
        );
        """;

    public string SuiteName => "SpeechScribeStyle";

    public async Task<LayerBSuiteResult> RunAsync(
        PostgresContainerFixture postgres,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var templateName = await postgres.CreateTemplateDatabaseAsync(
            async connection =>
            {
                await using var command = new NpgsqlCommand(SchemaDdl, connection);
                await command.ExecuteNonQueryAsync(cancellationToken);
            },
            cancellationToken
        );

        var cases = new List<LayerBCaseResult>
        {
            await RunZeroPeriodBoundarySweepAsync(postgres, templateName, cancellationToken),
            await RunErasureReachesUnmarkedErasureSubjectTableAsync(
                postgres,
                templateName,
                cancellationToken
            ),
        };

        return new LayerBSuiteResult(SuiteName, cases, []);
    }

    private static Task<LayerBCaseResult> RunZeroPeriodBoundarySweepAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        var userId = Guid.Parse("51000000-0000-0000-0001-000000000001");
        var pastDueId = Guid.Parse("51000000-0000-0000-0002-000000000001");
        var exactBoundaryId = Guid.Parse("51000000-0000-0000-0002-000000000002");
        var futureId = Guid.Parse("51000000-0000-0000-0002-000000000003");

        return RunScenarioAsync(
            postgres,
            templateName,
            "corpus/speechscribe-style/zero-period-boundary-sweep",
            new StaticRuleProvider(
                new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                {
                    ["transcripts"] = new(RetentionPeriod.Zero, RetentionStrategy.Purge),
                }
            ),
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
                var result = await sweep.ExecuteAsync(
                    RetentionSweepRequest.Untenanted(at: _asOf),
                    cancellationToken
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
                            Columns(("body", "future transcript"))
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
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
                        RequireCompletedAt: true,
                        EntitySummaries:
                        [
                            new ExpectedEntitySummary(
                                TranscriptEntityId,
                                "transcripts",
                                "purge",
                                Affected: 2,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys:
                                [
                                    pastDueId.ToString(),
                                    exactBoundaryId.ToString(),
                                ]
                            ),
                        ]
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "sweep ledger");
            },
            cancellationToken
        );
    }

    private static Task<LayerBCaseResult> RunErasureReachesUnmarkedErasureSubjectTableAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        var targetUserId = Guid.Parse("51000000-0000-0000-0003-000000000001");
        var otherUserId = Guid.Parse("51000000-0000-0000-0003-000000000002");
        var targetTranscriptId = Guid.Parse("51000000-0000-0000-0004-000000000001");
        var otherTranscriptId = Guid.Parse("51000000-0000-0000-0004-000000000002");
        var targetPreferenceId = Guid.Parse("51000000-0000-0000-0005-000000000001");
        var otherPreferenceId = Guid.Parse("51000000-0000-0000-0005-000000000002");

        return RunScenarioAsync(
            postgres,
            templateName,
            "corpus/speechscribe-style/erasure-reaches-unmarked-erasure-subject-table",
            new StaticRuleProvider(
                new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                {
                    ["transcripts"] = new(RetentionPeriod.Zero, RetentionStrategy.Purge),
                }
            ),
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
                    ),
                    cancellationToken
                );

                var tableJudge = new TablePostStateJudge(database.AdminConnectionString);
                var transcriptsResult = await tableJudge.VerifyAsync(
                    "public",
                    "transcripts",
                    [
                        RowExpectation.Purged(Key(targetTranscriptId)),
                        RowExpectation.Present(
                            Key(otherTranscriptId),
                            Columns(("body", "other user transcript"))
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(transcriptsResult, "transcripts post-state");

                var preferencesResult = await tableJudge.VerifyAsync(
                    "public",
                    "user_preferences",
                    [
                        RowExpectation.Purged(Key(targetPreferenceId)),
                        RowExpectation.Present(
                            Key(otherPreferenceId),
                            Columns(("locale", "fr-FR"))
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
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
                        RequireCompletedAt: true,
                        EntitySummaries:
                        [
                            new ExpectedEntitySummary(
                                TranscriptEntityId,
                                "transcripts",
                                "purge",
                                Affected: 1,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0
                            ),
                        ]
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "erasure ledger");
            },
            cancellationToken
        );
    }

    private static async Task<LayerBCaseResult> RunScenarioAsync(
        PostgresContainerFixture postgres,
        string templateName,
        string caseId,
        IRetentionRuleProvider ruleProvider,
        Action<SpeechScribeDbContext> seed,
        Func<TestPostgresDatabase, IServiceProvider, Task> actAndJudgeAsync,
        CancellationToken cancellationToken
    )
    {
        TestPostgresDatabase? database = null;
        ServiceProvider? serviceProvider = null;

        try
        {
            return await LayerBExecutionHelper.RunCaseAsync(
                caseId,
                async () =>
                {
                    database = await postgres.CreateDatabaseAsync(templateName, cancellationToken);
                    serviceProvider = BuildServiceProvider(
                        database.MigratorConnectionString,
                        ruleProvider
                    );

                    await using var seedScope = serviceProvider.CreateAsyncScope();
                    var db = seedScope.ServiceProvider.GetRequiredService<SpeechScribeDbContext>();
                    seed(db);
                    await db.SaveChangesAsync(cancellationToken);

                    return new ScenarioResources(database, serviceProvider);
                },
                async resources =>
                {
                    await using var actScope = resources.ServiceProvider.CreateAsyncScope();
                    await actAndJudgeAsync(resources.Database, actScope.ServiceProvider);
                }
            );
        }
        finally
        {
            if (serviceProvider is not null)
            {
                await serviceProvider.DisposeAsync();
            }

            if (database is not null)
            {
                await database.DisposeAsync();
            }
        }
    }

    private static ServiceProvider BuildServiceProvider(
        string connectionString,
        IRetentionRuleProvider ruleProvider
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));
        services.AddSingleton(ruleProvider);
        services.AddDbContext<SpeechScribeDbContext>(options =>
            options.UseNpgsql(connectionString)
        );
        services.AddCohort<SpeechScribeDbContext>(options => options.SingleTenant());
        return services.BuildServiceProvider();
    }

    private static Dictionary<string, object?> Key(Guid id) =>
        new(StringComparer.Ordinal) { ["id"] = id };

    private static Dictionary<string, object?> Columns(
        params (string Name, object? Value)[] columns
    )
    {
        var map = new Dictionary<string, object?>(columns.Length, StringComparer.Ordinal);
        foreach (var (name, value) in columns)
        {
            map[name] = value;
        }

        return map;
    }

    private sealed record ScenarioResources(
        TestPostgresDatabase Database,
        ServiceProvider ServiceProvider
    );

    private sealed class StaticRuleProvider(IReadOnlyDictionary<string, RetentionRule> rules)
        : IRetentionRuleProvider
    {
        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        ) =>
            Task.FromResult(
                rules.TryGetValue(context.Category, out var rule) ? rule : (RetentionRule?)null
            );
    }

    private sealed class SpeechScribeDbContext(DbContextOptions<SpeechScribeDbContext> options)
        : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUserPreference> UserPreferences =>
            Set<SpeechScribeUserPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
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

            modelBuilder.Entity<SpeechScribeUserPreference>(entity =>
            {
                entity.ToTable("user_preferences", "public");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
                entity.Property(e => e.UserId).HasColumnName("user_id");
                entity.Property(e => e.Locale).HasColumnName("locale");
                entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
            });
        }
    }

    [Retain("transcripts", nameof(ExpiresAt))]
    [RetentionEntityId(TranscriptEntityId)]
    private sealed class SpeechScribeTranscript
    {
        public Guid Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public DateTimeOffset ExpiresAt { get; set; }

        public string Body { get; set; } = string.Empty;

        public DateTimeOffset CreatedAt { get; set; }
    }

    private sealed class SpeechScribeUserPreference
    {
        public Guid Id { get; set; }

        [ErasureSubject("user")]
        public Guid UserId { get; set; }

        public string Locale { get; set; } = string.Empty;

        public DateTimeOffset UpdatedAt { get; set; }
    }
}
