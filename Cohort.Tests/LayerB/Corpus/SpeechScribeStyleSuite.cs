using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class SpeechScribeStyleSuite : ILayerBSuite
{
    private const string TranscriptEntityId = "51000000-0000-0000-0000-000000000001";
    private const string UserPreferenceEntityId = "51000000-0000-0000-0000-000000000002";

    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    private static readonly string _schemaDdl =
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
                await using var command = new NpgsqlCommand(_schemaDdl, connection);
                await command.ExecuteNonQueryAsync(cancellationToken);

                var migrationBuilder = new MigrationBuilder(
                    CohortMigrationTestHelper.NpgsqlProviderName
                );
                migrationBuilder.CreateCohortHoldGuard("public");
                migrationBuilder.GuardHeldRows(
                    "transcripts",
                    Guid.Parse(TranscriptEntityId),
                    schema: "public"
                );
                migrationBuilder.GuardHeldRows(
                    "user_preferences",
                    Guid.Parse(UserPreferenceEntityId),
                    schema: "public"
                );
                await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
                    connection,
                    migrationBuilder.Operations,
                    cancellationToken
                );
            },
            cancellationToken
        );

        var cases = new List<LayerBCaseResult>
        {
            await RunZeroPeriodBoundarySweepAsync(postgres, templateName, cancellationToken),
            await RunErasureRetainedUserSubjectTablesAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunUnmarkedErasureSubjectRefusedByReadinessAsync(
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
        const string userId = "usr_5101";
        const string pastDueId = "trn_past_due";
        const string exactBoundaryId = "trn_exact_boundary";
        const string futureId = "trn_future";

        return RunScenarioAsync<SpeechScribeSeedDbContext, SpeechScribeDbContext>(
            postgres,
            templateName,
            "corpus/speechscribe-style/zero-period-boundary-sweep",
            DefaultRules(),
            options => new SpeechScribeSeedDbContext(options),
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

                EnsureNoEntityFailures(result.EntityFailures, "zero-period boundary sweep");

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
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "sweep ledger");
            },
            cancellationToken
        );
    }

    private static Task<LayerBCaseResult> RunErasureRetainedUserSubjectTablesAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        const string targetUserId = "usr_target";
        const string otherUserId = "usr_other";
        const string targetTranscriptId = "trn_target";
        const string otherTranscriptId = "trn_other";
        const string targetPreferenceId = "pref_target";
        const string otherPreferenceId = "pref_other";

        return RunScenarioAsync<SpeechScribeSeedDbContext, SpeechScribeDbContext>(
            postgres,
            templateName,
            "corpus/speechscribe-style/erasure-retained-user-subject-tables",
            DefaultRules(),
            options => new SpeechScribeSeedDbContext(options),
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

                EnsureNoEntityFailures(result.EntityFailures, "retained user-subject erasure");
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
                            TestSqlHelpers.Columns(("locale", "fr-FR"))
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
                                Affected: 1
                            ),
                            new ExpectedEntitySummary(
                                UserPreferenceEntityId,
                                "user-preferences",
                                "purge",
                                Affected: 1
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

    private static Task<LayerBCaseResult> RunUnmarkedErasureSubjectRefusedByReadinessAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        const string targetUserId = "usr_unmarked";

        return RunScenarioAsync<
            SpeechScribeUnmarkedSeedDbContext,
            SpeechScribeUnmarkedErasureDbContext
        >(
            postgres,
            templateName,
            "corpus/speechscribe-style/unmarked-erasure-subject-refused-by-readiness",
            new StaticRuleProvider(
                ("transcripts", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge))
            ),
            options => new SpeechScribeUnmarkedSeedDbContext(options),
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
                try
                {
                    await erasure.ExecuteAsync(
                        RetentionErasureRequest.Untenanted(
                            ErasureScope.For("user", targetUserId),
                            at: _asOf
                        ),
                        cancellationToken
                    );
                    throw new InvalidOperationException(
                        "Expected CohortReadinessException for unmarked [ErasureSubject] entity."
                    );
                }
                catch (CohortReadinessException) { }
            },
            cancellationToken
        );
    }

    private static async Task<LayerBCaseResult> RunScenarioAsync<TSeedDbContext, TCohortDbContext>(
        PostgresContainerFixture postgres,
        string templateName,
        string caseId,
        IRetentionRuleProvider ruleProvider,
        Func<DbContextOptions<TSeedDbContext>, TSeedDbContext> createSeedContext,
        Action<TSeedDbContext> seed,
        Func<TestPostgresDatabase, IServiceProvider, Task> actAndJudgeAsync,
        CancellationToken cancellationToken
    )
        where TSeedDbContext : DbContext
        where TCohortDbContext : DbContext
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

                    var seedOptions = new DbContextOptionsBuilder<TSeedDbContext>()
                        .UseNpgsql(database.TenantRoleConnectionString)
                        .Options;
                    await using (var seedDb = createSeedContext(seedOptions))
                    {
                        seed(seedDb);
                        await seedDb.SaveChangesAsync(cancellationToken);
                    }

                    serviceProvider = BuildServiceProvider<TCohortDbContext>(
                        database.TenantRoleConnectionString,
                        ruleProvider
                    );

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

    private static ServiceProvider BuildServiceProvider<TDbContext>(
        string connectionString,
        IRetentionRuleProvider ruleProvider
    )
        where TDbContext : DbContext
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));
        services.AddSingleton(ruleProvider);
        services.AddDbContext<TDbContext>(options => options.UseNpgsql(connectionString));
        services.AddCohort<TDbContext>(options => options.SingleTenant());
        return services.BuildServiceProvider();
    }

    private static StaticRuleProvider DefaultRules() =>
        new(
            ("transcripts", new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge)),
            (
                "user-preferences",
                new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
            )
        );

    private static void EnsureNoEntityFailures(IReadOnlyList<string> entityFailures, string context)
    {
        if (entityFailures.Count > 0)
        {
            throw new InvalidOperationException(
                $"{context}: unexpected entity failures: {string.Join("; ", entityFailures)}"
            );
        }
    }

    private static Dictionary<string, object?> Key(string id) =>
        new(StringComparer.Ordinal) { ["id"] = id };

    private static void ConfigureTranscriptEntity(ModelBuilder modelBuilder)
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
    }

    private static void ConfigureHostModel(ModelBuilder modelBuilder)
    {
        ConfigureTranscriptEntity(modelBuilder);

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

    private static void ConfigureUnmarkedHostModel(ModelBuilder modelBuilder)
    {
        ConfigureTranscriptEntity(modelBuilder);

        modelBuilder.Entity<SpeechScribeUnmarkedPreference>(entity =>
        {
            entity.ToTable("user_preferences", "public");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
            entity.Property(e => e.UserId).HasColumnName("user_id");
            entity.Property(e => e.Locale).HasColumnName("locale");
            entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
        });
    }

    private sealed record ScenarioResources(
        TestPostgresDatabase Database,
        ServiceProvider ServiceProvider
    );

    private sealed class SpeechScribeSeedDbContext(
        DbContextOptions<SpeechScribeSeedDbContext> options
    ) : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUserPreference> UserPreferences =>
            Set<SpeechScribeUserPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureHostModel(modelBuilder);
    }

    private sealed class SpeechScribeDbContext(DbContextOptions<SpeechScribeDbContext> options)
        : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUserPreference> UserPreferences =>
            Set<SpeechScribeUserPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            ConfigureHostModel(modelBuilder);
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class SpeechScribeUnmarkedSeedDbContext(
        DbContextOptions<SpeechScribeUnmarkedSeedDbContext> options
    ) : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUnmarkedPreference> UserPreferences =>
            Set<SpeechScribeUnmarkedPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureUnmarkedHostModel(modelBuilder);
    }

    private sealed class SpeechScribeUnmarkedErasureDbContext(
        DbContextOptions<SpeechScribeUnmarkedErasureDbContext> options
    ) : DbContext(options)
    {
        public DbSet<SpeechScribeTranscript> Transcripts => Set<SpeechScribeTranscript>();

        public DbSet<SpeechScribeUnmarkedPreference> UserPreferences =>
            Set<SpeechScribeUnmarkedPreference>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            ConfigureUnmarkedHostModel(modelBuilder);
            modelBuilder.ConfigureCohortTables();
        }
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
    private sealed class SpeechScribeUserPreference
    {
        public string Id { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string UserId { get; set; } = string.Empty;

        public string Locale { get; set; } = string.Empty;

        public DateTimeOffset UpdatedAt { get; set; }
    }

    private sealed class SpeechScribeUnmarkedPreference
    {
        public string Id { get; set; } = string.Empty;

        [ErasureSubject("user")]
        public string UserId { get; set; } = string.Empty;

        public string Locale { get; set; } = string.Empty;

        public DateTimeOffset UpdatedAt { get; set; }
    }
}
