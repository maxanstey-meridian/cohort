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

public sealed class WayfinderSoftDeleteSuite : ILayerBSuite
{
    private const string UsersEntityId = "52000000-0000-0000-0000-000000000001";
    private const string ProjectsEntityId = "52000000-0000-0000-0000-000000000002";
    private const string EventsEntityId = "52000000-0000-0000-0000-000000000003";

    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    private const string SchemaDdl = """
        CREATE TABLE public.users (
            id integer PRIMARY KEY,
            name text NOT NULL,
            created_at timestamptz NULL,
            updated_at timestamptz NULL
        );

        CREATE TABLE public.projects (
            id integer PRIMARY KEY,
            name text NOT NULL,
            created_at timestamptz NULL,
            updated_at timestamptz NULL,
            deleted_at timestamptz NULL,
            deleted_by integer NULL REFERENCES public.users (id) ON DELETE NO ACTION
        );

        CREATE TABLE public.events (
            id integer PRIMARY KEY,
            title text NOT NULL,
            created_at timestamptz NULL,
            updated_at timestamptz NULL,
            deleted_at timestamptz NULL,
            deleted_by integer NULL REFERENCES public.users (id) ON DELETE CASCADE
        );
        """;

    public string SuiteName => "WayfinderSoftDelete";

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
            await RunSoftDeleteTimestampOnlyStampsDeletedAtAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunIdempotentSkipAlreadySoftDeletedAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunPurgeRetiresAlreadySoftDeletedRowsAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunDeletedByFkNoActionAndCascadeAsync(postgres, templateName, cancellationToken),
        };

        return new LayerBSuiteResult(SuiteName, cases, []);
    }

    private static Task<LayerBCaseResult> RunSoftDeleteTimestampOnlyStampsDeletedAtAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    ) =>
        RunScenarioAsync(
            postgres,
            templateName,
            "corpus/wayfinder-soft-delete/soft-delete-timestamp-only-stamps-deleted-at",
            new StaticRuleProvider(
                new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                {
                    ["users"] = new(RetentionPeriod.FromDays(365), RetentionStrategy.Purge),
                    ["projects"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.SoftDelete),
                    ["events"] = new(RetentionPeriod.FromDays(365), RetentionStrategy.Purge),
                }
            ),
            db =>
            {
                db.Projects.AddRange(
                    new WayfinderProject
                    {
                        Id = 1,
                        Name = "Due Project",
                        CreatedAt = _asOf.AddDays(-45),
                        UpdatedAt = _asOf.AddDays(-40),
                        DeletedAt = null,
                        DeletedBy = null,
                    },
                    new WayfinderProject
                    {
                        Id = 2,
                        Name = "Active Project",
                        CreatedAt = _asOf.AddDays(-10),
                        UpdatedAt = _asOf.AddDays(-5),
                        DeletedAt = null,
                        DeletedBy = null,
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
                    "projects",
                    [
                        RowExpectation.SoftDeleted(
                            Key(1),
                            flagColumn: null,
                            deletedAtColumn: "deleted_at",
                            expectedDeletedAtMin: _asOf
                        ),
                        RowExpectation.Present(
                            Key(2),
                            Columns(("name", "Active Project"), ("deleted_at", null))
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tableResult, "projects post-state");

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
                                UsersEntityId,
                                "users",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                            new ExpectedEntitySummary(
                                ProjectsEntityId,
                                "projects",
                                "soft_delete",
                                Affected: 1,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: ["1"]
                            ),
                            new ExpectedEntitySummary(
                                EventsEntityId,
                                "events",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                        ]
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "soft-delete sweep ledger");
            },
            cancellationToken
        );

    private static Task<LayerBCaseResult> RunIdempotentSkipAlreadySoftDeletedAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        var priorDeletedAt = _asOf.AddDays(-15);

        return RunScenarioAsync(
            postgres,
            templateName,
            "corpus/wayfinder-soft-delete/idempotent-skip-already-soft-deleted",
            new StaticRuleProvider(
                new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                {
                    ["users"] = new(RetentionPeriod.FromDays(365), RetentionStrategy.Purge),
                    ["projects"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.SoftDelete),
                    ["events"] = new(RetentionPeriod.FromDays(365), RetentionStrategy.Purge),
                }
            ),
            db =>
            {
                db.Projects.AddRange(
                    new WayfinderProject
                    {
                        Id = 1,
                        Name = "Already Soft-Deleted Project",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = priorDeletedAt,
                        DeletedAt = priorDeletedAt,
                        DeletedBy = null,
                    },
                    new WayfinderProject
                    {
                        Id = 2,
                        Name = "Freshly Due Project",
                        CreatedAt = _asOf.AddDays(-45),
                        UpdatedAt = _asOf.AddDays(-40),
                        DeletedAt = null,
                        DeletedBy = null,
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
                    "projects",
                    [
                        RowExpectation.Present(Key(1), Columns(("deleted_at", priorDeletedAt))),
                        RowExpectation.SoftDeleted(
                            Key(2),
                            flagColumn: null,
                            deletedAtColumn: "deleted_at",
                            expectedDeletedAtMin: _asOf
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tableResult, "projects post-state");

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
                                UsersEntityId,
                                "users",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                            new ExpectedEntitySummary(
                                ProjectsEntityId,
                                "projects",
                                "soft_delete",
                                Affected: 1,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: ["2"]
                            ),
                            new ExpectedEntitySummary(
                                EventsEntityId,
                                "events",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                        ]
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(
                    ledgerResult,
                    "idempotent soft-delete ledger"
                );
            },
            cancellationToken
        );
    }

    private static Task<LayerBCaseResult> RunPurgeRetiresAlreadySoftDeletedRowsAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        var keptDeletedAt = _asOf.AddDays(-5);

        return RunScenarioAsync(
            postgres,
            templateName,
            "corpus/wayfinder-soft-delete/purge-retires-already-soft-deleted-rows",
            new StaticRuleProvider(
                new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                {
                    ["users"] = new(RetentionPeriod.FromDays(365), RetentionStrategy.Purge),
                    ["projects"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                    ["events"] = new(RetentionPeriod.FromDays(365), RetentionStrategy.Purge),
                }
            ),
            db =>
            {
                db.Projects.AddRange(
                    new WayfinderProject
                    {
                        Id = 1,
                        Name = "Soft-Deleted And Due",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-20),
                        DeletedAt = _asOf.AddDays(-20),
                        DeletedBy = null,
                    },
                    new WayfinderProject
                    {
                        Id = 2,
                        Name = "Soft-Deleted Not Yet Due",
                        CreatedAt = _asOf.AddDays(-10),
                        UpdatedAt = keptDeletedAt,
                        DeletedAt = keptDeletedAt,
                        DeletedBy = null,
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
                    "projects",
                    [
                        RowExpectation.Purged(Key(1)),
                        RowExpectation.Present(Key(2), Columns(("deleted_at", keptDeletedAt))),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tableResult, "projects post-state");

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
                                UsersEntityId,
                                "users",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                            new ExpectedEntitySummary(
                                ProjectsEntityId,
                                "projects",
                                "purge",
                                Affected: 1,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: ["1"]
                            ),
                            new ExpectedEntitySummary(
                                EventsEntityId,
                                "events",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                        ]
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(
                    ledgerResult,
                    "purge already-soft-deleted ledger"
                );
            },
            cancellationToken
        );
    }

    private static Task<LayerBCaseResult> RunDeletedByFkNoActionAndCascadeAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    ) =>
        RunScenarioAsync(
            postgres,
            templateName,
            "corpus/wayfinder-soft-delete/deleted-by-fk-no-action-and-cascade",
            new StaticRuleProvider(
                new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                {
                    ["users"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                    ["projects"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                    ["events"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                }
            ),
            db =>
            {
                db.Users.AddRange(
                    new WayfinderUser
                    {
                        Id = 1,
                        Name = "User Blocked By NoAction Project",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    },
                    new WayfinderUser
                    {
                        Id = 2,
                        Name = "User Blocked By Cascade NotDue Event",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    },
                    new WayfinderUser
                    {
                        Id = 3,
                        Name = "Unreferenced Due User",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    },
                    new WayfinderUser
                    {
                        Id = 4,
                        Name = "User With Due Cascade Event",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    }
                );

                db.Projects.Add(
                    new WayfinderProject
                    {
                        Id = 1,
                        Name = "Not Due Project Referencing User 1",
                        CreatedAt = _asOf.AddDays(-10),
                        UpdatedAt = _asOf.AddDays(-5),
                        DeletedAt = _asOf.AddDays(-5),
                        DeletedBy = 1,
                    }
                );

                db.Events.AddRange(
                    new WayfinderEvent
                    {
                        Id = 1,
                        Title = "Not Due Event Referencing User 2",
                        CreatedAt = _asOf.AddDays(-10),
                        UpdatedAt = _asOf.AddDays(-5),
                        DeletedAt = _asOf.AddDays(-5),
                        DeletedBy = 2,
                    },
                    new WayfinderEvent
                    {
                        Id = 2,
                        Title = "Due Event Referencing User 4",
                        CreatedAt = _asOf.AddDays(-45),
                        UpdatedAt = _asOf.AddDays(-40),
                        DeletedAt = _asOf.AddDays(-40),
                        DeletedBy = 4,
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

                var usersResult = await tableJudge.VerifyAsync(
                    "public",
                    "users",
                    [
                        RowExpectation.Present(
                            Key(1),
                            Columns(("name", "User Blocked By NoAction Project"))
                        ),
                        RowExpectation.Present(
                            Key(2),
                            Columns(("name", "User Blocked By Cascade NotDue Event"))
                        ),
                        RowExpectation.Purged(Key(3)),
                        RowExpectation.Purged(Key(4)),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(usersResult, "users post-state");

                var projectsResult = await tableJudge.VerifyAsync(
                    "public",
                    "projects",
                    [RowExpectation.Present(Key(1), Columns(("deleted_by", 1)))],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(projectsResult, "projects post-state");

                var eventsResult = await tableJudge.VerifyAsync(
                    "public",
                    "events",
                    [
                        RowExpectation.Present(Key(1), Columns(("deleted_by", 2))),
                        RowExpectation.Purged(Key(2)),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(eventsResult, "events post-state");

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
                                UsersEntityId,
                                "users",
                                "purge",
                                Affected: 2,
                                Held: 0,
                                Blocked: 2,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: ["3", "4"]
                            ),
                            new ExpectedEntitySummary(
                                ProjectsEntityId,
                                "projects",
                                "purge",
                                Affected: 0,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: []
                            ),
                            new ExpectedEntitySummary(
                                EventsEntityId,
                                "events",
                                "purge",
                                Affected: 1,
                                Held: 0,
                                Blocked: 0,
                                Deferred: 0,
                                NullAnchor: 0,
                                ExpectedRecordKeys: ["2"]
                            ),
                        ]
                    ),
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "deleted_by FK sweep ledger");
            },
            cancellationToken
        );

    private static async Task<LayerBCaseResult> RunScenarioAsync(
        PostgresContainerFixture postgres,
        string templateName,
        string caseId,
        IRetentionRuleProvider ruleProvider,
        Action<WayfinderDbContext> seed,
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
                    var db = seedScope.ServiceProvider.GetRequiredService<WayfinderDbContext>();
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
        services.AddDbContext<WayfinderDbContext>(options => options.UseNpgsql(connectionString));
        services.AddCohort<WayfinderDbContext>(options =>
            options.SingleTenant().SoftDeleteTimestampOnly(nameof(WayfinderProject.DeletedAt))
        );
        return services.BuildServiceProvider();
    }

    private static Dictionary<string, object?> Key(int id) =>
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

    private sealed class WayfinderDbContext(DbContextOptions<WayfinderDbContext> options)
        : DbContext(options)
    {
        public DbSet<WayfinderUser> Users => Set<WayfinderUser>();

        public DbSet<WayfinderProject> Projects => Set<WayfinderProject>();

        public DbSet<WayfinderEvent> Events => Set<WayfinderEvent>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<WayfinderUser>(entity =>
            {
                entity.ToTable("users", "public");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
                entity.Property(e => e.Name).HasColumnName("name");
                entity.Property(e => e.CreatedAt).HasColumnName("created_at");
                entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
            });

            modelBuilder.Entity<WayfinderProject>(entity =>
            {
                entity.ToTable("projects", "public");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
                entity.Property(e => e.Name).HasColumnName("name");
                entity.Property(e => e.CreatedAt).HasColumnName("created_at");
                entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
                entity.Property(e => e.DeletedAt).HasColumnName("deleted_at");
                entity.Property(e => e.DeletedBy).HasColumnName("deleted_by");
                entity
                    .HasOne<WayfinderUser>()
                    .WithMany()
                    .HasForeignKey(e => e.DeletedBy)
                    .OnDelete(DeleteBehavior.NoAction);
            });

            modelBuilder.Entity<WayfinderEvent>(entity =>
            {
                entity.ToTable("events", "public");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
                entity.Property(e => e.Title).HasColumnName("title");
                entity.Property(e => e.CreatedAt).HasColumnName("created_at");
                entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
                entity.Property(e => e.DeletedAt).HasColumnName("deleted_at");
                entity.Property(e => e.DeletedBy).HasColumnName("deleted_by");
                entity
                    .HasOne<WayfinderUser>()
                    .WithMany()
                    .HasForeignKey(e => e.DeletedBy)
                    .OnDelete(DeleteBehavior.Cascade);
            });
        }
    }

    [Retain("users", nameof(CreatedAt))]
    [RetentionEntityId(UsersEntityId)]
    private sealed class WayfinderUser
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }
    }

    [Retain("projects", nameof(CreatedAt))]
    [RetentionEntityId(ProjectsEntityId)]
    private sealed class WayfinderProject
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }

        [RetentionDeletedAt]
        public DateTimeOffset? DeletedAt { get; set; }

        public int? DeletedBy { get; set; }
    }

    [Retain("events", nameof(CreatedAt))]
    [RetentionEntityId(EventsEntityId)]
    private sealed class WayfinderEvent
    {
        public int Id { get; set; }

        public string Title { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }

        [RetentionDeletedAt]
        public DateTimeOffset? DeletedAt { get; set; }

        public int? DeletedBy { get; set; }
    }
}
