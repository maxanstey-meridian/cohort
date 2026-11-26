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

public sealed class WayfinderSoftDeleteSuite : ILayerBSuite
{
    private const string UsersEntityId = "52000000-0000-0000-0000-000000000001";
    private const string ProjectsEntityId = "52000000-0000-0000-0000-000000000002";
    private const string EventsEntityId = "52000000-0000-0000-0000-000000000003";

    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    private static readonly string _schemaDdl = $"""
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
            deleted_by integer NULL REFERENCES public.users (id) ON DELETE NO ACTION ON UPDATE CASCADE
        );

        CREATE TABLE public.project_tasks (
            id integer PRIMARY KEY,
            project_id integer NOT NULL REFERENCES public.projects (id) ON DELETE CASCADE ON UPDATE CASCADE,
            title text NOT NULL
        );

        CREATE TABLE public.events (
            id integer PRIMARY KEY,
            title text NOT NULL,
            created_at timestamptz NULL,
            updated_at timestamptz NULL,
            deleted_at timestamptz NULL,
            deleted_by integer NULL REFERENCES public.users (id) ON DELETE CASCADE ON UPDATE CASCADE
        );

        {LayerBCohortTables.BuildCreateTablesAndGrantsSql("public")}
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
                await using var command = new NpgsqlCommand(_schemaDdl, connection);
                await command.ExecuteNonQueryAsync(cancellationToken);

                var migrationBuilder = new MigrationBuilder(
                    CohortMigrationTestHelper.NpgsqlProviderName
                );
                migrationBuilder.CreateCohortHoldGuard("public");
                migrationBuilder.GuardHeldRows(
                    "users",
                    Guid.Parse(UsersEntityId),
                    schema: "public"
                );
                migrationBuilder.GuardHeldRows(
                    "projects",
                    Guid.Parse(ProjectsEntityId),
                    schema: "public"
                );
                migrationBuilder.GuardHeldRows(
                    "events",
                    Guid.Parse(EventsEntityId),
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
            DefaultRules(),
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

                db.ProjectTasks.AddRange(
                    new WayfinderProjectTask
                    {
                        Id = 101,
                        ProjectId = 1,
                        Title = "Task On Soft-Deleted Project",
                    },
                    new WayfinderProjectTask
                    {
                        Id = 102,
                        ProjectId = 2,
                        Title = "Task On Active Project",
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
                EnsureNoEntityFailures(result);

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
                            TestSqlHelpers.Columns(("name", "Active Project"), ("deleted_at", null))
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tableResult, "projects post-state");

                var tasksResult = await tableJudge.VerifyAsync(
                    "public",
                    "project_tasks",
                    [
                        RowExpectation.Present(
                            Key(101),
                            TestSqlHelpers.Columns(
                                ("project_id", 1),
                                ("title", "Task On Soft-Deleted Project")
                            )
                        ),
                        RowExpectation.Present(
                            Key(102),
                            TestSqlHelpers.Columns(
                                ("project_id", 2),
                                ("title", "Task On Active Project")
                            )
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tasksResult, "project_tasks post-state");

                var ledgerJudge = new LedgerJudge(database.AdminConnectionString);
                var ledgerResult = await ledgerJudge.VerifyRunAsync(
                    "public",
                    new ExpectedRetentionRun(
                        result.SweepId,
                        TenantId: null,
                        RunKind: "sweep",
                        Status: "completed",
                        RequireCompletedAt: true,
                        EntitySummaries: BuildSummaries(
                            projects: new(
                                ProjectsEntityId,
                                "projects",
                                "soft_delete",
                                Affected: 1,
                                ExpectedRecordKeys: ["1"]
                            )
                        )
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
            DefaultRules(),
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
                EnsureNoEntityFailures(result);

                var tableJudge = new TablePostStateJudge(database.AdminConnectionString);
                var tableResult = await tableJudge.VerifyAsync(
                    "public",
                    "projects",
                    [
                        RowExpectation.Present(
                            Key(1),
                            TestSqlHelpers.Columns(("deleted_at", priorDeletedAt))
                        ),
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
                        EntitySummaries: BuildSummaries(
                            projects: new(
                                ProjectsEntityId,
                                "projects",
                                "soft_delete",
                                Affected: 1,
                                ExpectedRecordKeys: ["2"]
                            )
                        )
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
            DefaultRules(projects: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)),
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

                db.ProjectTasks.AddRange(
                    new WayfinderProjectTask
                    {
                        Id = 101,
                        ProjectId = 1,
                        Title = "Task On Due Purged Project",
                    },
                    new WayfinderProjectTask
                    {
                        Id = 102,
                        ProjectId = 2,
                        Title = "Task On Surviving Project",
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
                EnsureNoEntityFailures(result);

                var tableJudge = new TablePostStateJudge(database.AdminConnectionString);
                var tableResult = await tableJudge.VerifyAsync(
                    "public",
                    "projects",
                    [
                        RowExpectation.Purged(Key(1)),
                        RowExpectation.Present(
                            Key(2),
                            TestSqlHelpers.Columns(("deleted_at", keptDeletedAt))
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tableResult, "projects post-state");

                var tasksResult = await tableJudge.VerifyAsync(
                    "public",
                    "project_tasks",
                    [
                        RowExpectation.Purged(Key(101)),
                        RowExpectation.Present(
                            Key(102),
                            TestSqlHelpers.Columns(
                                ("project_id", 2),
                                ("title", "Task On Surviving Project")
                            )
                        ),
                    ],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(tasksResult, "project_tasks post-state");

                var ledgerJudge = new LedgerJudge(database.AdminConnectionString);
                var ledgerResult = await ledgerJudge.VerifyRunAsync(
                    "public",
                    new ExpectedRetentionRun(
                        result.SweepId,
                        TenantId: null,
                        RunKind: "sweep",
                        Status: "completed",
                        RequireCompletedAt: true,
                        EntitySummaries: BuildSummaries(
                            projects: new(
                                ProjectsEntityId,
                                "projects",
                                "purge",
                                Affected: 1,
                                ExpectedRecordKeys: ["1"]
                            )
                        )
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
            DefaultRules(
                users: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                projects: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                events: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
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
                EnsureNoEntityFailures(result);

                var tableJudge = new TablePostStateJudge(database.AdminConnectionString);

                var usersResult = await tableJudge.VerifyAsync(
                    "public",
                    "users",
                    [
                        RowExpectation.Present(
                            Key(1),
                            TestSqlHelpers.Columns(("name", "User Blocked By NoAction Project"))
                        ),
                        RowExpectation.Present(
                            Key(2),
                            TestSqlHelpers.Columns(("name", "User Blocked By Cascade NotDue Event"))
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
                    [RowExpectation.Present(Key(1), TestSqlHelpers.Columns(("deleted_by", 1)))],
                    strictRowCount: true,
                    cancellationToken
                );
                LayerBExecutionHelper.EnsureJudgeMatch(projectsResult, "projects post-state");

                var eventsResult = await tableJudge.VerifyAsync(
                    "public",
                    "events",
                    [
                        RowExpectation.Present(Key(1), TestSqlHelpers.Columns(("deleted_by", 2))),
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
                        EntitySummaries: BuildSummaries(
                            users: new(
                                UsersEntityId,
                                "users",
                                "purge",
                                Affected: 2,
                                Blocked: 2,
                                ExpectedRecordKeys: ["3", "4"]
                            ),
                            events: new(
                                EventsEntityId,
                                "events",
                                "purge",
                                Affected: 1,
                                ExpectedRecordKeys: ["2"]
                            )
                        )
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
        Action<WayfinderSeedDbContext> seed,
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
                        database.TenantRoleConnectionString,
                        ruleProvider
                    );

                    var seedOptions = new DbContextOptionsBuilder<WayfinderSeedDbContext>()
                        .UseNpgsql(database.TenantRoleConnectionString)
                        .Options;
                    await using var seedDb = new WayfinderSeedDbContext(seedOptions);
                    seed(seedDb);
                    await seedDb.SaveChangesAsync(cancellationToken);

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

    private static StaticRuleProvider DefaultRules(
        RetentionRule? users = null,
        RetentionRule? projects = null,
        RetentionRule? events = null
    ) =>
        new(
            (
                "users",
                users ?? new RetentionRule(RetentionPeriod.FromDays(365), RetentionStrategy.Purge)
            ),
            (
                "projects",
                projects
                    ?? new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.SoftDelete)
            ),
            (
                "events",
                events ?? new RetentionRule(RetentionPeriod.FromDays(365), RetentionStrategy.Purge)
            )
        );

    private static IReadOnlyList<ExpectedEntitySummary> BuildSummaries(
        ExpectedEntitySummary? users = null,
        ExpectedEntitySummary? projects = null,
        ExpectedEntitySummary? events = null
    ) =>
        [
            users
                ?? new ExpectedEntitySummary(
                    UsersEntityId,
                    "users",
                    "purge",
                    Affected: 0,
                    ExpectedRecordKeys: []
                ),
            projects
                ?? new ExpectedEntitySummary(
                    ProjectsEntityId,
                    "projects",
                    "purge",
                    Affected: 0,
                    ExpectedRecordKeys: []
                ),
            events
                ?? new ExpectedEntitySummary(
                    EventsEntityId,
                    "events",
                    "purge",
                    Affected: 0,
                    ExpectedRecordKeys: []
                ),
        ];

    private static void EnsureNoEntityFailures(RetentionSweepResult result)
    {
        if (result.EntityFailures.Count != 0)
        {
            throw new InvalidOperationException(
                $"Expected zero entity failures, but found {result.EntityFailures.Count}."
            );
        }
    }

    private static Dictionary<string, object?> Key(int id) =>
        new(StringComparer.Ordinal) { ["id"] = id };

    private static void ConfigureHostModel(ModelBuilder modelBuilder)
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

        modelBuilder.Entity<WayfinderProjectTask>(entity =>
        {
            entity.ToTable("project_tasks", "public");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
            entity.Property(e => e.ProjectId).HasColumnName("project_id");
            entity.Property(e => e.Title).HasColumnName("title");
            entity
                .HasOne<WayfinderProject>()
                .WithMany()
                .HasForeignKey(e => e.ProjectId)
                .OnDelete(DeleteBehavior.Cascade);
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

    private sealed record ScenarioResources(
        TestPostgresDatabase Database,
        ServiceProvider ServiceProvider
    );

    private sealed class WayfinderSeedDbContext(DbContextOptions<WayfinderSeedDbContext> options)
        : DbContext(options)
    {
        public DbSet<WayfinderUser> Users => Set<WayfinderUser>();

        public DbSet<WayfinderProject> Projects => Set<WayfinderProject>();

        public DbSet<WayfinderProjectTask> ProjectTasks => Set<WayfinderProjectTask>();

        public DbSet<WayfinderEvent> Events => Set<WayfinderEvent>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureHostModel(modelBuilder);
    }

    private sealed class WayfinderDbContext(DbContextOptions<WayfinderDbContext> options)
        : DbContext(options)
    {
        public DbSet<WayfinderUser> Users => Set<WayfinderUser>();

        public DbSet<WayfinderProject> Projects => Set<WayfinderProject>();

        public DbSet<WayfinderProjectTask> ProjectTasks => Set<WayfinderProjectTask>();

        public DbSet<WayfinderEvent> Events => Set<WayfinderEvent>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            ConfigureHostModel(modelBuilder);
            modelBuilder.ConfigureCohortTables();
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

        public DateTimeOffset? DeletedAt { get; set; }

        public int? DeletedBy { get; set; }
    }

    private sealed class WayfinderProjectTask
    {
        public int Id { get; set; }

        public int ProjectId { get; set; }

        public string Title { get; set; } = string.Empty;
    }

    [Retain("events", nameof(CreatedAt))]
    [RetentionEntityId(EventsEntityId)]
    private sealed class WayfinderEvent
    {
        public int Id { get; set; }

        public string Title { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }

        public int? DeletedBy { get; set; }
    }
}
