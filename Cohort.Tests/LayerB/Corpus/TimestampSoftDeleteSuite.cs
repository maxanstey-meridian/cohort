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

public sealed class TimestampSoftDeleteTemplateFixture(PostgresContainerFixture postgres)
    : LayerBTemplateFixture(postgres)
{
    internal const string UsersEntityId = "52000000-0000-0000-0000-000000000001";
    internal const string ProjectsEntityId = "52000000-0000-0000-0000-000000000002";
    internal const string EventsEntityId = "52000000-0000-0000-0000-000000000003";

    protected override string TemplateDdl { get; } = $"""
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

    protected override IReadOnlyList<(string TableName, Guid EntityId)> GuardedTables { get; } =
    [
        ("users", Guid.Parse(UsersEntityId)),
        ("projects", Guid.Parse(ProjectsEntityId)),
        ("events", Guid.Parse(EventsEntityId)),
    ];
}

[Collection(PostgresCollection.Name)]
[Trait("Category", "LayerB")]
public sealed class TimestampSoftDeleteSuite(TimestampSoftDeleteTemplateFixture fixture)
    : IClassFixture<TimestampSoftDeleteTemplateFixture>
{
    private const string UsersEntityId = TimestampSoftDeleteTemplateFixture.UsersEntityId;
    private const string ProjectsEntityId = TimestampSoftDeleteTemplateFixture.ProjectsEntityId;
    private const string EventsEntityId = TimestampSoftDeleteTemplateFixture.EventsEntityId;

    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public Task SoftDeleteTimestampOnlyStampsDeletedAtAsync() =>
        LayerBExecutionHelper.RunScenarioAsync<TimestampSoftDeleteDbContext>(
            fixture,
            db => BuildServiceProvider(db.TenantRoleConnectionString, DefaultRules()),
            db =>
            {
                db.Projects.AddRange(
                    new TrackedProject
                    {
                        Id = 1,
                        Name = "Due Project",
                        CreatedAt = _asOf.AddDays(-45),
                        UpdatedAt = _asOf.AddDays(-40),
                        DeletedAt = null,
                        DeletedBy = null,
                    },
                    new TrackedProject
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
                    new TrackedProjectTask
                    {
                        Id = 101,
                        ProjectId = 1,
                        Title = "Task On Soft-Deleted Project",
                    },
                    new TrackedProjectTask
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
                var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(at: _asOf));
                LayerBExecutionHelper.EnsureNoEntityFailures(
                    result.EntityFailures,
                    "Timestamp-only soft-delete sweep"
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
                            TestSqlHelpers.Columns(("name", "Active Project"), ("deleted_at", null))
                        ),
                    ],
                    strictRowCount: true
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
                    strictRowCount: true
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
                        EntitySummaries: BuildSummaries(
                            projects: new(
                                ProjectsEntityId,
                                "projects",
                                "soft_delete",
                                Affected: 1,
                                ExpectedRecordKeys: ["1"]
                            )
                        )
                    )
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "soft-delete sweep ledger");
            }
        );

    [Fact]
    public Task IdempotentSkipAlreadySoftDeletedAsync()
    {
        var priorDeletedAt = _asOf.AddDays(-15);

        return LayerBExecutionHelper.RunScenarioAsync<TimestampSoftDeleteDbContext>(
            fixture,
            db => BuildServiceProvider(db.TenantRoleConnectionString, DefaultRules()),
            db =>
            {
                db.Projects.AddRange(
                    new TrackedProject
                    {
                        Id = 1,
                        Name = "Already Soft-Deleted Project",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = priorDeletedAt,
                        DeletedAt = priorDeletedAt,
                        DeletedBy = null,
                    },
                    new TrackedProject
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
                var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(at: _asOf));
                LayerBExecutionHelper.EnsureNoEntityFailures(
                    result.EntityFailures,
                    "Timestamp-only idempotent soft-delete sweep"
                );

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
                    strictRowCount: true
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
                        EntitySummaries: BuildSummaries(
                            projects: new(
                                ProjectsEntityId,
                                "projects",
                                "soft_delete",
                                Affected: 1,
                                ExpectedRecordKeys: ["2"]
                            )
                        )
                    )
                );
                LayerBExecutionHelper.EnsureJudgeMatch(
                    ledgerResult,
                    "idempotent soft-delete ledger"
                );
            }
        );
    }

    [Fact]
    public Task PurgeRetiresAlreadySoftDeletedRowsAsync()
    {
        var keptDeletedAt = _asOf.AddDays(-5);

        return LayerBExecutionHelper.RunScenarioAsync<TimestampSoftDeleteDbContext>(
            fixture,
            db =>
                BuildServiceProvider(
                    db.TenantRoleConnectionString,
                    DefaultRules(
                        projects: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                    )
                ),
            db =>
            {
                db.Projects.AddRange(
                    new TrackedProject
                    {
                        Id = 1,
                        Name = "Soft-Deleted And Due",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-20),
                        DeletedAt = _asOf.AddDays(-20),
                        DeletedBy = null,
                    },
                    new TrackedProject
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
                    new TrackedProjectTask
                    {
                        Id = 101,
                        ProjectId = 1,
                        Title = "Task On Due Purged Project",
                    },
                    new TrackedProjectTask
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
                var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(at: _asOf));
                LayerBExecutionHelper.EnsureNoEntityFailures(
                    result.EntityFailures,
                    "Timestamp-only purge already-soft-deleted sweep"
                );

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
                    strictRowCount: true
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
                    strictRowCount: true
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
                        EntitySummaries: BuildSummaries(
                            projects: new(
                                ProjectsEntityId,
                                "projects",
                                "purge",
                                Affected: 1,
                                ExpectedRecordKeys: ["1"]
                            )
                        )
                    )
                );
                LayerBExecutionHelper.EnsureJudgeMatch(
                    ledgerResult,
                    "purge already-soft-deleted ledger"
                );
            }
        );
    }

    [Fact]
    public Task DeletedByFkNoActionAndCascadeAsync() =>
        LayerBExecutionHelper.RunScenarioAsync<TimestampSoftDeleteDbContext>(
            fixture,
            db =>
                BuildServiceProvider(
                    db.TenantRoleConnectionString,
                    DefaultRules(
                        users: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                        projects: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                        events: new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                    )
                ),
            db =>
            {
                db.Users.AddRange(
                    new TrackedUser
                    {
                        Id = 1,
                        Name = "User Blocked By NoAction Project",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    },
                    new TrackedUser
                    {
                        Id = 2,
                        Name = "User Blocked By Cascade NotDue Event",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    },
                    new TrackedUser
                    {
                        Id = 3,
                        Name = "Unreferenced Due User",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    },
                    new TrackedUser
                    {
                        Id = 4,
                        Name = "User With Due Cascade Event",
                        CreatedAt = _asOf.AddDays(-60),
                        UpdatedAt = _asOf.AddDays(-60),
                    }
                );

                db.Projects.Add(
                    new TrackedProject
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
                    new TrackedEvent
                    {
                        Id = 1,
                        Title = "Not Due Event Referencing User 2",
                        CreatedAt = _asOf.AddDays(-10),
                        UpdatedAt = _asOf.AddDays(-5),
                        DeletedAt = _asOf.AddDays(-5),
                        DeletedBy = 2,
                    },
                    new TrackedEvent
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
                var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(at: _asOf));
                LayerBExecutionHelper.EnsureNoEntityFailures(
                    result.EntityFailures,
                    "Timestamp-only deleted_by FK sweep"
                );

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
                    strictRowCount: true
                );
                LayerBExecutionHelper.EnsureJudgeMatch(usersResult, "users post-state");

                var projectsResult = await tableJudge.VerifyAsync(
                    "public",
                    "projects",
                    [RowExpectation.Present(Key(1), TestSqlHelpers.Columns(("deleted_by", 1)))],
                    strictRowCount: true
                );
                LayerBExecutionHelper.EnsureJudgeMatch(projectsResult, "projects post-state");

                var eventsResult = await tableJudge.VerifyAsync(
                    "public",
                    "events",
                    [
                        RowExpectation.Present(Key(1), TestSqlHelpers.Columns(("deleted_by", 2))),
                        RowExpectation.Purged(Key(2)),
                    ],
                    strictRowCount: true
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
                    )
                );
                LayerBExecutionHelper.EnsureJudgeMatch(ledgerResult, "deleted_by FK sweep ledger");
            }
        );

    private static ServiceProvider BuildServiceProvider(
        string connectionString,
        IRetentionRuleProvider ruleProvider
    ) =>
        LayerBExecutionHelper.BuildServiceProvider<TimestampSoftDeleteDbContext>(
            connectionString,
            ruleProvider,
            options =>
                options.SingleTenant().SoftDeleteTimestampOnly(nameof(TrackedProject.DeletedAt)),
            _asOf
        );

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

    private static Dictionary<string, object?> Key(int id) =>
        new(StringComparer.Ordinal) { ["id"] = id };

    private sealed class TimestampSoftDeleteDbContext(
        DbContextOptions<TimestampSoftDeleteDbContext> options
    ) : DbContext(options)
    {
        public DbSet<TrackedUser> Users => Set<TrackedUser>();

        public DbSet<TrackedProject> Projects => Set<TrackedProject>();

        public DbSet<TrackedProjectTask> ProjectTasks => Set<TrackedProjectTask>();

        public DbSet<TrackedEvent> Events => Set<TrackedEvent>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TrackedUser>(entity =>
            {
                entity.ToTable("users", "public");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
                entity.Property(e => e.Name).HasColumnName("name");
                entity.Property(e => e.CreatedAt).HasColumnName("created_at");
                entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
            });

            modelBuilder.Entity<TrackedProject>(entity =>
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
                    .HasOne<TrackedUser>()
                    .WithMany()
                    .HasForeignKey(e => e.DeletedBy)
                    .OnDelete(DeleteBehavior.NoAction);
            });

            modelBuilder.Entity<TrackedProjectTask>(entity =>
            {
                entity.ToTable("project_tasks", "public");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id").ValueGeneratedNever();
                entity.Property(e => e.ProjectId).HasColumnName("project_id");
                entity.Property(e => e.Title).HasColumnName("title");
                entity
                    .HasOne<TrackedProject>()
                    .WithMany()
                    .HasForeignKey(e => e.ProjectId)
                    .OnDelete(DeleteBehavior.Cascade);
            });

            modelBuilder.Entity<TrackedEvent>(entity =>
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
                    .HasOne<TrackedUser>()
                    .WithMany()
                    .HasForeignKey(e => e.DeletedBy)
                    .OnDelete(DeleteBehavior.Cascade);
            });

            modelBuilder.ConfigureCohortTables();
        }
    }

    [Retain("users", nameof(CreatedAt))]
    [RetentionEntityId(UsersEntityId)]
    private sealed class TrackedUser
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }
    }

    [Retain("projects", nameof(CreatedAt))]
    [RetentionEntityId(ProjectsEntityId)]
    private sealed class TrackedProject
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }

        public int? DeletedBy { get; set; }
    }

    private sealed class TrackedProjectTask
    {
        public int Id { get; set; }

        public int ProjectId { get; set; }

        public string Title { get; set; } = string.Empty;
    }

    [Retain("events", nameof(CreatedAt))]
    [RetentionEntityId(EventsEntityId)]
    private sealed class TrackedEvent
    {
        public int Id { get; set; }

        public string Title { get; set; } = string.Empty;

        public DateTimeOffset? CreatedAt { get; set; }

        public DateTimeOffset? UpdatedAt { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }

        public int? DeletedBy { get; set; }
    }
}
