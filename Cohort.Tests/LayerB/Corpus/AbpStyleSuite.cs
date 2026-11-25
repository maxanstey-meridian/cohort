using System.Text.Json;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class AbpStyleSuite : ILayerBSuite
{
    private const string UserEntityIdText = "b2000000-0000-0000-0000-000000000001";
    private const string OrgUnitEntityIdText = "b2000000-0000-0000-0000-000000000002";
    private const string AuditLogEntityIdText = "b2000000-0000-0000-0000-000000000003";

    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    private static readonly Guid _tenantA = Guid.Parse("a1000000-0000-0000-0000-000000000001");
    private static readonly Guid _tenantB = Guid.Parse("a1000000-0000-0000-0000-000000000002");

    private const string TemplateDdl = """
        CREATE TABLE public."AbpUsers" (
            "Id" uuid NOT NULL,
            "TenantId" uuid NULL,
            "UserName" character varying(256) NOT NULL,
            "Email" character varying(256) NOT NULL,
            "EntityVersion" integer NOT NULL DEFAULT 0,
            "ExtraProperties" text NOT NULL,
            "ConcurrencyStamp" character varying(40) NOT NULL,
            "CreationTime" timestamp with time zone NOT NULL,
            "LastModificationTime" timestamp with time zone NULL,
            "IsDeleted" boolean NOT NULL DEFAULT false,
            "DeleterId" uuid NULL,
            "DeletionTime" timestamp with time zone NULL,
            CONSTRAINT "PK_AbpUsers" PRIMARY KEY ("Id")
        );

        CREATE TABLE public."AbpOrganizationUnits" (
            "Id" uuid NOT NULL,
            "TenantId" uuid NULL,
            "ParentId" uuid NULL,
            "Code" character varying(95) NOT NULL,
            "DisplayName" character varying(128) NOT NULL,
            "EntityVersion" integer NOT NULL DEFAULT 0,
            "ExtraProperties" text NOT NULL,
            "ConcurrencyStamp" character varying(40) NOT NULL,
            "CreationTime" timestamp with time zone NOT NULL,
            "LastModificationTime" timestamp with time zone NULL,
            "IsDeleted" boolean NOT NULL DEFAULT false,
            "DeleterId" uuid NULL,
            "DeletionTime" timestamp with time zone NULL,
            CONSTRAINT "PK_AbpOrganizationUnits" PRIMARY KEY ("Id"),
            CONSTRAINT "FK_AbpOrganizationUnits_AbpOrganizationUnits_ParentId"
                FOREIGN KEY ("ParentId") REFERENCES public."AbpOrganizationUnits" ("Id") ON DELETE NO ACTION
        );

        CREATE TABLE public."AbpUserRoles" (
            "UserId" uuid NOT NULL,
            "RoleId" uuid NOT NULL,
            "TenantId" uuid NULL,
            CONSTRAINT "PK_AbpUserRoles" PRIMARY KEY ("UserId", "RoleId"),
            CONSTRAINT "FK_AbpUserRoles_AbpUsers_UserId"
                FOREIGN KEY ("UserId") REFERENCES public."AbpUsers" ("Id") ON DELETE CASCADE
        );

        CREATE TABLE public."AbpAuditLogs" (
            "Id" uuid NOT NULL,
            "TenantId" uuid NULL,
            "UserId" uuid NULL,
            "ApplicationName" character varying(96) NULL,
            "ExecutionTime" timestamp with time zone NOT NULL,
            "ExecutionDuration" integer NOT NULL,
            "ExtraProperties" text NOT NULL,
            "ConcurrencyStamp" character varying(40) NOT NULL,
            CONSTRAINT "PK_AbpAuditLogs" PRIMARY KEY ("Id")
        );

        CREATE TABLE public."AbpAuditLogActions" (
            "Id" uuid NOT NULL,
            "TenantId" uuid NULL,
            "AuditLogId" uuid NOT NULL,
            "ServiceName" character varying(256) NULL,
            "MethodName" character varying(128) NULL,
            "ExecutionTime" timestamp with time zone NOT NULL,
            "ExecutionDuration" integer NOT NULL,
            "ExtraProperties" text NULL,
            CONSTRAINT "PK_AbpAuditLogActions" PRIMARY KEY ("Id"),
            CONSTRAINT "FK_AbpAuditLogActions_AbpAuditLogs_AuditLogId"
                FOREIGN KEY ("AuditLogId") REFERENCES public."AbpAuditLogs" ("Id") ON DELETE CASCADE
        );
        """;

    public string SuiteName => "AbpStyle";

    public async Task<LayerBSuiteResult> RunAsync(
        PostgresContainerFixture postgres,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var templateName = await postgres.CreateTemplateDatabaseAsync(
            async connection =>
            {
                await using var command = new NpgsqlCommand(TemplateDdl, connection);
                await command.ExecuteNonQueryAsync(cancellationToken);
            },
            cancellationToken
        );

        var cases = new List<LayerBCaseResult>
        {
            await RunSoftDeleteFlagTimestampWithVersionIncrementAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunAlreadySoftDeletedSkippedAndPurgedAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunTenantIsolationNullableTenantIdAsync(
                postgres,
                templateName,
                cancellationToken
            ),
            await RunSelfReferencingNoActionOrgUnitBlockingAsync(
                postgres,
                templateName,
                cancellationToken
            ),
        };

        return new LayerBSuiteResult(SuiteName, cases, []);
    }

    private static async Task<LayerBCaseResult> RunSoftDeleteFlagTimestampWithVersionIncrementAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres.CreateDatabaseAsync(templateName, cancellationToken);
        ServiceProvider? services = null;

        var dueUserId = Guid.Parse("b2100000-0000-0000-0000-000000000001");
        var freshUserId = Guid.Parse("b2100000-0000-0000-0000-000000000002");
        var roleId = Guid.Parse("b2100000-0000-0000-0000-000000000099");

        try
        {
            return await LayerBExecutionHelper.RunCaseAsync(
                "corpus/abp-style/soft-delete-flag-timestamp-with-version-increment",
                setupAsync: async () =>
                {
                    var rules = new MutableRuleProvider(
                        new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                        {
                            ["abp-users"] = new(
                                RetentionPeriod.FromDays(30),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-org-units"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-audit-logs"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.Purge
                            ),
                        }
                    );

                    services = BuildServices(db.MigratorConnectionString, rules, _tenantA);

                    await using var scope = services.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<AbpStyleDbContext>();

                    context.Users.AddRange(
                        new AbpUser
                        {
                            Id = dueUserId,
                            TenantId = _tenantA,
                            UserName = "due.user",
                            Email = "due@tenant-a.example",
                            EntityVersion = 2,
                            ExtraProperties = new Dictionary<string, string>(StringComparer.Ordinal)
                            {
                                ["tier"] = "standard",
                            },
                            ConcurrencyStamp = "stamp-due-1",
                            CreationTime = _sweepAt.AddDays(-60),
                            IsDeleted = false,
                        },
                        new AbpUser
                        {
                            Id = freshUserId,
                            TenantId = _tenantA,
                            UserName = "fresh.user",
                            Email = "fresh@tenant-a.example",
                            EntityVersion = 1,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-fresh-1",
                            CreationTime = _sweepAt.AddDays(-5),
                            IsDeleted = false,
                        }
                    );

                    context.UserRoles.Add(
                        new AbpUserRole
                        {
                            UserId = dueUserId,
                            RoleId = roleId,
                            TenantId = _tenantA,
                        }
                    );

                    await context.SaveChangesAsync(cancellationToken);
                },
                actAndJudgeAsync: async () =>
                {
                    await using var scope = services!.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

                    var result = await sweep.ExecuteAsync(
                        RetentionSweepRequest.Tenanted(new TenantContext(_tenantA), _sweepAt),
                        cancellationToken
                    );

                    if (result.EntityFailures.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Sweep reported entity failures: {string.Join("; ", result.EntityFailures)}"
                        );
                    }

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpUsers",
                            [
                                RowExpectation.SoftDeleted(
                                    Key("Id", dueUserId),
                                    flagColumn: "IsDeleted",
                                    deletedAtColumn: "DeletionTime",
                                    expectedDeletedAtMin: _sweepAt
                                ),
                                RowExpectation.Present(
                                    Key("Id", dueUserId),
                                    Values(("EntityVersion", 3), ("LastModificationTime", _sweepAt))
                                ),
                                RowExpectation.Present(
                                    Key("Id", freshUserId),
                                    Values(
                                        ("IsDeleted", false),
                                        ("DeletionTime", null),
                                        ("EntityVersion", 1)
                                    )
                                ),
                            ],
                            strictRowCount: false,
                            cancellationToken
                        ),
                        "AbpUsers soft-delete post-state"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpUserRoles",
                            [
                                RowExpectation.Present(
                                    CompositeKey(("UserId", dueUserId), ("RoleId", roleId)),
                                    Values(("TenantId", _tenantA))
                                ),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpUserRoles preserved on soft-delete"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge.VerifyRunAsync(
                            "public",
                            new ExpectedRetentionRun(
                                result.SweepId,
                                TenantId: _tenantA.ToString(),
                                RunKind: "sweep",
                                Status: "completed",
                                RequireCompletedAt: true,
                                EntitySummaries:
                                [
                                    new ExpectedEntitySummary(
                                        UserEntityIdText,
                                        "abp-users",
                                        "soft_delete",
                                        Affected: 1,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        OrgUnitEntityIdText,
                                        "abp-org-units",
                                        "soft_delete",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        AuditLogEntityIdText,
                                        "abp-audit-logs",
                                        "purge",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                ]
                            ),
                            cancellationToken
                        ),
                        "ABP soft-delete sweep ledger"
                    );
                }
            );
        }
        finally
        {
            if (services is not null)
            {
                await services.DisposeAsync();
            }
        }
    }

    private static async Task<LayerBCaseResult> RunAlreadySoftDeletedSkippedAndPurgedAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres.CreateDatabaseAsync(templateName, cancellationToken);
        ServiceProvider? services = null;
        MutableRuleProvider? rules = null;

        var alreadyDeletedId = Guid.Parse("b2200000-0000-0000-0000-000000000001");
        var activeDueId = Guid.Parse("b2200000-0000-0000-0000-000000000002");
        var roleId = Guid.Parse("b2200000-0000-0000-0000-000000000099");
        var originalDeletionTime = _sweepAt.AddDays(-10);

        try
        {
            return await LayerBExecutionHelper.RunCaseAsync(
                "corpus/abp-style/already-soft-deleted-skipped-by-soft-delete-and-purged-by-purge",
                setupAsync: async () =>
                {
                    rules = new MutableRuleProvider(
                        new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                        {
                            ["abp-users"] = new(
                                RetentionPeriod.FromDays(30),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-org-units"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-audit-logs"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.Purge
                            ),
                        }
                    );

                    services = BuildServices(db.MigratorConnectionString, rules, _tenantA);

                    await using var scope = services.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<AbpStyleDbContext>();

                    context.Users.AddRange(
                        new AbpUser
                        {
                            Id = alreadyDeletedId,
                            TenantId = _tenantA,
                            UserName = "already.deleted",
                            Email = "already@tenant-a.example",
                            EntityVersion = 4,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-already-1",
                            CreationTime = _sweepAt.AddDays(-90),
                            IsDeleted = true,
                            DeletionTime = originalDeletionTime,
                        },
                        new AbpUser
                        {
                            Id = activeDueId,
                            TenantId = _tenantA,
                            UserName = "active.due",
                            Email = "active.due@tenant-a.example",
                            EntityVersion = 1,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-active-1",
                            CreationTime = _sweepAt.AddDays(-60),
                            IsDeleted = false,
                        }
                    );

                    context.UserRoles.Add(
                        new AbpUserRole
                        {
                            UserId = alreadyDeletedId,
                            RoleId = roleId,
                            TenantId = _tenantA,
                        }
                    );

                    await context.SaveChangesAsync(cancellationToken);
                },
                actAndJudgeAsync: async () =>
                {
                    await using var scope = services!.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);

                    var softDeleteResult = await sweep.ExecuteAsync(
                        RetentionSweepRequest.Tenanted(new TenantContext(_tenantA), _sweepAt),
                        cancellationToken
                    );

                    if (softDeleteResult.EntityFailures.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Soft-delete sweep failed: {string.Join("; ", softDeleteResult.EntityFailures)}"
                        );
                    }

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpUsers",
                            [
                                RowExpectation.Present(
                                    Key("Id", alreadyDeletedId),
                                    Values(
                                        ("IsDeleted", true),
                                        ("DeletionTime", originalDeletionTime),
                                        ("EntityVersion", 4)
                                    )
                                ),
                                RowExpectation.SoftDeleted(
                                    Key("Id", activeDueId),
                                    flagColumn: "IsDeleted",
                                    deletedAtColumn: "DeletionTime",
                                    expectedDeletedAtMin: _sweepAt
                                ),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpUsers after soft-delete sweep"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge.VerifyRunAsync(
                            "public",
                            new ExpectedRetentionRun(
                                softDeleteResult.SweepId,
                                TenantId: _tenantA.ToString(),
                                RunKind: "sweep",
                                Status: "completed",
                                RequireCompletedAt: true,
                                EntitySummaries:
                                [
                                    new ExpectedEntitySummary(
                                        UserEntityIdText,
                                        "abp-users",
                                        "soft_delete",
                                        Affected: 1,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        OrgUnitEntityIdText,
                                        "abp-org-units",
                                        "soft_delete",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        AuditLogEntityIdText,
                                        "abp-audit-logs",
                                        "purge",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                ]
                            ),
                            cancellationToken
                        ),
                        "Soft-delete sweep ledger"
                    );

                    rules!.SetRule(
                        "abp-users",
                        new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                    );

                    var purgeResult = await sweep.ExecuteAsync(
                        RetentionSweepRequest.Tenanted(new TenantContext(_tenantA), _sweepAt),
                        cancellationToken
                    );

                    if (purgeResult.EntityFailures.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Purge sweep failed: {string.Join("; ", purgeResult.EntityFailures)}"
                        );
                    }

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpUsers",
                            [
                                RowExpectation.Purged(Key("Id", alreadyDeletedId)),
                                RowExpectation.Purged(Key("Id", activeDueId)),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpUsers after purge sweep"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpUserRoles",
                            [
                                RowExpectation.Purged(
                                    CompositeKey(("UserId", alreadyDeletedId), ("RoleId", roleId))
                                ),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpUserRoles cascade-purged"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge.VerifyRunAsync(
                            "public",
                            new ExpectedRetentionRun(
                                purgeResult.SweepId,
                                TenantId: _tenantA.ToString(),
                                RunKind: "sweep",
                                Status: "completed",
                                RequireCompletedAt: true,
                                EntitySummaries:
                                [
                                    new ExpectedEntitySummary(
                                        UserEntityIdText,
                                        "abp-users",
                                        "purge",
                                        Affected: 2,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        OrgUnitEntityIdText,
                                        "abp-org-units",
                                        "soft_delete",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        AuditLogEntityIdText,
                                        "abp-audit-logs",
                                        "purge",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                ]
                            ),
                            cancellationToken
                        ),
                        "Purge sweep ledger"
                    );
                }
            );
        }
        finally
        {
            if (services is not null)
            {
                await services.DisposeAsync();
            }
        }
    }

    private static async Task<LayerBCaseResult> RunTenantIsolationNullableTenantIdAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres.CreateDatabaseAsync(templateName, cancellationToken);
        ServiceProvider? services = null;

        var logTenantA = Guid.Parse("b2300000-0000-0000-0000-000000000001");
        var logTenantB = Guid.Parse("b2300000-0000-0000-0000-000000000002");
        var logHostNull = Guid.Parse("b2300000-0000-0000-0000-000000000003");
        var actionTenantA = Guid.Parse("b2300000-0000-0000-0000-000000000011");
        var actionTenantB = Guid.Parse("b2300000-0000-0000-0000-000000000012");
        var actionHostNull = Guid.Parse("b2300000-0000-0000-0000-000000000013");

        try
        {
            return await LayerBExecutionHelper.RunCaseAsync(
                "corpus/abp-style/tenant-isolation-nullable-tenant-id",
                setupAsync: async () =>
                {
                    var rules = new MutableRuleProvider(
                        new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                        {
                            ["abp-users"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-org-units"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-audit-logs"] = new(
                                RetentionPeriod.FromDays(30),
                                RetentionStrategy.Purge
                            ),
                        }
                    );

                    services = BuildServices(db.MigratorConnectionString, rules, _tenantA);

                    await using var scope = services.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<AbpStyleDbContext>();

                    context.AuditLogs.AddRange(
                        new AbpAuditLog
                        {
                            Id = logTenantA,
                            TenantId = _tenantA,
                            ApplicationName = "TenantA",
                            ExecutionTime = _sweepAt.AddDays(-60),
                            ExecutionDuration = 42,
                            ExtraProperties = new Dictionary<string, string>(StringComparer.Ordinal)
                            {
                                ["env"] = "prod",
                            },
                            ConcurrencyStamp = "stamp-log-a",
                        },
                        new AbpAuditLog
                        {
                            Id = logTenantB,
                            TenantId = _tenantB,
                            ApplicationName = "TenantB",
                            ExecutionTime = _sweepAt.AddDays(-60),
                            ExecutionDuration = 15,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-log-b",
                        },
                        new AbpAuditLog
                        {
                            Id = logHostNull,
                            TenantId = null,
                            ApplicationName = "Host",
                            ExecutionTime = _sweepAt.AddDays(-60),
                            ExecutionDuration = 7,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-log-host",
                        }
                    );

                    context.AuditLogActions.AddRange(
                        new AbpAuditLogAction
                        {
                            Id = actionTenantA,
                            TenantId = _tenantA,
                            AuditLogId = logTenantA,
                            ServiceName = "UsersAppService",
                            MethodName = "GetAsync",
                            ExecutionTime = _sweepAt.AddDays(-60),
                            ExecutionDuration = 12,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                        },
                        new AbpAuditLogAction
                        {
                            Id = actionTenantB,
                            TenantId = _tenantB,
                            AuditLogId = logTenantB,
                            ServiceName = "UsersAppService",
                            MethodName = "GetAsync",
                            ExecutionTime = _sweepAt.AddDays(-60),
                            ExecutionDuration = 10,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                        },
                        new AbpAuditLogAction
                        {
                            Id = actionHostNull,
                            TenantId = null,
                            AuditLogId = logHostNull,
                            ServiceName = "HostAppService",
                            MethodName = "PingAsync",
                            ExecutionTime = _sweepAt.AddDays(-60),
                            ExecutionDuration = 3,
                            ExtraProperties = null,
                        }
                    );

                    await context.SaveChangesAsync(cancellationToken);
                },
                actAndJudgeAsync: async () =>
                {
                    await using var scope = services!.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

                    var result = await sweep.ExecuteAsync(
                        RetentionSweepRequest.Tenanted(new TenantContext(_tenantA), _sweepAt),
                        cancellationToken
                    );

                    if (result.EntityFailures.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Sweep reported entity failures: {string.Join("; ", result.EntityFailures)}"
                        );
                    }

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpAuditLogs",
                            [
                                RowExpectation.Purged(Key("Id", logTenantA)),
                                RowExpectation.Present(
                                    Key("Id", logTenantB),
                                    Values(("TenantId", _tenantB))
                                ),
                                RowExpectation.Present(
                                    Key("Id", logHostNull),
                                    Values(("TenantId", null))
                                ),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpAuditLogs tenant isolation post-state"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpAuditLogActions",
                            [
                                RowExpectation.Purged(Key("Id", actionTenantA)),
                                RowExpectation.Present(
                                    Key("Id", actionTenantB),
                                    Values(("TenantId", _tenantB))
                                ),
                                RowExpectation.Present(
                                    Key("Id", actionHostNull),
                                    Values(("TenantId", null))
                                ),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpAuditLogActions tenant isolation post-state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge.VerifyRunAsync(
                            "public",
                            new ExpectedRetentionRun(
                                result.SweepId,
                                TenantId: _tenantA.ToString(),
                                RunKind: "sweep",
                                Status: "completed",
                                RequireCompletedAt: true,
                                EntitySummaries:
                                [
                                    new ExpectedEntitySummary(
                                        UserEntityIdText,
                                        "abp-users",
                                        "soft_delete",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        OrgUnitEntityIdText,
                                        "abp-org-units",
                                        "soft_delete",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        AuditLogEntityIdText,
                                        "abp-audit-logs",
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
                        ),
                        "Tenant-isolation sweep ledger"
                    );
                }
            );
        }
        finally
        {
            if (services is not null)
            {
                await services.DisposeAsync();
            }
        }
    }

    private static async Task<LayerBCaseResult> RunSelfReferencingNoActionOrgUnitBlockingAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres.CreateDatabaseAsync(templateName, cancellationToken);
        ServiceProvider? services = null;

        var rootOrgId = Guid.Parse("b2400000-0000-0000-0000-000000000001");
        var childOrgId = Guid.Parse("b2400000-0000-0000-0000-000000000002");
        var leafDueOrgId = Guid.Parse("b2400000-0000-0000-0000-000000000003");

        try
        {
            return await LayerBExecutionHelper.RunCaseAsync(
                "corpus/abp-style/self-referencing-no-action-org-unit-blocking",
                setupAsync: async () =>
                {
                    var rules = new MutableRuleProvider(
                        new Dictionary<string, RetentionRule>(StringComparer.Ordinal)
                        {
                            ["abp-users"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.SoftDelete
                            ),
                            ["abp-org-units"] = new(
                                RetentionPeriod.FromDays(30),
                                RetentionStrategy.Purge
                            ),
                            ["abp-audit-logs"] = new(
                                RetentionPeriod.FromDays(365),
                                RetentionStrategy.Purge
                            ),
                        }
                    );

                    services = BuildServices(db.MigratorConnectionString, rules, _tenantA);

                    await using var scope = services.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<AbpStyleDbContext>();

                    context.OrganizationUnits.AddRange(
                        new AbpOrganizationUnit
                        {
                            Id = rootOrgId,
                            TenantId = _tenantA,
                            ParentId = null,
                            Code = "00001",
                            DisplayName = "Headquarters",
                            EntityVersion = 1,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-org-root",
                            CreationTime = _sweepAt.AddDays(-90),
                            IsDeleted = false,
                        },
                        new AbpOrganizationUnit
                        {
                            Id = childOrgId,
                            TenantId = _tenantA,
                            ParentId = rootOrgId,
                            Code = "00001.00001",
                            DisplayName = "Active Branch",
                            EntityVersion = 1,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-org-child",
                            CreationTime = _sweepAt.AddDays(-5),
                            IsDeleted = false,
                        },
                        new AbpOrganizationUnit
                        {
                            Id = leafDueOrgId,
                            TenantId = _tenantA,
                            ParentId = null,
                            Code = "00002",
                            DisplayName = "Retired Office",
                            EntityVersion = 1,
                            ExtraProperties = new Dictionary<string, string>(
                                StringComparer.Ordinal
                            ),
                            ConcurrencyStamp = "stamp-org-leaf",
                            CreationTime = _sweepAt.AddDays(-90),
                            IsDeleted = false,
                        }
                    );

                    await context.SaveChangesAsync(cancellationToken);
                },
                actAndJudgeAsync: async () =>
                {
                    await using var scope = services!.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();

                    var result = await sweep.ExecuteAsync(
                        RetentionSweepRequest.Tenanted(new TenantContext(_tenantA), _sweepAt),
                        cancellationToken
                    );

                    if (result.EntityFailures.Count > 0)
                    {
                        throw new InvalidOperationException(
                            $"Sweep reported entity failures: {string.Join("; ", result.EntityFailures)}"
                        );
                    }

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge.VerifyAsync(
                            "public",
                            "AbpOrganizationUnits",
                            [
                                RowExpectation.Present(
                                    Key("Id", rootOrgId),
                                    Values(("DisplayName", "Headquarters"))
                                ),
                                RowExpectation.Present(
                                    Key("Id", childOrgId),
                                    Values(("ParentId", rootOrgId))
                                ),
                                RowExpectation.Purged(Key("Id", leafDueOrgId)),
                            ],
                            strictRowCount: true,
                            cancellationToken
                        ),
                        "AbpOrganizationUnits self-referencing NO ACTION post-state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge.VerifyRunAsync(
                            "public",
                            new ExpectedRetentionRun(
                                result.SweepId,
                                TenantId: _tenantA.ToString(),
                                RunKind: "sweep",
                                Status: "completed",
                                RequireCompletedAt: true,
                                EntitySummaries:
                                [
                                    new ExpectedEntitySummary(
                                        UserEntityIdText,
                                        "abp-users",
                                        "soft_delete",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        OrgUnitEntityIdText,
                                        "abp-org-units",
                                        "purge",
                                        Affected: 1,
                                        Held: 0,
                                        Blocked: 1,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                    new ExpectedEntitySummary(
                                        AuditLogEntityIdText,
                                        "abp-audit-logs",
                                        "purge",
                                        Affected: 0,
                                        Held: 0,
                                        Blocked: 0,
                                        Deferred: 0,
                                        NullAnchor: 0
                                    ),
                                ]
                            ),
                            cancellationToken
                        ),
                        "Self-referencing org-unit sweep ledger"
                    );
                }
            );
        }
        finally
        {
            if (services is not null)
            {
                await services.DisposeAsync();
            }
        }
    }

    private static ServiceProvider BuildServices(
        string connectionString,
        IRetentionRuleProvider ruleProvider,
        Guid? currentTenantId
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_sweepAt));
        services.AddSingleton(ruleProvider);
        services.AddSingleton(new AmbientTenantAccessor(currentTenantId));
        services.AddDbContext<AbpStyleDbContext>(options => options.UseNpgsql(connectionString));
        services.AddCohort<AbpStyleDbContext>(options =>
            options
                .MultiTenant("TenantId")
                .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletionTime", ctx =>
                    [
                        new ColumnAssignment.Increment("EntityVersion"),
                        new ColumnAssignment.Set("LastModificationTime", ctx.Now),
                    ]
                )
        );
        return services.BuildServiceProvider();
    }

    private static Dictionary<string, object?> Key(string column, object? value) =>
        new(StringComparer.Ordinal) { [column] = value };

    private static Dictionary<string, object?> CompositeKey(
        params (string Column, object? Value)[] parts
    )
    {
        var dict = new Dictionary<string, object?>(parts.Length, StringComparer.Ordinal);
        foreach (var (column, value) in parts)
        {
            dict[column] = value;
        }

        return dict;
    }

    private static Dictionary<string, object?> Values(
        params (string Column, object? Value)[] pairs
    ) => CompositeKey(pairs);

    private sealed class AmbientTenantAccessor(Guid? currentTenantId)
    {
        public Guid? CurrentTenantId { get; } = currentTenantId;
    }

    private sealed class MutableRuleProvider(Dictionary<string, RetentionRule> rules)
        : IRetentionRuleProvider
    {
        private readonly Dictionary<string, RetentionRule> _rules = new(
            rules,
            StringComparer.Ordinal
        );

        public void SetRule(string category, RetentionRule rule) => _rules[category] = rule;

        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        ) => Task.FromResult(_rules.TryGetValue(context.Category, out var rule) ? rule : null);
    }

    private sealed class AbpStyleDbContext(
        DbContextOptions<AbpStyleDbContext> options,
        AmbientTenantAccessor tenantAccessor
    ) : DbContext(options)
    {
        private static readonly ValueConverter<
            Dictionary<string, string>,
            string
        > _nonNullExtraPropertiesConverter = new(
            v => JsonSerializer.Serialize(v, (JsonSerializerOptions?)null),
            v =>
                JsonSerializer.Deserialize<Dictionary<string, string>>(
                    v,
                    (JsonSerializerOptions?)null
                ) ?? new Dictionary<string, string>(StringComparer.Ordinal)
        );

        private static readonly ValueConverter<
            Dictionary<string, string>?,
            string?
        > _nullableExtraPropertiesConverter = new(
            v => v == null ? null : JsonSerializer.Serialize(v, (JsonSerializerOptions?)null),
            v =>
                v == null
                    ? null
                    : JsonSerializer.Deserialize<Dictionary<string, string>>(
                        v,
                        (JsonSerializerOptions?)null
                    )
        );

        private static readonly ValueComparer<Dictionary<string, string>> _extraPropertiesComparer =
            new(
                (left, right) => DictionariesEqual(left, right),
                dict => ComputeDictionaryHash(dict),
                dict => new Dictionary<string, string>(dict, StringComparer.Ordinal)
            );

        private static readonly ValueComparer<Dictionary<
            string,
            string
        >?> _nullableExtraPropertiesComparer = new(
            (left, right) => DictionariesEqual(left, right),
            dict => dict == null ? 0 : ComputeDictionaryHash(dict),
            dict =>
                dict == null ? null : new Dictionary<string, string>(dict, StringComparer.Ordinal)
        );

        public Guid? CurrentTenantId => tenantAccessor.CurrentTenantId;

        public DbSet<AbpUser> Users => Set<AbpUser>();

        public DbSet<AbpOrganizationUnit> OrganizationUnits => Set<AbpOrganizationUnit>();

        public DbSet<AbpUserRole> UserRoles => Set<AbpUserRole>();

        public DbSet<AbpAuditLog> AuditLogs => Set<AbpAuditLog>();

        public DbSet<AbpAuditLogAction> AuditLogActions => Set<AbpAuditLogAction>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<AbpUser>(entity =>
            {
                entity.ToTable("AbpUsers", "public");
                entity.HasKey(u => u.Id);
                entity.Property(u => u.UserName).HasMaxLength(256).IsRequired();
                entity.Property(u => u.Email).HasMaxLength(256).IsRequired();
                entity.Property(u => u.ConcurrencyStamp).HasMaxLength(40).IsConcurrencyToken();
                entity
                    .Property(u => u.ExtraProperties)
                    .HasColumnType("text")
                    .HasConversion(_nonNullExtraPropertiesConverter, _extraPropertiesComparer);
                entity.HasQueryFilter(u => !u.IsDeleted && u.TenantId == CurrentTenantId);
            });

            modelBuilder.Entity<AbpOrganizationUnit>(entity =>
            {
                entity.ToTable("AbpOrganizationUnits", "public");
                entity.HasKey(o => o.Id);
                entity.Property(o => o.Code).HasMaxLength(95).IsRequired();
                entity.Property(o => o.DisplayName).HasMaxLength(128).IsRequired();
                entity.Property(o => o.ConcurrencyStamp).HasMaxLength(40).IsConcurrencyToken();
                entity
                    .Property(o => o.ExtraProperties)
                    .HasColumnType("text")
                    .HasConversion(_nonNullExtraPropertiesConverter, _extraPropertiesComparer);
                entity
                    .HasOne<AbpOrganizationUnit>()
                    .WithMany()
                    .HasForeignKey(o => o.ParentId)
                    .OnDelete(DeleteBehavior.NoAction);
                entity.HasQueryFilter(o => !o.IsDeleted && o.TenantId == CurrentTenantId);
            });

            modelBuilder.Entity<AbpUserRole>(entity =>
            {
                entity.ToTable("AbpUserRoles", "public");
                entity.HasKey(ur => new { ur.UserId, ur.RoleId });
                entity
                    .HasOne<AbpUser>()
                    .WithMany()
                    .HasForeignKey(ur => ur.UserId)
                    .OnDelete(DeleteBehavior.Cascade);
                entity.HasQueryFilter(ur => ur.TenantId == CurrentTenantId);
            });

            modelBuilder.Entity<AbpAuditLog>(entity =>
            {
                entity.ToTable("AbpAuditLogs", "public");
                entity.HasKey(l => l.Id);
                entity.Property(l => l.ApplicationName).HasMaxLength(96);
                entity.Property(l => l.ConcurrencyStamp).HasMaxLength(40).IsConcurrencyToken();
                entity
                    .Property(l => l.ExtraProperties)
                    .HasColumnType("text")
                    .HasConversion(_nonNullExtraPropertiesConverter, _extraPropertiesComparer);
                entity.HasQueryFilter(l => l.TenantId == CurrentTenantId);
            });

            modelBuilder.Entity<AbpAuditLogAction>(entity =>
            {
                entity.ToTable("AbpAuditLogActions", "public");
                entity.HasKey(a => a.Id);
                entity.Property(a => a.ServiceName).HasMaxLength(256);
                entity.Property(a => a.MethodName).HasMaxLength(128);
                entity
                    .Property(a => a.ExtraProperties)
                    .HasColumnType("text")
                    .HasConversion(
                        _nullableExtraPropertiesConverter,
                        _nullableExtraPropertiesComparer
                    );
                entity
                    .HasOne<AbpAuditLog>()
                    .WithMany()
                    .HasForeignKey(a => a.AuditLogId)
                    .OnDelete(DeleteBehavior.Cascade);
                entity.HasQueryFilter(a => a.TenantId == CurrentTenantId);
            });
        }

        private static bool DictionariesEqual(
            Dictionary<string, string>? left,
            Dictionary<string, string>? right
        )
        {
            if (ReferenceEquals(left, right))
            {
                return true;
            }

            if (left is null || right is null || left.Count != right.Count)
            {
                return false;
            }

            foreach (var (key, value) in left)
            {
                if (
                    !right.TryGetValue(key, out var other)
                    || !string.Equals(value, other, StringComparison.Ordinal)
                )
                {
                    return false;
                }
            }

            return true;
        }

        private static int ComputeDictionaryHash(Dictionary<string, string> dict)
        {
            var hash = 0;
            foreach (var (key, value) in dict)
            {
                hash ^= HashCode.Combine(
                    StringComparer.Ordinal.GetHashCode(key),
                    StringComparer.Ordinal.GetHashCode(value)
                );
            }

            return hash;
        }
    }

    [Retain("abp-users", nameof(CreationTime))]
    [RetentionEntityId(UserEntityIdText)]
    private sealed class AbpUser
    {
        public Guid Id { get; set; }

        public Guid? TenantId { get; set; }

        public string UserName { get; set; } = string.Empty;

        public string Email { get; set; } = string.Empty;

        public int EntityVersion { get; set; }

        public Dictionary<string, string> ExtraProperties { get; set; } =
            new(StringComparer.Ordinal);

        public string ConcurrencyStamp { get; set; } = string.Empty;

        public DateTimeOffset CreationTime { get; set; }

        public DateTimeOffset? LastModificationTime { get; set; }

        [RetentionSoftDelete]
        public bool IsDeleted { get; set; }

        public Guid? DeleterId { get; set; }

        [RetentionDeletedAt]
        public DateTimeOffset? DeletionTime { get; set; }
    }

    [Retain("abp-org-units", nameof(CreationTime))]
    [RetentionEntityId(OrgUnitEntityIdText)]
    private sealed class AbpOrganizationUnit
    {
        public Guid Id { get; set; }

        public Guid? TenantId { get; set; }

        public Guid? ParentId { get; set; }

        public string Code { get; set; } = string.Empty;

        public string DisplayName { get; set; } = string.Empty;

        public int EntityVersion { get; set; }

        public Dictionary<string, string> ExtraProperties { get; set; } =
            new(StringComparer.Ordinal);

        public string ConcurrencyStamp { get; set; } = string.Empty;

        public DateTimeOffset CreationTime { get; set; }

        public DateTimeOffset? LastModificationTime { get; set; }

        [RetentionSoftDelete]
        public bool IsDeleted { get; set; }

        public Guid? DeleterId { get; set; }

        [RetentionDeletedAt]
        public DateTimeOffset? DeletionTime { get; set; }
    }

    private sealed class AbpUserRole
    {
        public Guid UserId { get; set; }

        public Guid RoleId { get; set; }

        public Guid? TenantId { get; set; }
    }

    [Retain("abp-audit-logs", nameof(ExecutionTime))]
    [RetentionEntityId(AuditLogEntityIdText)]
    private sealed class AbpAuditLog
    {
        public Guid Id { get; set; }

        public Guid? TenantId { get; set; }

        public Guid? UserId { get; set; }

        public string? ApplicationName { get; set; }

        public DateTimeOffset ExecutionTime { get; set; }

        public int ExecutionDuration { get; set; }

        public Dictionary<string, string> ExtraProperties { get; set; } =
            new(StringComparer.Ordinal);

        public string ConcurrencyStamp { get; set; } = string.Empty;
    }

    private sealed class AbpAuditLogAction
    {
        public Guid Id { get; set; }

        public Guid? TenantId { get; set; }

        public Guid AuditLogId { get; set; }

        public string? ServiceName { get; set; }

        public string? MethodName { get; set; }

        public DateTimeOffset ExecutionTime { get; set; }

        public int ExecutionDuration { get; set; }

        public Dictionary<string, string>? ExtraProperties { get; set; }
    }
}
