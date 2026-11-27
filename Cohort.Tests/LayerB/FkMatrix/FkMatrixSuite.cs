using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Cohort.Tests.LayerB.FkMatrix;

public sealed class FkMatrixSuite : ILayerBSuite
{
    private const string ScopeValue = "scope-a";
    private const string OriginalPii = "alice@example.test";
    private const string RedactedPii = "[redacted]";

    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset _dueAnchor = _sweepAt.AddDays(-11);
    private static readonly DateTimeOffset _notDueAnchor = _sweepAt.AddDays(-9);

    private const string PurgeParentEntityIdText = "51000000-0000-0000-0000-000000000001";
    private const string AnonymiseParentEntityIdText = "51000000-0000-0000-0000-000000000002";
    private const string SoftDeleteParentEntityIdText = "51000000-0000-0000-0000-000000000003";
    private const string PurgeChildEntityIdText = "51000000-0000-0000-0000-000000000011";
    private const string AnonymiseChildEntityIdText = "51000000-0000-0000-0000-000000000012";
    private const string SoftDeleteChildEntityIdText = "51000000-0000-0000-0000-000000000013";

    private static readonly Guid _purgeParentEntityId = Guid.Parse(PurgeParentEntityIdText);
    private static readonly Guid _anonymiseParentEntityId = Guid.Parse(AnonymiseParentEntityIdText);
    private static readonly Guid _softDeleteParentEntityId = Guid.Parse(
        SoftDeleteParentEntityIdText
    );
    private static readonly Guid _purgeChildEntityId = Guid.Parse(PurgeChildEntityIdText);
    private static readonly Guid _anonymiseChildEntityId = Guid.Parse(AnonymiseChildEntityIdText);
    private static readonly Guid _softDeleteChildEntityId = Guid.Parse(SoftDeleteChildEntityIdText);

    public string SuiteName => "FkMatrix";

    public async Task<LayerBSuiteResult> RunAsync(
        PostgresContainerFixture postgres,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var enumeration = FkMatrixExpectedOutcome.EnumerateCells();
        var results = new List<LayerBCaseResult>(enumeration.Cells.Count);

        await using var database = await postgres.CreateDatabaseAsync(
            cancellationToken: cancellationToken
        );

        await TestSqlHelpers.ExecuteSqlAsync(
            database.MigratorConnectionString,
            LayerBCohortTables.BuildCreateTablesAndGrantsSql("public"),
            cancellationToken
        );

        var runContext = new FkMatrixRunContext(
            postgres,
            database,
            new TablePostStateJudge(database.AdminConnectionString),
            new HoldAndSqlStateJudge(database.AdminConnectionString),
            new LedgerJudge(database.AdminConnectionString),
            new DatabaseHoldGuardState()
        );

        for (var index = 0; index < enumeration.Cells.Count; index++)
        {
            var cell = enumeration.Cells[index];
            var schemaName = string.Format(CultureInfo.InvariantCulture, "fk_cell_{0}", index + 1);

            var caseResult = await DispatchParentAsync(
                cell,
                schemaName,
                runContext,
                cancellationToken
            );
            results.Add(caseResult);
        }

        var excludedCombinations = enumeration
            .Exclusions.Select(e => $"{e.Key}: {e.Reason}")
            .ToList();

        return new LayerBSuiteResult(SuiteName, results, excludedCombinations);
    }

    private static Task<LayerBCaseResult> DispatchParentAsync(
        FkMatrixCell cell,
        string schemaName,
        FkMatrixRunContext runContext,
        CancellationToken cancellationToken
    ) =>
        cell.ParentRole switch
        {
            FkNodeRole.Unmarked => DispatchChildAsync<UnmarkedParent>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.Exempt => DispatchChildAsync<ExemptParent>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.RetainedPurge => DispatchChildAsync<PurgeParent>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.RetainedAnonymise => DispatchChildAsync<AnonymiseParent>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.RetainedSoftDelete => DispatchChildAsync<SoftDeleteParent>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(cell), cell.ParentRole, null),
        };

    private static Task<LayerBCaseResult> DispatchChildAsync<TParent>(
        FkMatrixCell cell,
        string schemaName,
        FkMatrixRunContext runContext,
        CancellationToken cancellationToken
    )
        where TParent : class, IFkParentEntity =>
        cell.ChildRole switch
        {
            FkNodeRole.Unmarked => RunTypedCellAsync<TParent, UnmarkedChild>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.Exempt => RunTypedCellAsync<TParent, ExemptChild>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.RetainedPurge => RunTypedCellAsync<TParent, PurgeChild>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.RetainedAnonymise => RunTypedCellAsync<TParent, AnonymiseChild>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            FkNodeRole.RetainedSoftDelete => RunTypedCellAsync<TParent, SoftDeleteChild>(
                cell,
                schemaName,
                runContext,
                cancellationToken
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(cell), cell.ChildRole, null),
        };

    private static async Task<LayerBCaseResult> RunTypedCellAsync<TParent, TChild>(
        FkMatrixCell cell,
        string schemaName,
        FkMatrixRunContext runContext,
        CancellationToken cancellationToken
    )
        where TParent : class, IFkParentEntity
        where TChild : class, IFkChildEntity
    {
        ServiceProvider? provider = null;
        AsyncServiceScope? scope = null;

        try
        {
            return await LayerBExecutionHelper.RunCaseAsync(
                cell.CaseId,
                setupAsync: async () =>
                {
                    await TestSqlHelpers.ExecuteSqlAsync(
                        runContext.Database.AdminConnectionString,
                        "DELETE FROM public.retention_holds;",
                        cancellationToken
                    );

                    await CreateCellSchemaAndSeedAsync(
                        runContext.Database.MigratorConnectionString,
                        runContext.HoldGuardState,
                        schemaName,
                        cell,
                        cancellationToken
                    );

                    await runContext.Postgres.GrantSchemaPrivilegesAsync(
                        runContext.Database.DatabaseName,
                        schemaName,
                        cancellationToken
                    );

                    var services = new ServiceCollection();
                    services.AddSingleton(new FkCellDescriptor(schemaName, cell.FkAction));
                    services.AddDbContext<FkCellSeedDbContext<TParent, TChild>>(options =>
                        options
                            .UseNpgsql(runContext.Database.TenantRoleConnectionString)
                            .ReplaceService<IModelCacheKeyFactory, FkCellModelCacheKeyFactory>()
                    );
                    services.AddDbContext<FkCellDbContext<TParent, TChild>>(options =>
                        options
                            .UseNpgsql(runContext.Database.TenantRoleConnectionString)
                            .ReplaceService<IModelCacheKeyFactory, FkCellModelCacheKeyFactory>()
                    );
                    services.AddCohort<FkCellDbContext<TParent, TChild>>(options =>
                        options
                            .SingleTenant()
                            .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt")
                            .Anonymise("AnonymisedAt")
                    );
                    services.AddSingleton<IRetentionRuleProvider>(BuildRuleProvider(cell));
                    services.AddSingleton<TimeProvider>(new FakeTimeProvider(_sweepAt));

                    provider = services.BuildServiceProvider();
                    scope = provider.CreateAsyncScope();

                    var seedDbContext = scope.Value.ServiceProvider.GetRequiredService<
                        FkCellSeedDbContext<TParent, TChild>
                    >();
                    // Force host EF Core model compilation inside setupAsync so any mapping defect
                    // fails immediately without tripping Phase 0's ConfigureCohortTables stub.
                    _ = seedDbContext.Model;

                    return scope.Value.ServiceProvider;
                },
                actAndJudgeAsync: async serviceProvider =>
                {
                    var expected = FkMatrixExpectedOutcome.Compute(
                        cell.ChildRole,
                        cell.FkAction,
                        cell.ParentRole,
                        cell.ChildState,
                        cell.Trigger
                    );

                    if (cell.Trigger == FkTriggerAction.CohortSweep)
                    {
                        await ExecuteCohortSweepCellAsync<TParent, TChild>(
                            serviceProvider,
                            cell,
                            schemaName,
                            expected,
                            runContext,
                            cancellationToken
                        );
                    }
                    else
                    {
                        await ExecuteHostDeleteCellAsync<TParent, TChild>(
                            serviceProvider,
                            cell,
                            schemaName,
                            expected,
                            runContext,
                            cancellationToken
                        );
                    }
                }
            );
        }
        finally
        {
            if (scope is { } createdScope)
            {
                await createdScope.DisposeAsync();
            }

            if (provider is not null)
            {
                await provider.DisposeAsync();
            }
        }
    }

    private static async Task ExecuteCohortSweepCellAsync<TParent, TChild>(
        IServiceProvider serviceProvider,
        FkMatrixCell cell,
        string schemaName,
        FkExpectedOutcome expected,
        FkMatrixRunContext runContext,
        CancellationToken cancellationToken
    )
    {
        if (cell.ChildState == FkChildState.Held)
        {
            var holds = serviceProvider.GetRequiredService<IRetentionHolds>();
            var childEntityId = GetRetainedEntityId(cell.ChildRole, isParent: false);
            var holdOutcome = await holds.PlaceAsync(
                new PlaceHoldRequest(
                    Guid.NewGuid(),
                    RetainedRow.ForKey(childEntityId, null, 1),
                    "fk-matrix legal hold"
                ),
                cancellationToken
            );

            if (holdOutcome != PlaceHoldOutcome.Placed)
            {
                throw new InvalidOperationException(
                    $"Expected PlaceHoldOutcome.Placed for '{cell.CaseId}', got {holdOutcome}."
                );
            }
        }

        var sweep = serviceProvider.GetRequiredService<IRetentionSweep>();
        var sweepResult = await sweep.ExecuteAsync(
            RetentionSweepRequest.Untenanted(_sweepAt),
            cancellationToken
        );

        if (sweepResult.EntityFailures.Count > 0)
        {
            throw new InvalidOperationException(
                $"Sweep for '{cell.CaseId}' reported EntityFailures: {string.Join("; ", sweepResult.EntityFailures)}"
            );
        }

        var parentCount = sweepResult.Counts.FirstOrDefault(c => c.EntityType == typeof(TParent));
        var expectedParentBlocked = expected.ExpectParentBlocked ? 1L : 0L;
        var expectedParentAffected = expected.ExpectParentBlocked ? 0L : 1L;
        if (
            parentCount is null
            || parentCount.BlockedCount != expectedParentBlocked
            || parentCount.Affected != expectedParentAffected
        )
        {
            throw new InvalidOperationException(
                $"Sweep for '{cell.CaseId}' expected parent Affected={expectedParentAffected}, BlockedCount={expectedParentBlocked}, got Affected={parentCount?.Affected.ToString(CultureInfo.InvariantCulture) ?? "missing"}, BlockedCount={parentCount?.BlockedCount.ToString(CultureInfo.InvariantCulture) ?? "missing"}."
            );
        }

        var summaries = new List<ExpectedEntitySummary>
        {
            new(
                GetRetainedEntityId(cell.ParentRole, isParent: true).ToString(),
                GetRetainedCategory(cell.ParentRole, isParent: true),
                GetStrategyName(cell.ParentRole),
                Affected: expectedParentAffected,
                Blocked: expectedParentBlocked,
                ExpectedRecordKeys: expectedParentAffected == 1 ? ["1"] : []
            ),
        };

        if (FkMatrixExpectedOutcome.IsRetained(cell.ChildRole))
        {
            var childCount = sweepResult.Counts.FirstOrDefault(c => c.EntityType == typeof(TChild));
            var expectedChildAffected = cell.ChildState == FkChildState.Due ? 1L : 0L;
            var expectedChildHeld = cell.ChildState == FkChildState.Held ? 1L : 0L;
            if (
                childCount is null
                || childCount.Affected != expectedChildAffected
                || childCount.HeldCount != expectedChildHeld
            )
            {
                throw new InvalidOperationException(
                    $"Sweep for '{cell.CaseId}' expected child Affected={expectedChildAffected}, HeldCount={expectedChildHeld}, got Affected={childCount?.Affected.ToString(CultureInfo.InvariantCulture) ?? "missing"}, HeldCount={childCount?.HeldCount.ToString(CultureInfo.InvariantCulture) ?? "missing"}."
                );
            }

            summaries.Add(
                new ExpectedEntitySummary(
                    GetRetainedEntityId(cell.ChildRole, isParent: false).ToString(),
                    GetRetainedCategory(cell.ChildRole, isParent: false),
                    GetStrategyName(cell.ChildRole),
                    Affected: expectedChildAffected,
                    Held: expectedChildHeld,
                    ExpectedRecordKeys: expectedChildAffected == 1 ? ["1"] : []
                )
            );
        }

        await VerifyTablePostStatesAsync(
            runContext.TableJudge,
            schemaName,
            cell.CaseId,
            [BuildRowExpectation(1, expected.ParentPostState, isChild: false)],
            [BuildRowExpectation(1, expected.ChildPostState, isChild: true)],
            cancellationToken
        );

        var ledgerJudgement = await runContext.LedgerJudge.VerifyRunAsync(
            "public",
            new ExpectedRetentionRun(
                sweepResult.SweepId,
                TenantId: null,
                RunKind: "sweep",
                Status: "completed",
                RequireCompletedAt: true,
                EntitySummaries: summaries
            ),
            cancellationToken
        );
        LayerBExecutionHelper.EnsureJudgeMatch(ledgerJudgement, $"{cell.CaseId} sweep ledger");
    }

    private static async Task ExecuteHostDeleteCellAsync<TParent, TChild>(
        IServiceProvider serviceProvider,
        FkMatrixCell cell,
        string schemaName,
        FkExpectedOutcome expected,
        FkMatrixRunContext runContext,
        CancellationToken cancellationToken
    )
        where TParent : class, IFkParentEntity
        where TChild : class, IFkChildEntity
    {
        var parentIsRetained = FkMatrixExpectedOutcome.IsRetained(cell.ParentRole);
        int[] rowIds = parentIsRetained ? [1, 2] : [1];

        if (cell.ChildState == FkChildState.Held)
        {
            var holds = serviceProvider.GetRequiredService<IRetentionHolds>();
            var childEntityId = GetRetainedEntityId(cell.ChildRole, isParent: false);
            foreach (var rowId in rowIds)
            {
                var holdOutcome = await holds.PlaceAsync(
                    new PlaceHoldRequest(
                        Guid.NewGuid(),
                        RetainedRow.ForKey(childEntityId, null, rowId),
                        "fk-matrix host-delete hold"
                    ),
                    cancellationToken
                );

                if (holdOutcome != PlaceHoldOutcome.Placed)
                {
                    throw new InvalidOperationException(
                        $"Expected PlaceHoldOutcome.Placed for '{cell.CaseId}' row {rowId}, got {holdOutcome}."
                    );
                }
            }
        }

        // Row 1 exercises direct SQL DELETE against the parent for all five parent roles.
        var directDeleteSql = $"DELETE FROM {schemaName}.parents WHERE id = 1;";
        if (expected.ExpectCh001)
        {
            var ch001Result = await runContext.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
                runContext.Database.TenantRoleConnectionString,
                directDeleteSql,
                schemaName,
                "parents",
                Key(1),
                HoldGuard.SqlState,
                cancellationToken
            );
            LayerBExecutionHelper.EnsureJudgeMatch(ch001Result, $"{cell.CaseId} direct SQL CH001");
        }
        else if (expected.ExpectParentBlocked)
        {
            var fkViolationResult =
                await runContext.HoldJudge.AssertStatementBlockedWithSqlStateAsync(
                    runContext.Database.TenantRoleConnectionString,
                    directDeleteSql,
                    schemaName,
                    "parents",
                    Key(1),
                    "23503",
                    cancellationToken
                );
            LayerBExecutionHelper.EnsureJudgeMatch(
                fkViolationResult,
                $"{cell.CaseId} direct SQL FK block"
            );
        }
        else
        {
            var successResult = await runContext.HoldJudge.AssertStatementSucceedsAsync(
                runContext.Database.TenantRoleConnectionString,
                directDeleteSql,
                cancellationToken
            );
            LayerBExecutionHelper.EnsureJudgeMatch(
                successResult,
                $"{cell.CaseId} direct SQL delete"
            );
        }

        // Row 2 exercises IHostDeleteGuard.ExecuteAsync when ParentRole is retained; unmarked
        // and exempt parents have no [RetentionEntityId] so the guard call is omitted.
        if (parentIsRetained)
        {
            var guard = serviceProvider.GetRequiredService<IHostDeleteGuard>();
            var parentEntityId = GetRetainedEntityId(cell.ParentRole, isParent: true);
            var deleteActionRuns = 0;
            var fkBlockedInGuardAction = false;

            var outcome = await guard.ExecuteAsync(
                [RetainedRow.ForKey(parentEntityId, null, 2)],
                async ct =>
                {
                    deleteActionRuns++;
                    var dbContext = serviceProvider.GetRequiredService<
                        FkCellDbContext<TParent, TChild>
                    >();
                    if (expected.ExpectParentBlocked)
                    {
                        await TestSqlHelpers.ExecuteSqlAsync(
                            dbContext,
                            "SAVEPOINT fk_matrix_check;",
                            ct
                        );
                        try
                        {
                            await TestSqlHelpers.ExecuteSqlAsync(
                                dbContext,
                                $"DELETE FROM {schemaName}.parents WHERE id = 2;",
                                ct
                            );
                            await TestSqlHelpers.ExecuteSqlAsync(
                                dbContext,
                                "RELEASE SAVEPOINT fk_matrix_check;",
                                ct
                            );
                        }
                        catch (PostgresException ex) when (ex.SqlState == "23503")
                        {
                            fkBlockedInGuardAction = true;
                            await TestSqlHelpers.ExecuteSqlAsync(
                                dbContext,
                                "ROLLBACK TO SAVEPOINT fk_matrix_check; RELEASE SAVEPOINT fk_matrix_check;",
                                ct
                            );
                        }
                    }
                    else
                    {
                        await TestSqlHelpers.ExecuteSqlAsync(
                            dbContext,
                            $"DELETE FROM {schemaName}.parents WHERE id = 2;",
                            ct
                        );
                    }
                },
                cancellationToken: cancellationToken
            );

            var expectedOutcome = expected.ExpectHostDeleteProtected
                ? HostDeleteOutcome.Protected
                : HostDeleteOutcome.Executed;

            if (outcome != expectedOutcome)
            {
                throw new InvalidOperationException(
                    $"Expected IHostDeleteGuard outcome {expectedOutcome} for '{cell.CaseId}', got {outcome}."
                );
            }

            var expectedRuns = expected.ExpectHostDeleteProtected ? 0 : 1;
            if (deleteActionRuns != expectedRuns)
            {
                throw new InvalidOperationException(
                    $"Expected delete action to run {expectedRuns} time(s) for '{cell.CaseId}', ran {deleteActionRuns}."
                );
            }

            if (expected.ExpectParentBlocked && !fkBlockedInGuardAction)
            {
                throw new InvalidOperationException(
                    $"Expected PostgreSQL 23503 FK block inside IHostDeleteGuard action for '{cell.CaseId}'."
                );
            }
        }

        var parentExpectations = new List<RowExpectation>
        {
            BuildRowExpectation(1, expected.ParentPostState, isChild: false),
        };
        var childExpectations = new List<RowExpectation>
        {
            BuildRowExpectation(1, expected.ChildPostState, isChild: true),
        };

        if (parentIsRetained)
        {
            var row2ParentState = expected.ExpectHostDeleteProtected
                ? FkRowPostState.Survives
                : expected.ParentPostState;
            var row2ChildState = expected.ExpectHostDeleteProtected
                ? FkRowPostState.Survives
                : expected.ChildPostState;

            parentExpectations.Add(BuildRowExpectation(2, row2ParentState, isChild: false));
            childExpectations.Add(BuildRowExpectation(2, row2ChildState, isChild: true));
        }

        await VerifyTablePostStatesAsync(
            runContext.TableJudge,
            schemaName,
            cell.CaseId,
            parentExpectations,
            childExpectations,
            cancellationToken
        );
    }

    private static async Task InstallHoldGuardTriggersAsync(
        NpgsqlConnection connection,
        DatabaseHoldGuardState holdGuardState,
        string schemaName,
        FkMatrixCell cell,
        CancellationToken cancellationToken
    )
    {
        if (!holdGuardState.IsInstalled)
        {
            var functionBuilder = new MigrationBuilder(
                CohortMigrationTestHelper.NpgsqlProviderName
            );
            functionBuilder.CreateCohortHoldGuard("public");
            await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
                connection,
                functionBuilder.Operations,
                cancellationToken
            );
            holdGuardState.IsInstalled = true;
        }

        var migrationBuilder = new MigrationBuilder(CohortMigrationTestHelper.NpgsqlProviderName);
        if (FkMatrixExpectedOutcome.IsRetained(cell.ChildRole))
        {
            migrationBuilder.GuardHeldRows(
                "children",
                GetRetainedEntityId(cell.ChildRole, isParent: false),
                schema: schemaName
            );
        }

        if (FkMatrixExpectedOutcome.IsRetained(cell.ParentRole))
        {
            migrationBuilder.GuardHeldRows(
                "parents",
                GetRetainedEntityId(cell.ParentRole, isParent: true),
                schema: schemaName
            );
        }

        if (migrationBuilder.Operations.Count > 0)
        {
            await CohortMigrationTestHelper.ApplyMigrationOperationsAsync(
                connection,
                migrationBuilder.Operations,
                cancellationToken
            );
        }
    }

    private static async Task CreateCellSchemaAndSeedAsync(
        string migratorConnectionString,
        DatabaseHoldGuardState holdGuardState,
        string schemaName,
        FkMatrixCell cell,
        CancellationToken cancellationToken
    )
    {
        var parentIdColumnDdl = cell.FkAction
            is FkDeleteAction.SetNull
                or FkDeleteAction.SetNullCols
            ? "parent_id integer NULL"
            : "parent_id integer NOT NULL";

        var fkConstraintDdl = cell.FkAction switch
        {
            FkDeleteAction.Cascade =>
                $"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES {schemaName}.parents (id) ON DELETE CASCADE",
            FkDeleteAction.Restrict =>
                $"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES {schemaName}.parents (id) ON DELETE RESTRICT",
            FkDeleteAction.NoAction =>
                $"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES {schemaName}.parents (id) ON DELETE NO ACTION",
            FkDeleteAction.SetNull =>
                $"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES {schemaName}.parents (id) ON DELETE SET NULL",
            FkDeleteAction.SetNullCols =>
                $"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id, parent_scope) REFERENCES {schemaName}.parents (id, scope) ON DELETE SET NULL (parent_id)",
            _ => throw new ArgumentOutOfRangeException(nameof(cell), cell.FkAction, null),
        };

        var ddl = $"""
            CREATE SCHEMA {schemaName};

            CREATE TABLE {schemaName}.parents (
                id integer PRIMARY KEY,
                scope text NOT NULL,
                anchor timestamptz NOT NULL,
                pii_text text NULL,
                anonymised_at timestamptz NULL,
                is_deleted boolean NOT NULL DEFAULT false,
                deleted_at timestamptz NULL,
                CONSTRAINT uq_parents_id_scope UNIQUE (id, scope)
            );

            CREATE TABLE {schemaName}.children (
                id integer PRIMARY KEY,
                {parentIdColumnDdl},
                parent_scope text NOT NULL,
                anchor timestamptz NOT NULL,
                pii_text text NULL,
                anonymised_at timestamptz NULL,
                is_deleted boolean NOT NULL DEFAULT false,
                deleted_at timestamptz NULL,
                {fkConstraintDdl}
            );
            """;

        await TestSqlHelpers.ExecuteSqlAsync(migratorConnectionString, ddl, cancellationToken);

        var parentAnchor = cell.Trigger == FkTriggerAction.CohortSweep ? _dueAnchor : _notDueAnchor;
        var childAnchor = cell.ChildState is FkChildState.Due or FkChildState.Held
            ? _dueAnchor
            : _notDueAnchor;

        var seedRowCount =
            cell.Trigger == FkTriggerAction.HostDelete
            && FkMatrixExpectedOutcome.IsRetained(cell.ParentRole)
                ? 2
                : 1;

        await using var connection = new NpgsqlConnection(migratorConnectionString);
        await connection.OpenAsync(cancellationToken);

        await InstallHoldGuardTriggersAsync(
            connection,
            holdGuardState,
            schemaName,
            cell,
            cancellationToken
        );

        for (var id = 1; id <= seedRowCount; id++)
        {
            await using var insertParent = new NpgsqlCommand(
                $"""
                INSERT INTO {schemaName}.parents (id, scope, anchor, pii_text, anonymised_at, is_deleted, deleted_at)
                VALUES (@id, @scope, @anchor, @pii, NULL, false, NULL);
                """,
                connection
            );
            insertParent.Parameters.AddWithValue("id", id);
            insertParent.Parameters.AddWithValue("scope", ScopeValue);
            insertParent.Parameters.AddWithValue("anchor", parentAnchor);
            insertParent.Parameters.AddWithValue("pii", OriginalPii);
            await insertParent.ExecuteNonQueryAsync(cancellationToken);

            await using var insertChild = new NpgsqlCommand(
                $"""
                INSERT INTO {schemaName}.children (id, parent_id, parent_scope, anchor, pii_text, anonymised_at, is_deleted, deleted_at)
                VALUES (@id, @parentId, @scope, @anchor, @pii, NULL, false, NULL);
                """,
                connection
            );
            insertChild.Parameters.AddWithValue("id", id);
            insertChild.Parameters.AddWithValue("parentId", id);
            insertChild.Parameters.AddWithValue("scope", ScopeValue);
            insertChild.Parameters.AddWithValue("anchor", childAnchor);
            insertChild.Parameters.AddWithValue("pii", OriginalPii);
            await insertChild.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private static async Task VerifyTablePostStatesAsync(
        TablePostStateJudge tableJudge,
        string schemaName,
        string caseId,
        IReadOnlyList<RowExpectation> parentExpectations,
        IReadOnlyList<RowExpectation> childExpectations,
        CancellationToken cancellationToken
    )
    {
        var parentJudgement = await tableJudge.VerifyAsync(
            schemaName,
            "parents",
            parentExpectations,
            strictRowCount: true,
            cancellationToken
        );
        LayerBExecutionHelper.EnsureJudgeMatch(parentJudgement, $"{caseId} parents post-state");

        var childJudgement = await tableJudge.VerifyAsync(
            schemaName,
            "children",
            childExpectations,
            strictRowCount: true,
            cancellationToken
        );
        LayerBExecutionHelper.EnsureJudgeMatch(childJudgement, $"{caseId} children post-state");
    }

    private static RowExpectation BuildRowExpectation(
        int rowId,
        FkRowPostState postState,
        bool isChild
    ) =>
        postState switch
        {
            FkRowPostState.Survives => RowExpectation.Present(
                Key(rowId),
                isChild
                    ? new Dictionary<string, object?>
                    {
                        ["parent_id"] = rowId,
                        ["parent_scope"] = ScopeValue,
                        ["pii_text"] = OriginalPii,
                        ["anonymised_at"] = null,
                        ["is_deleted"] = false,
                        ["deleted_at"] = null,
                    }
                    : new Dictionary<string, object?>
                    {
                        ["pii_text"] = OriginalPii,
                        ["anonymised_at"] = null,
                        ["is_deleted"] = false,
                        ["deleted_at"] = null,
                    }
            ),
            FkRowPostState.Purged => RowExpectation.Purged(Key(rowId)),
            FkRowPostState.Anonymised => RowExpectation.Anonymised(
                Key(rowId),
                new Dictionary<string, object?> { ["pii_text"] = RedactedPii },
                "anonymised_at"
            ),
            FkRowPostState.SoftDeleted => RowExpectation.SoftDeleted(
                Key(rowId),
                "is_deleted",
                "deleted_at"
            ),
            FkRowPostState.FkNulled => RowExpectation.Present(
                Key(rowId),
                new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["pii_text"] = OriginalPii,
                    ["anonymised_at"] = null,
                    ["is_deleted"] = false,
                    ["deleted_at"] = null,
                }
            ),
            FkRowPostState.FkSubsetNulled => RowExpectation.Present(
                Key(rowId),
                new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["parent_scope"] = ScopeValue,
                    ["pii_text"] = OriginalPii,
                    ["anonymised_at"] = null,
                    ["is_deleted"] = false,
                    ["deleted_at"] = null,
                }
            ),
            FkRowPostState.AnonymisedAndFkNulled => RowExpectation.Anonymised(
                Key(rowId),
                new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["pii_text"] = RedactedPii,
                    ["is_deleted"] = false,
                    ["deleted_at"] = null,
                },
                "anonymised_at"
            ),
            FkRowPostState.AnonymisedAndFkSubsetNulled => RowExpectation.Anonymised(
                Key(rowId),
                new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["parent_scope"] = ScopeValue,
                    ["pii_text"] = RedactedPii,
                    ["is_deleted"] = false,
                    ["deleted_at"] = null,
                },
                "anonymised_at"
            ),
            FkRowPostState.SoftDeletedAndFkNulled => RowExpectation.SoftDeleted(
                Key(rowId),
                "is_deleted",
                "deleted_at",
                expectedColumnValues: new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["pii_text"] = OriginalPii,
                    ["anonymised_at"] = null,
                }
            ),
            FkRowPostState.SoftDeletedAndFkSubsetNulled => RowExpectation.SoftDeleted(
                Key(rowId),
                "is_deleted",
                "deleted_at",
                expectedColumnValues: new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["parent_scope"] = ScopeValue,
                    ["pii_text"] = OriginalPii,
                    ["anonymised_at"] = null,
                }
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(postState), postState, null),
        };

    private static Dictionary<string, object?> Key(int id) => new() { ["id"] = id };

    private static StaticRuleProvider BuildRuleProvider(FkMatrixCell cell)
    {
        var period = RetentionPeriod.FromDays(10);
        RetentionPeriod? childLegalMin =
            cell.ChildState == FkChildState.LegalMin ? RetentionPeriod.FromYears(1) : null;

        return new StaticRuleProvider(
            ("fk-parent-purge", new RetentionRule(period, RetentionStrategy.Purge)),
            ("fk-parent-anonymise", new RetentionRule(period, RetentionStrategy.Anonymise)),
            ("fk-parent-soft-delete", new RetentionRule(period, RetentionStrategy.SoftDelete)),
            ("fk-child-purge", new RetentionRule(period, RetentionStrategy.Purge, childLegalMin)),
            (
                "fk-child-anonymise",
                new RetentionRule(period, RetentionStrategy.Anonymise, childLegalMin)
            ),
            (
                "fk-child-soft-delete",
                new RetentionRule(period, RetentionStrategy.SoftDelete, childLegalMin)
            )
        );
    }

    private static Guid GetRetainedEntityId(FkNodeRole role, bool isParent) =>
        (role, isParent) switch
        {
            (FkNodeRole.RetainedPurge, true) => _purgeParentEntityId,
            (FkNodeRole.RetainedAnonymise, true) => _anonymiseParentEntityId,
            (FkNodeRole.RetainedSoftDelete, true) => _softDeleteParentEntityId,
            (FkNodeRole.RetainedPurge, false) => _purgeChildEntityId,
            (FkNodeRole.RetainedAnonymise, false) => _anonymiseChildEntityId,
            (FkNodeRole.RetainedSoftDelete, false) => _softDeleteChildEntityId,
            _ => throw new ArgumentOutOfRangeException(
                nameof(role),
                role,
                "Only retained roles have a RetentionEntityId."
            ),
        };

    private static string GetRetainedCategory(FkNodeRole role, bool isParent) =>
        (role, isParent) switch
        {
            (FkNodeRole.RetainedPurge, true) => "fk-parent-purge",
            (FkNodeRole.RetainedAnonymise, true) => "fk-parent-anonymise",
            (FkNodeRole.RetainedSoftDelete, true) => "fk-parent-soft-delete",
            (FkNodeRole.RetainedPurge, false) => "fk-child-purge",
            (FkNodeRole.RetainedAnonymise, false) => "fk-child-anonymise",
            (FkNodeRole.RetainedSoftDelete, false) => "fk-child-soft-delete",
            _ => throw new ArgumentOutOfRangeException(
                nameof(role),
                role,
                "Only retained roles have a retention category."
            ),
        };

    private static string GetStrategyName(FkNodeRole role) =>
        role switch
        {
            FkNodeRole.RetainedPurge => "purge",
            FkNodeRole.RetainedAnonymise => "anonymise",
            FkNodeRole.RetainedSoftDelete => "soft_delete",
            _ => throw new ArgumentOutOfRangeException(
                nameof(role),
                role,
                "Only retained roles have a retention strategy."
            ),
        };

    // --- Role-specific flat entity CLR types. ---

    private interface IFkParentEntity
    {
        public int Id { get; set; }
        public string Scope { get; set; }
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    private sealed class UnmarkedParent : IFkParentEntity
    {
        public int Id { get; set; }
        public string Scope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [ExemptFromRetention("fk-matrix-exempt-parent")]
    private sealed class ExemptParent : IFkParentEntity
    {
        public int Id { get; set; }
        public string Scope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId(PurgeParentEntityIdText)]
    [Retain("fk-parent-purge", "Anchor")]
    private sealed class PurgeParent : IFkParentEntity
    {
        public int Id { get; set; }
        public string Scope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId(AnonymiseParentEntityIdText)]
    [Retain("fk-parent-anonymise", "Anchor")]
    private sealed class AnonymiseParent : IFkParentEntity
    {
        public int Id { get; set; }
        public string Scope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, RedactedPii)]
        public string? PiiText { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }

        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId(SoftDeleteParentEntityIdText)]
    [Retain("fk-parent-soft-delete", "Anchor")]
    private sealed class SoftDeleteParent : IFkParentEntity
    {
        public int Id { get; set; }
        public string Scope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    private interface IFkChildEntity
    {
        public int Id { get; set; }
        public int? ParentId { get; set; }
        public string? ParentScope { get; set; }
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    private sealed class UnmarkedChild : IFkChildEntity
    {
        public int Id { get; set; }
        public int? ParentId { get; set; }
        public string? ParentScope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [ExemptFromRetention("fk-matrix-exempt-child")]
    private sealed class ExemptChild : IFkChildEntity
    {
        public int Id { get; set; }
        public int? ParentId { get; set; }
        public string? ParentScope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId(PurgeChildEntityIdText)]
    [Retain("fk-child-purge", "Anchor")]
    private sealed class PurgeChild : IFkChildEntity
    {
        public int Id { get; set; }
        public int? ParentId { get; set; }
        public string? ParentScope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }
        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId(AnonymiseChildEntityIdText)]
    [Retain("fk-child-anonymise", "Anchor")]
    private sealed class AnonymiseChild : IFkChildEntity
    {
        public int Id { get; set; }
        public int? ParentId { get; set; }
        public string? ParentScope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, RedactedPii)]
        public string? PiiText { get; set; }

        [RetentionAnonymisedAt]
        public DateTimeOffset? AnonymisedAt { get; set; }

        public bool IsDeleted { get; set; }
        public DateTimeOffset? DeletedAt { get; set; }
    }

    [RetentionEntityId(SoftDeleteChildEntityIdText)]
    [Retain("fk-child-soft-delete", "Anchor")]
    private sealed class SoftDeleteChild : IFkChildEntity
    {
        public int Id { get; set; }
        public int? ParentId { get; set; }
        public string? ParentScope { get; set; } = ScopeValue;
        public DateTimeOffset Anchor { get; set; }
        public string? PiiText { get; set; }
        public DateTimeOffset? AnonymisedAt { get; set; }

        public bool IsDeleted { get; set; }

        public DateTimeOffset? DeletedAt { get; set; }
    }

    private sealed record FkMatrixRunContext(
        PostgresContainerFixture Postgres,
        TestPostgresDatabase Database,
        TablePostStateJudge TableJudge,
        HoldAndSqlStateJudge HoldJudge,
        LedgerJudge LedgerJudge,
        DatabaseHoldGuardState HoldGuardState
    );

    private sealed class DatabaseHoldGuardState
    {
        public bool IsInstalled { get; set; }
    }

    private sealed record FkCellDescriptor(string SchemaName, FkDeleteAction FkAction);

    private interface IFkCellDbContext
    {
        public FkCellDescriptor Descriptor { get; }
    }

    private static void ConfigureHostModel<TParent, TChild>(
        ModelBuilder modelBuilder,
        FkCellDescriptor descriptor
    )
        where TParent : class, IFkParentEntity
        where TChild : class, IFkChildEntity
    {
        var schema = descriptor.SchemaName;

        modelBuilder.Entity<TParent>(entity =>
        {
            entity.ToTable("parents", schema);
            entity.HasKey(nameof(IFkParentEntity.Id));
            entity.Property(nameof(IFkParentEntity.Id)).HasColumnName("id");
            entity.Property(nameof(IFkParentEntity.Scope)).HasColumnName("scope").IsRequired();
            entity.Property(nameof(IFkParentEntity.Anchor)).HasColumnName("anchor");
            entity.Property(nameof(IFkParentEntity.PiiText)).HasColumnName("pii_text");
            entity.Property(nameof(IFkParentEntity.AnonymisedAt)).HasColumnName("anonymised_at");
            entity.Property(nameof(IFkParentEntity.IsDeleted)).HasColumnName("is_deleted");
            entity.Property(nameof(IFkParentEntity.DeletedAt)).HasColumnName("deleted_at");
        });

        modelBuilder.Entity<TChild>(entity =>
        {
            entity.ToTable("children", schema);
            entity.HasKey(nameof(IFkChildEntity.Id));
            entity.Property(nameof(IFkChildEntity.Id)).HasColumnName("id");
            entity
                .Property(nameof(IFkChildEntity.ParentId))
                .HasColumnName("parent_id")
                .IsRequired(
                    descriptor.FkAction
                        is not (FkDeleteAction.SetNull or FkDeleteAction.SetNullCols)
                );
            entity
                .Property(nameof(IFkChildEntity.ParentScope))
                .HasColumnName("parent_scope")
                .IsRequired(descriptor.FkAction != FkDeleteAction.SetNullCols);
            entity.Property(nameof(IFkChildEntity.Anchor)).HasColumnName("anchor");
            entity.Property(nameof(IFkChildEntity.PiiText)).HasColumnName("pii_text");
            entity.Property(nameof(IFkChildEntity.AnonymisedAt)).HasColumnName("anonymised_at");
            entity.Property(nameof(IFkChildEntity.IsDeleted)).HasColumnName("is_deleted");
            entity.Property(nameof(IFkChildEntity.DeletedAt)).HasColumnName("deleted_at");

            if (descriptor.FkAction == FkDeleteAction.SetNullCols)
            {
                entity
                    .HasOne<TParent>()
                    .WithMany()
                    .HasForeignKey(
                        nameof(IFkChildEntity.ParentId),
                        nameof(IFkChildEntity.ParentScope)
                    )
                    .HasPrincipalKey(nameof(IFkParentEntity.Id), nameof(IFkParentEntity.Scope))
                    .OnDelete(DeleteBehavior.SetNull)
                    .HasConstraintName("fk_children_parent");
            }
            else
            {
                var deleteBehavior = descriptor.FkAction switch
                {
                    FkDeleteAction.Cascade => DeleteBehavior.Cascade,
                    FkDeleteAction.Restrict => DeleteBehavior.Restrict,
                    FkDeleteAction.NoAction => DeleteBehavior.NoAction,
                    FkDeleteAction.SetNull => DeleteBehavior.SetNull,
                    _ => throw new InvalidOperationException(
                        $"Unexpected FK delete action '{descriptor.FkAction}'."
                    ),
                };

                entity
                    .HasOne<TParent>()
                    .WithMany()
                    .HasForeignKey(nameof(IFkChildEntity.ParentId))
                    .OnDelete(deleteBehavior)
                    .HasConstraintName("fk_children_parent");
            }
        });
    }

    private sealed class FkCellSeedDbContext<TParent, TChild>(
        DbContextOptions<FkCellSeedDbContext<TParent, TChild>> options,
        FkCellDescriptor descriptor
    ) : DbContext(options), IFkCellDbContext
        where TParent : class, IFkParentEntity
        where TChild : class, IFkChildEntity
    {
        public FkCellDescriptor Descriptor { get; } = descriptor;

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureHostModel<TParent, TChild>(modelBuilder, Descriptor);
    }

    private sealed class FkCellDbContext<TParent, TChild>(
        DbContextOptions<FkCellDbContext<TParent, TChild>> options,
        FkCellDescriptor descriptor
    ) : DbContext(options), IFkCellDbContext
        where TParent : class, IFkParentEntity
        where TChild : class, IFkChildEntity
    {
        public FkCellDescriptor Descriptor { get; } = descriptor;

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            ConfigureHostModel<TParent, TChild>(modelBuilder, Descriptor);
            modelBuilder.ConfigureCohortTables();
        }
    }

    private sealed class FkCellModelCacheKeyFactory : IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime) =>
            context is IFkCellDbContext cellContext
                ? (
                    context.GetType(),
                    cellContext.Descriptor.SchemaName,
                    cellContext.Descriptor.FkAction,
                    designTime
                )
                : (context.GetType(), designTime);
    }
}
