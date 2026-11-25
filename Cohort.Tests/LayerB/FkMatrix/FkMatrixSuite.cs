using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Cohort.Tests.LayerB.FkMatrix;

public sealed class FkMatrixSuite : ILayerBSuite
{
    private const string NpgsqlProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";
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

        var tableJudge = new TablePostStateJudge(database.AdminConnectionString);
        var holdJudge = new HoldAndSqlStateJudge(database.AdminConnectionString);

        for (var index = 0; index < enumeration.Cells.Count; index++)
        {
            var cell = enumeration.Cells[index];
            var schemaName = string.Format(CultureInfo.InvariantCulture, "fk_cell_{0}", index + 1);

            var caseResult = await DispatchParentAsync(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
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
        TestPostgresDatabase database,
        TablePostStateJudge tableJudge,
        HoldAndSqlStateJudge holdJudge,
        CancellationToken cancellationToken
    ) =>
        cell.ParentRole switch
        {
            FkNodeRole.Unmarked => DispatchChildAsync<UnmarkedParent>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.Exempt => DispatchChildAsync<ExemptParent>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.RetainedPurge => DispatchChildAsync<PurgeParent>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.RetainedAnonymise => DispatchChildAsync<AnonymiseParent>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.RetainedSoftDelete => DispatchChildAsync<SoftDeleteParent>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(cell), cell.ParentRole, null),
        };

    private static Task<LayerBCaseResult> DispatchChildAsync<TParent>(
        FkMatrixCell cell,
        string schemaName,
        TestPostgresDatabase database,
        TablePostStateJudge tableJudge,
        HoldAndSqlStateJudge holdJudge,
        CancellationToken cancellationToken
    )
        where TParent : class, IFkParentEntity =>
        cell.ChildRole switch
        {
            FkNodeRole.Unmarked => RunTypedCellAsync<TParent, UnmarkedChild>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.Exempt => RunTypedCellAsync<TParent, ExemptChild>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.RetainedPurge => RunTypedCellAsync<TParent, PurgeChild>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.RetainedAnonymise => RunTypedCellAsync<TParent, AnonymiseChild>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            FkNodeRole.RetainedSoftDelete => RunTypedCellAsync<TParent, SoftDeleteChild>(
                cell,
                schemaName,
                database,
                tableJudge,
                holdJudge,
                cancellationToken
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(cell), cell.ChildRole, null),
        };

    private static async Task<LayerBCaseResult> RunTypedCellAsync<TParent, TChild>(
        FkMatrixCell cell,
        string schemaName,
        TestPostgresDatabase database,
        TablePostStateJudge tableJudge,
        HoldAndSqlStateJudge holdJudge,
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
                    await CreateCellSchemaAndSeedAsync(
                        database.MigratorConnectionString,
                        schemaName,
                        cell,
                        cancellationToken
                    );

                    var services = new ServiceCollection();
                    services.AddSingleton(new FkCellDescriptor(schemaName, cell.FkAction));
                    services.AddDbContext<FkCellDbContext<TParent, TChild>>(options =>
                        options
                            .UseNpgsql(database.MigratorConnectionString)
                            .ReplaceService<IModelCacheKeyFactory, FkCellModelCacheKeyFactory>()
                    );
                    services.AddCohort<FkCellDbContext<TParent, TChild>>(options =>
                        options
                            .SingleTenant()
                            .SoftDeleteFlagAndTimestamp("IsDeleted", "DeletedAt")
                            .Anonymise("AnonymisedAt")
                    );
                    services.AddSingleton<IRetentionRuleProvider>(new FixedRetentionRuleProvider());

                    provider = services.BuildServiceProvider();
                    scope = provider.CreateAsyncScope();

                    var dbContext = scope.Value.ServiceProvider.GetRequiredService<
                        FkCellDbContext<TParent, TChild>
                    >();
                    // Force EF Core model compilation inside setupAsync so any mapping defect
                    // fails the run immediately rather than hiding as a shortfall.
                    _ = dbContext.Model;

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
                        await ExecuteCohortSweepCellAsync<TParent>(
                            serviceProvider,
                            cell,
                            schemaName,
                            expected,
                            tableJudge,
                            cancellationToken
                        );
                    }
                    else
                    {
                        await ExecuteHostDeleteCellAsync(
                            serviceProvider,
                            cell,
                            schemaName,
                            database,
                            expected,
                            tableJudge,
                            holdJudge,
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

    private static async Task ExecuteCohortSweepCellAsync<TParent>(
        IServiceProvider serviceProvider,
        FkMatrixCell cell,
        string schemaName,
        FkExpectedOutcome expected,
        TablePostStateJudge tableJudge,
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
        var expectedBlocked = expected.ExpectParentBlocked ? 1 : 0;
        if (parentCount is null || parentCount.BlockedCount != expectedBlocked)
        {
            throw new InvalidOperationException(
                $"Sweep for '{cell.CaseId}' expected parent BlockedCount={expectedBlocked}, got {parentCount?.BlockedCount.ToString(CultureInfo.InvariantCulture) ?? "missing"}."
            );
        }

        await VerifyTablePostStatesAsync(
            tableJudge,
            schemaName,
            cell.CaseId,
            expected,
            rowIds: [1],
            cancellationToken
        );
    }

    private static async Task ExecuteHostDeleteCellAsync(
        IServiceProvider serviceProvider,
        FkMatrixCell cell,
        string schemaName,
        TestPostgresDatabase database,
        FkExpectedOutcome expected,
        TablePostStateJudge tableJudge,
        HoldAndSqlStateJudge holdJudge,
        CancellationToken cancellationToken
    )
    {
        var parentIsRetained = FkMatrixExpectedOutcome.IsRetained(cell.ParentRole);
        int[] rowIds = parentIsRetained ? [1, 2] : [1];

        if (cell.ChildState == FkChildState.Held)
        {
            await InstallHoldGuardTriggersAsync(database, schemaName, cell, cancellationToken);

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
            var ch001Result = await holdJudge.AssertStatementBlockedWithSqlStateAsync(
                database.MigratorConnectionString,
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
            var fkViolationResult = await holdJudge.AssertStatementBlockedWithSqlStateAsync(
                database.MigratorConnectionString,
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
            var successResult = await holdJudge.AssertStatementSucceedsAsync(
                database.MigratorConnectionString,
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
                    if (expected.ExpectParentBlocked)
                    {
                        try
                        {
                            await LayerBExecutionHelper.ExecuteSqlAsync(
                                database.MigratorConnectionString,
                                $"DELETE FROM {schemaName}.parents WHERE id = 2;",
                                ct
                            );
                        }
                        catch (PostgresException ex) when (ex.SqlState == "23503")
                        {
                            fkBlockedInGuardAction = true;
                        }
                    }
                    else
                    {
                        await LayerBExecutionHelper.ExecuteSqlAsync(
                            database.MigratorConnectionString,
                            $"DELETE FROM {schemaName}.parents WHERE id = 2;",
                            ct
                        );
                    }
                },
                cancellationToken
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

        await VerifyTablePostStatesAsync(
            tableJudge,
            schemaName,
            cell.CaseId,
            expected,
            rowIds,
            cancellationToken
        );
    }

    private static async Task InstallHoldGuardTriggersAsync(
        TestPostgresDatabase database,
        string schemaName,
        FkMatrixCell cell,
        CancellationToken cancellationToken
    )
    {
        var migrationBuilder = new MigrationBuilder(NpgsqlProviderName);
        migrationBuilder.CreateCohortHoldGuard();
        migrationBuilder.GuardHeldRows(
            "children",
            GetRetainedEntityId(cell.ChildRole, isParent: false),
            schema: schemaName
        );

        if (FkMatrixExpectedOutcome.IsRetained(cell.ParentRole))
        {
            migrationBuilder.GuardHeldRows(
                "parents",
                GetRetainedEntityId(cell.ParentRole, isParent: true),
                schema: schemaName
            );
        }

        await ApplyMigrationOperationsAsync(
            database,
            migrationBuilder.Operations,
            cancellationToken
        );
    }

    private static async Task ApplyMigrationOperationsAsync(
        TestPostgresDatabase database,
        IReadOnlyList<MigrationOperation> operations,
        CancellationToken cancellationToken
    )
    {
        var services = new ServiceCollection();
        services.AddDbContext<SqlGenerationDbContext>(options =>
            options.UseNpgsql(database.AdminConnectionString)
        );
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<SqlGenerationDbContext>();
        var commands = context.GetService<IMigrationsSqlGenerator>().Generate(operations);

        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync(cancellationToken);
        foreach (var command in commands)
        {
            await using var dbCommand = connection.CreateCommand();
            dbCommand.CommandText = command.CommandText;
            await dbCommand.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private static async Task CreateCellSchemaAndSeedAsync(
        string migratorConnectionString,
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

        await LayerBExecutionHelper.ExecuteSqlAsync(
            migratorConnectionString,
            ddl,
            cancellationToken
        );

        var parentAnchor = cell.Trigger == FkTriggerAction.CohortSweep ? _dueAnchor : _notDueAnchor;
        var childAnchor =
            cell.Trigger == FkTriggerAction.CohortSweep
            && cell.ChildState is FkChildState.Due or FkChildState.Held
                ? _dueAnchor
                : _notDueAnchor;

        var seedRowCount =
            cell.Trigger == FkTriggerAction.HostDelete
            && FkMatrixExpectedOutcome.IsRetained(cell.ParentRole)
                ? 2
                : 1;

        await using var connection = new NpgsqlConnection(migratorConnectionString);
        await connection.OpenAsync(cancellationToken);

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
        FkExpectedOutcome expected,
        int[] rowIds,
        CancellationToken cancellationToken
    )
    {
        var parentExpectations = rowIds
            .Select(id => BuildRowExpectation(id, expected.ParentPostState, isChild: false))
            .ToList();
        var childExpectations = rowIds
            .Select(id => BuildRowExpectation(id, expected.ChildPostState, isChild: true))
            .ToList();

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
                new Dictionary<string, object?> { ["parent_id"] = null }
            ),
            FkRowPostState.FkSubsetNulled => RowExpectation.Present(
                Key(rowId),
                new Dictionary<string, object?>
                {
                    ["parent_id"] = null,
                    ["parent_scope"] = ScopeValue,
                }
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(postState), postState, null),
        };

    private static Dictionary<string, object?> Key(int id) => new() { ["id"] = id };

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

        [RetentionSoftDelete]
        public bool IsDeleted { get; set; }

        [RetentionDeletedAt]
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

        [RetentionSoftDelete]
        public bool IsDeleted { get; set; }

        [RetentionDeletedAt]
        public DateTimeOffset? DeletedAt { get; set; }
    }

    private sealed record FkCellDescriptor(string SchemaName, FkDeleteAction FkAction);

    private interface IFkCellDbContext
    {
        public FkCellDescriptor Descriptor { get; }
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
            var schema = Descriptor.SchemaName;

            modelBuilder.Entity<TParent>(entity =>
            {
                entity.ToTable("parents", schema);
                entity.HasKey(nameof(IFkParentEntity.Id));
                entity.Property(nameof(IFkParentEntity.Id)).HasColumnName("id");
                entity.Property(nameof(IFkParentEntity.Scope)).HasColumnName("scope").IsRequired();
                entity.Property(nameof(IFkParentEntity.Anchor)).HasColumnName("anchor");
                entity.Property(nameof(IFkParentEntity.PiiText)).HasColumnName("pii_text");
                entity
                    .Property(nameof(IFkParentEntity.AnonymisedAt))
                    .HasColumnName("anonymised_at");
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
                        Descriptor.FkAction
                            is not (FkDeleteAction.SetNull or FkDeleteAction.SetNullCols)
                    );
                entity
                    .Property(nameof(IFkChildEntity.ParentScope))
                    .HasColumnName("parent_scope")
                    .IsRequired(Descriptor.FkAction != FkDeleteAction.SetNullCols);
                entity.Property(nameof(IFkChildEntity.Anchor)).HasColumnName("anchor");
                entity.Property(nameof(IFkChildEntity.PiiText)).HasColumnName("pii_text");
                entity.Property(nameof(IFkChildEntity.AnonymisedAt)).HasColumnName("anonymised_at");
                entity.Property(nameof(IFkChildEntity.IsDeleted)).HasColumnName("is_deleted");
                entity.Property(nameof(IFkChildEntity.DeletedAt)).HasColumnName("deleted_at");

                if (Descriptor.FkAction == FkDeleteAction.SetNullCols)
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
                    var deleteBehavior = Descriptor.FkAction switch
                    {
                        FkDeleteAction.Cascade => DeleteBehavior.Cascade,
                        FkDeleteAction.Restrict => DeleteBehavior.Restrict,
                        FkDeleteAction.NoAction => DeleteBehavior.NoAction,
                        FkDeleteAction.SetNull => DeleteBehavior.SetNull,
                        _ => throw new InvalidOperationException(
                            $"Unexpected FK delete action '{Descriptor.FkAction}'."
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

    private sealed class FixedRetentionRuleProvider : IRetentionRuleProvider
    {
        private static readonly RetentionRule _purgeRule = new(
            RetentionPeriod.FromDays(10),
            RetentionStrategy.Purge
        );
        private static readonly RetentionRule _anonymiseRule = new(
            RetentionPeriod.FromDays(10),
            RetentionStrategy.Anonymise
        );
        private static readonly RetentionRule _softDeleteRule = new(
            RetentionPeriod.FromDays(10),
            RetentionStrategy.SoftDelete
        );

        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            RetentionRule? rule = context.Category switch
            {
                "fk-parent-purge" or "fk-child-purge" => _purgeRule,
                "fk-parent-anonymise" or "fk-child-anonymise" => _anonymiseRule,
                "fk-parent-soft-delete" or "fk-child-soft-delete" => _softDeleteRule,
                _ => null,
            };
            return Task.FromResult(rule);
        }
    }

    private sealed class SqlGenerationDbContext(DbContextOptions<SqlGenerationDbContext> options)
        : DbContext(options);
}
