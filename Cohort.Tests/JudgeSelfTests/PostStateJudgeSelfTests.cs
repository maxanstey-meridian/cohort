using ArchUnitNET.Domain;
using ArchUnitNET.Loader;
using ArchUnitNET.xUnit;
using Cohort.Domain;
using Cohort.Tests.LayerB;
using Cohort.Tests.LayerB.FkMatrix;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;

namespace Cohort.Tests.JudgeSelfTests;

[Collection(PostgresCollection.Name)]
public sealed class PostStateJudgeSelfTests(PostgresContainerFixture postgres)
{
    private static readonly Architecture _judgeAndCohortArchitecture = new ArchLoader()
        .LoadAssemblies(typeof(TablePostStateJudge).Assembly, typeof(HoldGuard).Assembly)
        .Build();

    [Fact]
    public void JudgeTypes_HaveZeroDependencyOnCohortAssembly()
    {
        var judgeTypes = Types()
            .That()
            .ResideInNamespaceMatching(@"^Cohort\.Tests\.Support\.Judge(\.|$)")
            .As("Cohort.Tests.Support.Judge");

        var cohortTypes = Types().That().ResideInAssembly(typeof(HoldGuard).Assembly).As("Cohort");

        judgeTypes.GetObjects(_judgeAndCohortArchitecture).Should().NotBeEmpty();
        cohortTypes.GetObjects(_judgeAndCohortArchitecture).Should().NotBeEmpty();

        Types()
            .That()
            .Are(judgeTypes)
            .Should()
            .NotDependOnAny(cohortTypes)
            .Check(_judgeAndCohortArchitecture);
    }

    [Fact]
    public void TestRepoPaths_HasZeroDependencyOnCohortAssembly()
    {
        var repoPathTypes = Types()
            .That()
            .Are(typeof(TestRepoPaths))
            .As("Cohort.Tests.Support.TestRepoPaths");

        var cohortTypes = Types().That().ResideInAssembly(typeof(HoldGuard).Assembly).As("Cohort");

        repoPathTypes.GetObjects(_judgeAndCohortArchitecture).Should().NotBeEmpty();
        cohortTypes.GetObjects(_judgeAndCohortArchitecture).Should().NotBeEmpty();

        Types()
            .That()
            .Are(repoPathTypes)
            .Should()
            .NotDependOnAny(cohortTypes)
            .Check(_judgeAndCohortArchitecture);
    }

    [Fact]
    public void LayerBAndFkMatrixOracleTypes_HaveZeroDependencyOnCohortAssembly()
    {
        var pureLayerBTypes = Types()
            .That()
            .Are(
                typeof(LayerBCohortTables),
                typeof(FkNodeRole),
                typeof(FkDeleteAction),
                typeof(FkTriggerAction),
                typeof(FkChildState),
                typeof(FkRowPostState),
                typeof(FkMatrixCell),
                typeof(FkMatrixExclusion),
                typeof(FkExpectedOutcome),
                typeof(FkMatrixEnumeration),
                typeof(FkMatrixExpectedOutcome)
            )
            .As("Pure Layer B & FK Matrix Oracle Types");

        var cohortTypes = Types().That().ResideInAssembly(typeof(HoldGuard).Assembly).As("Cohort");

        pureLayerBTypes.GetObjects(_judgeAndCohortArchitecture).Should().HaveCount(11);
        cohortTypes.GetObjects(_judgeAndCohortArchitecture).Should().NotBeEmpty();

        Types()
            .That()
            .Are(pureLayerBTypes)
            .Should()
            .NotDependOnAny(cohortTypes)
            .Check(_judgeAndCohortArchitecture);
    }

    [Fact]
    public async Task TablePostStateJudge_GreenPath_MatchesPresentPurgedSoftDeletedAndAnonymised()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        var deletedAt = new DateTimeOffset(2026, 5, 1, 12, 0, 0, TimeSpan.Zero);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES
                (1, 'tenant-a', 'alice@example.test', false, NULL, NULL),
                (2, 'tenant-a', 'bob@example.test', true, '2026-05-01T12:00:00Z', NULL),
                (3, 'tenant-a', NULL, false, NULL, '2026-05-02T08:30:00Z');

            INSERT INTO public.timestamp_only_records (id, deleted_at)
            VALUES (10, '2026-05-01T12:00:00Z');
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);

        var recordsResult = await judge.VerifyAsync(
            "public",
            "records",
            [
                RowExpectation.Present(
                    new Dictionary<string, object?> { ["id"] = 1, ["tenant_id"] = "tenant-a" },
                    new Dictionary<string, object?> { ["email"] = "alice@example.test" }
                ),
                RowExpectation.SoftDeleted(
                    new Dictionary<string, object?> { ["id"] = 2 },
                    flagColumn: "is_deleted",
                    deletedAtColumn: "deleted_at",
                    expectedDeletedAtMin: deletedAt,
                    expectedColumnValues: new Dictionary<string, object?>
                    {
                        ["email"] = "bob@example.test",
                        ["anonymised_at"] = null,
                        ["is_deleted"] = true,
                    }
                ),
                RowExpectation.Anonymised(
                    new Dictionary<string, object?> { ["id"] = 3 },
                    new Dictionary<string, object?> { ["email"] = null },
                    anonymisedAtColumn: "anonymised_at"
                ),
                RowExpectation.Purged(new Dictionary<string, object?> { ["id"] = 99 }),
            ],
            strictRowCount: true
        );

        recordsResult.IsMatch.Should().BeTrue(recordsResult.FormatDiagnostics());

        var timestampOnlyResult = await judge.VerifyAsync(
            "public",
            "timestamp_only_records",
            [
                RowExpectation.SoftDeleted(
                    new Dictionary<string, object?> { ["id"] = 10 },
                    flagColumn: null,
                    deletedAtColumn: "deleted_at",
                    expectedDeletedAtMin: deletedAt
                ),
            ],
            strictRowCount: true
        );

        timestampOnlyResult.IsMatch.Should().BeTrue(timestampOnlyResult.FormatDiagnostics());
    }

    [Fact]
    public async Task HoldAndSqlStateJudge_GreenPath_VerifiesHoldsAndTriggerBlocks()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateHoldAndTriggerSchemaAsync(db.AdminConnectionString);

        var activeHoldId = Guid.NewGuid();
        var removedHoldId = Guid.NewGuid();

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO public.protected_records (id, held) VALUES (1, true), (2, false);

            INSERT INTO cohort.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
            VALUES
                ('{activeHoldId}', 'records', '1', 'tenant-a', 'litigation', '2026-05-01T00:00:00Z', NULL, NULL),
                ('{removedHoldId}', 'records', '2', 'tenant-a', 'audit', '2026-05-01T00:00:00Z', NULL, '2026-05-03T09:15:00Z');
            """
        );

        var judge = new HoldAndSqlStateJudge(db.AdminConnectionString);

        var activeResult = await judge.VerifyActiveHoldAsync(
            "cohort",
            activeHoldId,
            expectedEntityId: "records",
            expectedRecordKey: "1",
            expectedTenantId: "tenant-a",
            expectedReason: "litigation"
        );
        activeResult.IsMatch.Should().BeTrue(activeResult.FormatDiagnostics());

        var removedResult = await judge.VerifyRemovedHoldAsync("cohort", removedHoldId);
        removedResult.IsMatch.Should().BeTrue(removedResult.FormatDiagnostics());

        var deleteBlockedResult = await judge.AssertStatementBlockedWithSqlStateAsync(
            db.AdminConnectionString,
            "DELETE FROM public.protected_records WHERE id = 1;",
            verificationSchema: "public",
            verificationTable: "protected_records",
            targetRowKey: new Dictionary<string, object?> { ["id"] = 1 }
        );
        deleteBlockedResult.IsMatch.Should().BeTrue(deleteBlockedResult.FormatDiagnostics());

        var truncateBlockedResult = await judge.AssertStatementBlockedWithSqlStateAsync(
            db.AdminConnectionString,
            "TRUNCATE TABLE public.protected_records;",
            verificationSchema: "public",
            verificationTable: "protected_records",
            targetRowKey: new Dictionary<string, object?> { ["id"] = 1 }
        );
        truncateBlockedResult.IsMatch.Should().BeTrue(truncateBlockedResult.FormatDiagnostics());

        var unprotectedDeleteResult = await judge.AssertStatementSucceedsAsync(
            db.AdminConnectionString,
            "DELETE FROM public.protected_records WHERE id = 2;"
        );
        unprotectedDeleteResult
            .IsMatch.Should()
            .BeTrue(unprotectedDeleteResult.FormatDiagnostics());
    }

    [Fact]
    public async Task LedgerJudge_GreenPath_VerifiesSweepAndCountOnlyErasureRuns()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateLedgerSchemaAsync(db.AdminConnectionString);

        var sweepRunId = Guid.NewGuid();
        var erasureRunId = Guid.NewGuid();

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_runs (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES
                ('{sweepRunId}', 'tenant-a', 'sweep', 'completed', '2026-05-01T02:00:00Z', '2026-05-01T02:01:00Z'),
                ('{erasureRunId}', 'tenant-a', 'erasure', 'completed', '2026-05-02T03:00:00Z', '2026-05-02T03:00:10Z');

            INSERT INTO cohort.retention_run_entity_summaries
                (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
            VALUES
                ('{sweepRunId}', 'invoices', 'financial', 'purge', 2, 1, 0, 0, 0),
                ('{erasureRunId}', 'profiles', 'pii', 'anonymise', 1, 0, 0, 0, 0);

            INSERT INTO cohort.retention_run_rows (run_id, entity_id, record_key)
            VALUES
                ('{sweepRunId}', 'invoices', 'inv-1'),
                ('{sweepRunId}', 'invoices', 'inv-2');
            """
        );

        var judge = new LedgerJudge(db.AdminConnectionString);

        var sweepResult = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(
                sweepRunId,
                "tenant-a",
                "sweep",
                "completed",
                [
                    new ExpectedEntitySummary(
                        "invoices",
                        "financial",
                        "purge",
                        Affected: 2,
                        Held: 1,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["inv-1", "inv-2"]
                    ),
                ]
            )
        );
        sweepResult.IsMatch.Should().BeTrue(sweepResult.FormatDiagnostics());

        var erasureResult = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(
                erasureRunId,
                "tenant-a",
                "erasure",
                "completed",
                [
                    new ExpectedEntitySummary(
                        "profiles",
                        "pii",
                        "anonymise",
                        Affected: 1,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0
                    ),
                ]
            )
        );
        erasureResult.IsMatch.Should().BeTrue(erasureResult.FormatDiagnostics());
    }

    [Fact]
    public async Task PlantedBug1_RowExpectedPurgedIsStillPresent_FailsJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES (1, 'tenant-a', 'still-here@example.test', false, NULL, NULL);
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var result = await judge.VerifyAsync(
            "public",
            "records",
            [RowExpectation.Purged(new Dictionary<string, object?> { ["id"] = 1 })]
        );

        result.IsMatch.Should().BeFalse();
        result.FormatDiagnostics().Should().Contain("purged");
    }

    [Fact]
    public async Task PlantedBug2_WrongTenantRowPurged_FailsPresentAndStrictRowCount()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        // Bug: tenant-a's row (id=1) was purged instead of tenant-b's row (id=2).
        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES
                (2, 'tenant-b', 'wrong-survivor@example.test', false, NULL, NULL),
                (3, 'tenant-b', 'extra-row@example.test', false, NULL, NULL);
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var result = await judge.VerifyAsync(
            "public",
            "records",
            [
                RowExpectation.Present(
                    new Dictionary<string, object?> { ["id"] = 1, ["tenant_id"] = "tenant-a" },
                    new Dictionary<string, object?> { ["email"] = "tenant-a@example.test" }
                ),
                RowExpectation.Purged(
                    new Dictionary<string, object?> { ["id"] = 2, ["tenant_id"] = "tenant-b" }
                ),
            ],
            strictRowCount: true
        );

        result.IsMatch.Should().BeFalse();
        result.Mismatches.Should().Contain(m => m.Actual == "row missing");
        result.Mismatches.Should().Contain(m => m.Column == "COUNT(*)");
    }

    [Fact]
    public async Task PlantedBug3_SoftDeletedMissingTimestampOrFalseFlag_FailsJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES
                (1, 'tenant-a', 'a@example.test', true, NULL, NULL),
                (2, 'tenant-a', 'b@example.test', false, '2026-05-01T12:00:00Z', NULL);
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var result = await judge.VerifyAsync(
            "public",
            "records",
            [
                RowExpectation.SoftDeleted(
                    new Dictionary<string, object?> { ["id"] = 1 },
                    flagColumn: "is_deleted",
                    deletedAtColumn: "deleted_at",
                    expectedColumnValues: new Dictionary<string, object?>
                    {
                        ["email"] = "expected-a@example.test",
                    }
                ),
                RowExpectation.SoftDeleted(
                    new Dictionary<string, object?> { ["id"] = 2 },
                    flagColumn: "is_deleted",
                    deletedAtColumn: "deleted_at"
                ),
            ]
        );

        result.IsMatch.Should().BeFalse();
        result.Mismatches.Should().Contain(m => m.Key == "id=1" && m.Column == "deleted_at");
        result
            .Mismatches.Should()
            .Contain(m =>
                m.Key == "id=1"
                && m.Column == "email"
                && m.Expected == "expected-a@example.test"
                && m.Actual == "a@example.test"
            );
        result.Mismatches.Should().Contain(m => m.Key == "id=2" && m.Column == "is_deleted");
    }

    [Fact]
    public async Task PlantedBug4_AnonymisedUnblankedPiiOrNullTimestamp_FailsJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES
                (1, 'tenant-a', 'leaked-pii@example.test', false, NULL, '2026-05-02T08:30:00Z'),
                (2, 'tenant-a', NULL, false, NULL, NULL);
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var result = await judge.VerifyAsync(
            "public",
            "records",
            [
                RowExpectation.Anonymised(
                    new Dictionary<string, object?> { ["id"] = 1 },
                    new Dictionary<string, object?> { ["email"] = null },
                    anonymisedAtColumn: "anonymised_at"
                ),
                RowExpectation.Anonymised(
                    new Dictionary<string, object?> { ["id"] = 2 },
                    new Dictionary<string, object?> { ["email"] = null },
                    anonymisedAtColumn: "anonymised_at"
                ),
            ]
        );

        result.IsMatch.Should().BeFalse();
        result.Mismatches.Should().Contain(m => m.Column == "email");
        result.Mismatches.Should().Contain(m => m.Column == "anonymised_at");
    }

    [Fact]
    public async Task PlantedBug5_ExpectedCh001OnDelete_FailsWhenDeleteSucceedsOrRaisesWrongSqlState()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            CREATE TABLE public.unprotected_records (id integer PRIMARY KEY);
            INSERT INTO public.unprotected_records (id) VALUES (1);

            CREATE TABLE public.wrong_code_records (id integer PRIMARY KEY);
            INSERT INTO public.wrong_code_records (id) VALUES (1);

            CREATE OR REPLACE FUNCTION public.raise_wrong_sqlstate() RETURNS trigger AS $$
            BEGIN
                RAISE EXCEPTION 'wrong code' USING ERRCODE = 'P0001';
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_wrong_sqlstate
            BEFORE DELETE ON public.wrong_code_records
            FOR EACH ROW EXECUTE FUNCTION public.raise_wrong_sqlstate();
            """
        );

        var judge = new HoldAndSqlStateJudge(db.AdminConnectionString);

        var noTriggerResult = await judge.AssertStatementBlockedWithSqlStateAsync(
            db.AdminConnectionString,
            "DELETE FROM public.unprotected_records WHERE id = 1;",
            verificationSchema: "public",
            verificationTable: "unprotected_records",
            targetRowKey: new Dictionary<string, object?> { ["id"] = 1 }
        );

        noTriggerResult.IsMatch.Should().BeFalse();
        noTriggerResult.Mismatches.Should().Contain(m => m.Actual == "statement succeeded");
        noTriggerResult.Mismatches.Should().Contain(m => m.Actual == "row missing");

        var wrongCodeResult = await judge.AssertStatementBlockedWithSqlStateAsync(
            db.AdminConnectionString,
            "DELETE FROM public.wrong_code_records WHERE id = 1;",
            verificationSchema: "public",
            verificationTable: "wrong_code_records",
            targetRowKey: new Dictionary<string, object?> { ["id"] = 1 }
        );

        wrongCodeResult.IsMatch.Should().BeFalse();
        wrongCodeResult.Mismatches.Should().Contain(m => m.Actual == "P0001");
    }

    [Fact]
    public async Task PlantedBug6_LedgerAffectedCountOffByOneOrMissingRetiredKey_FailsJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateLedgerSchemaAsync(db.AdminConnectionString);

        var runId = Guid.NewGuid();
        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_runs (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES ('{runId}', 'tenant-a', 'sweep', 'completed', '2026-05-01T02:00:00Z', '2026-05-01T02:01:00Z');

            INSERT INTO cohort.retention_run_entity_summaries
                (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
            VALUES ('{runId}', 'invoices', 'financial', 'purge', 1, 0, 0, 0, 0);

            INSERT INTO cohort.retention_run_rows (run_id, entity_id, record_key)
            VALUES ('{runId}', 'invoices', 'inv-1');
            """
        );

        var judge = new LedgerJudge(db.AdminConnectionString);
        var result = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(
                runId,
                "tenant-a",
                "sweep",
                "completed",
                [
                    new ExpectedEntitySummary(
                        "invoices",
                        "financial",
                        "purge",
                        Affected: 2,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["inv-1", "inv-2"]
                    ),
                ]
            )
        );

        result.IsMatch.Should().BeFalse();
        result.Mismatches.Should().Contain(m => m.Column == "affected");
        result.Mismatches.Should().Contain(m => m.Column == "record_key" && m.Expected == "inv-2");
    }

    [Fact]
    public async Task PlantedBug7_ErasureRunLeakedRecordKey_FailsJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateLedgerSchemaAsync(db.AdminConnectionString);

        var runId = Guid.NewGuid();
        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_runs (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES ('{runId}', 'tenant-a', 'erasure', 'completed', '2026-05-02T03:00:00Z', '2026-05-02T03:00:10Z');

            INSERT INTO cohort.retention_run_entity_summaries
                (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
            VALUES ('{runId}', 'profiles', 'pii', 'anonymise', 1, 0, 0, 0, 0);

            INSERT INTO cohort.retention_run_rows (run_id, entity_id, record_key)
            VALUES ('{runId}', 'profiles', 'subject-42');
            """
        );

        var judge = new LedgerJudge(db.AdminConnectionString);
        var result = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(
                runId,
                "tenant-a",
                "erasure",
                "completed",
                [
                    new ExpectedEntitySummary(
                        "profiles",
                        "pii",
                        "anonymise",
                        Affected: 1,
                        Held: 0,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0
                    ),
                ]
            )
        );

        result.IsMatch.Should().BeFalse();
        result
            .Mismatches.Should()
            .Contain(m => m.Column == "record_key" && m.Actual.Contains("subject-42"));
        result.FormatDiagnostics().Should().Contain("GDPR");
    }

    [Fact]
    public async Task HoldAndSqlStateJudge_DetectsUnexpectedBlock()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateHoldAndTriggerSchemaAsync(db.AdminConnectionString);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            "INSERT INTO public.protected_records (id, held) VALUES (1, true);"
        );

        var judge = new HoldAndSqlStateJudge(db.AdminConnectionString);

        var unexpectedBlockResult = await judge.AssertStatementSucceedsAsync(
            db.AdminConnectionString,
            "DELETE FROM public.protected_records WHERE id = 1;"
        );
        unexpectedBlockResult.IsMatch.Should().BeFalse();
        unexpectedBlockResult.Mismatches.Should().Contain(m => m.Actual.Contains("CH001"));
    }

    [Fact]
    public async Task PlantedBug8_ExpiredHold_FailsVerifyActiveHoldAsync()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateHoldAndTriggerSchemaAsync(db.AdminConnectionString);

        var expiredHoldId = Guid.NewGuid();
        var boundaryExpiredHoldId = Guid.NewGuid();
        var futureHoldId = Guid.NewGuid();
        var asOf = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
            VALUES
                ('{expiredHoldId}', 'records', '1', 'tenant-a', 'expired', '2026-05-01T00:00:00Z', '2026-06-01T11:59:59Z', NULL),
                ('{boundaryExpiredHoldId}', 'records', '2', 'tenant-a', 'boundary', '2026-05-01T00:00:00Z', '2026-06-01T12:00:00Z', NULL),
                ('{futureHoldId}', 'records', '3', 'tenant-a', 'active', '2026-05-01T00:00:00Z', '2026-06-01T12:00:01Z', NULL);
            """
        );

        var judge = new HoldAndSqlStateJudge(db.AdminConnectionString);

        var expiredResult = await judge.VerifyActiveHoldAsync("cohort", expiredHoldId, asOf: asOf);
        expiredResult.IsMatch.Should().BeFalse();
        expiredResult.Mismatches.Should().Contain(m => m.Column == "expires_at");

        var boundaryResult = await judge.VerifyActiveHoldAsync(
            "cohort",
            boundaryExpiredHoldId,
            asOf: asOf
        );
        boundaryResult.IsMatch.Should().BeFalse();
        boundaryResult.Mismatches.Should().Contain(m => m.Column == "expires_at");

        var futureResult = await judge.VerifyActiveHoldAsync("cohort", futureHoldId, asOf: asOf);
        futureResult.IsMatch.Should().BeTrue(futureResult.FormatDiagnostics());
    }

    [Fact]
    public async Task PlantedBug9_SingleTenantHoldWithNonNullTenantId_FailsVerifyActiveHoldAsync()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateHoldAndTriggerSchemaAsync(db.AdminConnectionString);

        var nonNullTenantHoldId = Guid.NewGuid();
        var nullTenantHoldId = Guid.NewGuid();

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
            VALUES
                ('{nonNullTenantHoldId}', 'records', '1', 'tenant-a', 'litigation', '2026-05-01T00:00:00Z', NULL, NULL),
                ('{nullTenantHoldId}', 'records', '2', NULL, 'litigation', '2026-05-01T00:00:00Z', NULL, NULL);
            """
        );

        var judge = new HoldAndSqlStateJudge(db.AdminConnectionString);

        var nonNullResult = await judge.VerifyActiveHoldAsync(
            "cohort",
            nonNullTenantHoldId,
            requireNullTenantId: true
        );
        nonNullResult.IsMatch.Should().BeFalse();
        nonNullResult
            .Mismatches.Should()
            .Contain(m =>
                m.Column == "tenant_id" && m.Expected == "null" && m.Actual == "tenant-a"
            );

        var nullResult = await judge.VerifyActiveHoldAsync(
            "cohort",
            nullTenantHoldId,
            requireNullTenantId: true
        );
        nullResult.IsMatch.Should().BeTrue(nullResult.FormatDiagnostics());

        var conflictingAct = () =>
            judge.VerifyActiveHoldAsync(
                "cohort",
                nullTenantHoldId,
                expectedTenantId: "tenant-a",
                requireNullTenantId: true
            );
        await conflictingAct.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PlantedBug10_DuplicateLedgerEntitySummaryRows_FailsLedgerJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            CREATE SCHEMA cohort_dup;

            CREATE TABLE cohort_dup.retention_runs (
                run_id uuid PRIMARY KEY,
                tenant_id text NULL,
                run_kind text NOT NULL,
                status text NOT NULL,
                started_at timestamptz NOT NULL,
                completed_at timestamptz NULL
            );

            CREATE TABLE cohort_dup.retention_run_entity_summaries (
                run_id uuid NOT NULL,
                entity_id text NOT NULL,
                category text NOT NULL,
                strategy text NOT NULL,
                affected bigint NOT NULL,
                held bigint NOT NULL,
                blocked bigint NOT NULL,
                deferred bigint NOT NULL,
                null_anchor bigint NOT NULL
            );

            CREATE TABLE cohort_dup.retention_run_rows (
                run_id uuid NOT NULL,
                entity_id text NOT NULL,
                record_key text NOT NULL
            );
            """
        );

        var runId = Guid.NewGuid();
        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort_dup.retention_runs (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES ('{runId}', 'tenant-a', 'sweep', 'completed', '2026-05-01T02:00:00Z', '2026-05-01T02:01:00Z');

            INSERT INTO cohort_dup.retention_run_entity_summaries
                (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
            VALUES
                ('{runId}', 'invoices', 'financial', 'purge', 1, 0, 0, 0, 0),
                ('{runId}', 'invoices', 'financial', 'purge', 1, 0, 0, 0, 0);
            """
        );

        var judge = new LedgerJudge(db.AdminConnectionString);
        var result = await judge.VerifyRunAsync(
            "cohort_dup",
            new ExpectedRetentionRun(
                runId,
                "tenant-a",
                "sweep",
                "completed",
                [new ExpectedEntitySummary("invoices", "financial", "purge", Affected: 1)]
            )
        );

        result.IsMatch.Should().BeFalse();
        result
            .Mismatches.Should()
            .Contain(m => m.Column == "entity_id" && m.Actual == "duplicate summary row");
    }

    [Fact]
    public async Task PlantedBug11_DuplicateExpectationKeysUnderStrictRowCount_FailsTablePostStateJudge()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES
                (1, 'tenant-a', 'alice@example.test', false, NULL, NULL),
                (2, 'tenant-a', 'unaccounted@example.test', false, NULL, NULL);
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var result = await judge.VerifyAsync(
            "public",
            "records",
            [
                RowExpectation.Present(
                    new Dictionary<string, object?> { ["id"] = 1 },
                    new Dictionary<string, object?> { ["email"] = "alice@example.test" }
                ),
                RowExpectation.Present(
                    new Dictionary<string, object?> { ["id"] = 1 },
                    new Dictionary<string, object?> { ["email"] = "alice@example.test" }
                ),
            ],
            strictRowCount: true
        );

        result.IsMatch.Should().BeFalse();
        result.Mismatches.Should().Contain(m => m.Actual == "duplicate expectation key");
        result.Mismatches.Should().Contain(m => m.Column == "COUNT(*)");
    }

    [Fact]
    public async Task TablePostStateJudge_DetectsPresentColumnValueMismatchAndSoftDeletedEarlierThanMin()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateJudgeSampleTablesAsync(db.AdminConnectionString);

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            """
            INSERT INTO public.records (id, tenant_id, email, is_deleted, deleted_at, anonymised_at)
            VALUES
                (1, 'tenant-a', 'actual@example.test', false, NULL, NULL),
                (2, 'tenant-a', 'b@example.test', true, '2026-05-01T10:00:00Z', NULL);
            """
        );

        var judge = new TablePostStateJudge(db.AdminConnectionString);
        var expectedMinDeletedAt = new DateTimeOffset(2026, 5, 1, 12, 0, 0, TimeSpan.Zero);

        var result = await judge.VerifyAsync(
            "public",
            "records",
            [
                RowExpectation.Present(
                    new Dictionary<string, object?> { ["id"] = 1, ["tenant_id"] = "tenant-a" },
                    new Dictionary<string, object?> { ["email"] = "expected@example.test" }
                ),
                RowExpectation.SoftDeleted(
                    new Dictionary<string, object?> { ["id"] = 2 },
                    flagColumn: "is_deleted",
                    deletedAtColumn: "deleted_at",
                    expectedDeletedAtMin: expectedMinDeletedAt,
                    expectedColumnValues: new Dictionary<string, object?>
                    {
                        ["tenant_id"] = "tenant-a",
                        ["email"] = "expected-soft-deleted@example.test",
                    }
                ),
            ]
        );

        result.IsMatch.Should().BeFalse();
        result
            .Mismatches.Should()
            .Contain(m =>
                m.Key == "id=1, tenant_id=tenant-a"
                && m.Column == "email"
                && m.Expected == "expected@example.test"
                && m.Actual == "actual@example.test"
            );
        result
            .Mismatches.Should()
            .Contain(m =>
                m.Key == "id=2"
                && m.Column == "deleted_at"
                && m.Reason.Contains("earlier than the expected minimum")
            );
        result
            .Mismatches.Should()
            .Contain(m =>
                m.Key == "id=2"
                && m.Column == "email"
                && m.Expected == "expected-soft-deleted@example.test"
                && m.Actual == "b@example.test"
            );
        result.Mismatches.Should().NotContain(m => m.Key == "id=2" && m.Column == "tenant_id");
    }

    [Fact]
    public async Task HoldAndSqlStateJudge_DetectsActiveHoldAndRemovedHoldMismatches()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateHoldAndTriggerSchemaAsync(db.AdminConnectionString);

        var activeHoldId = Guid.NewGuid();
        var removedHoldId = Guid.NewGuid();

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at, expires_at, removed_at)
            VALUES
                ('{activeHoldId}', 'records', '1', 'tenant-a', 'litigation', '2026-05-01T00:00:00Z', NULL, NULL),
                ('{removedHoldId}', 'records', '2', 'tenant-a', 'audit', '2026-05-01T00:00:00Z', NULL, '2026-05-03T09:15:00Z');
            """
        );

        var judge = new HoldAndSqlStateJudge(db.AdminConnectionString);

        var missingHoldResult = await judge.VerifyActiveHoldAsync("cohort", Guid.NewGuid());
        missingHoldResult.IsMatch.Should().BeFalse();
        missingHoldResult.Mismatches.Should().Contain(m => m.Actual == "hold missing");

        var alreadyRemovedResult = await judge.VerifyActiveHoldAsync("cohort", removedHoldId);
        alreadyRemovedResult.IsMatch.Should().BeFalse();
        alreadyRemovedResult.Mismatches.Should().Contain(m => m.Column == "removed_at");

        var wrongFieldsResult = await judge.VerifyActiveHoldAsync(
            "cohort",
            activeHoldId,
            expectedEntityId: "other-entity",
            expectedRecordKey: "999",
            expectedTenantId: "tenant-b",
            expectedReason: "other-reason"
        );
        wrongFieldsResult.IsMatch.Should().BeFalse();
        wrongFieldsResult.Mismatches.Should().Contain(m => m.Column == "entity_id");
        wrongFieldsResult.Mismatches.Should().Contain(m => m.Column == "record_key");
        wrongFieldsResult.Mismatches.Should().Contain(m => m.Column == "tenant_id");
        wrongFieldsResult.Mismatches.Should().Contain(m => m.Column == "reason");

        var stillActiveResult = await judge.VerifyRemovedHoldAsync("cohort", activeHoldId);
        stillActiveResult.IsMatch.Should().BeFalse();
        stillActiveResult
            .Mismatches.Should()
            .Contain(m => m.Column == "removed_at" && m.Actual == "null");
    }

    [Fact]
    public async Task LedgerJudge_DetectsRunRowMismatches()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await CreateLedgerSchemaAsync(db.AdminConnectionString);

        var mismatchedRunId = Guid.NewGuid();
        var invertedTimestampsRunId = Guid.NewGuid();

        await TestSqlHelpers.ExecuteSqlAsync(
            db.AdminConnectionString,
            $"""
            INSERT INTO cohort.retention_runs (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES
                ('{mismatchedRunId}', 'tenant-b', 'erasure', 'failed', '2026-05-01T02:00:00Z', NULL),
                ('{invertedTimestampsRunId}', 'tenant-a', 'sweep', 'completed', '2026-05-01T02:05:00Z', '2026-05-01T02:00:00Z');
            """
        );

        var judge = new LedgerJudge(db.AdminConnectionString);

        var missingRunResult = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(Guid.NewGuid(), "tenant-a", "sweep", "completed", [])
        );
        missingRunResult.IsMatch.Should().BeFalse();
        missingRunResult
            .Mismatches.Should()
            .Contain(m => m.Table == "cohort.retention_runs" && m.Actual == "row missing");

        var mismatchedRunResult = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(mismatchedRunId, "tenant-a", "sweep", "completed", [])
        );
        mismatchedRunResult.IsMatch.Should().BeFalse();
        mismatchedRunResult.Mismatches.Should().Contain(m => m.Column == "tenant_id");
        mismatchedRunResult.Mismatches.Should().Contain(m => m.Column == "run_kind");
        mismatchedRunResult.Mismatches.Should().Contain(m => m.Column == "status");
        mismatchedRunResult.Mismatches.Should().Contain(m => m.Column == "completed_at");

        var invertedTimestampsResult = await judge.VerifyRunAsync(
            "cohort",
            new ExpectedRetentionRun(invertedTimestampsRunId, "tenant-a", "sweep", "completed", [])
        );
        invertedTimestampsResult.IsMatch.Should().BeFalse();
        invertedTimestampsResult
            .Mismatches.Should()
            .Contain(m =>
                m.Column == "completed_at" && m.Reason.Contains("earlier than started_at")
            );
    }

    private static async Task CreateJudgeSampleTablesAsync(string connectionString)
    {
        await TestSqlHelpers.ExecuteSqlAsync(
            connectionString,
            """
            CREATE TABLE public.records (
                id integer PRIMARY KEY,
                tenant_id text NOT NULL,
                email text NULL,
                is_deleted boolean NOT NULL DEFAULT false,
                deleted_at timestamptz NULL,
                anonymised_at timestamptz NULL
            );

            CREATE TABLE public.timestamp_only_records (
                id integer PRIMARY KEY,
                deleted_at timestamptz NULL
            );
            """
        );
    }

    private static async Task CreateHoldAndTriggerSchemaAsync(string connectionString)
    {
        await TestSqlHelpers.ExecuteSqlAsync(
            connectionString,
            """
            CREATE SCHEMA IF NOT EXISTS cohort;

            CREATE TABLE cohort.retention_holds (
                hold_id uuid PRIMARY KEY,
                entity_id text NOT NULL,
                record_key text NOT NULL,
                tenant_id text NULL,
                reason text NULL,
                created_at timestamptz NOT NULL,
                expires_at timestamptz NULL,
                removed_at timestamptz NULL
            );

            CREATE TABLE public.protected_records (
                id integer PRIMARY KEY,
                held boolean NOT NULL DEFAULT false
            );

            CREATE OR REPLACE FUNCTION public.block_held_delete() RETURNS trigger AS $$
            BEGIN
                IF OLD.held THEN
                    RAISE EXCEPTION 'Row is under legal hold' USING ERRCODE = 'CH001';
                END IF;
                RETURN OLD;
            END;
            $$ LANGUAGE plpgsql;

            CREATE OR REPLACE FUNCTION public.block_truncate() RETURNS trigger AS $$
            BEGIN
                RAISE EXCEPTION 'Truncate blocked on held table' USING ERRCODE = 'CH001';
            END;
            $$ LANGUAGE plpgsql;

            CREATE TRIGGER trg_block_held_delete
            BEFORE DELETE ON public.protected_records
            FOR EACH ROW EXECUTE FUNCTION public.block_held_delete();

            CREATE TRIGGER trg_block_truncate
            BEFORE TRUNCATE ON public.protected_records
            FOR EACH STATEMENT EXECUTE FUNCTION public.block_truncate();
            """
        );
    }

    private static async Task CreateLedgerSchemaAsync(string connectionString)
    {
        await TestSqlHelpers.ExecuteSqlAsync(
            connectionString,
            """
            CREATE SCHEMA IF NOT EXISTS cohort;

            CREATE TABLE cohort.retention_runs (
                run_id uuid PRIMARY KEY,
                tenant_id text NULL,
                run_kind text NOT NULL,
                status text NOT NULL,
                started_at timestamptz NOT NULL,
                completed_at timestamptz NULL
            );

            CREATE TABLE cohort.retention_run_entity_summaries (
                run_id uuid NOT NULL,
                entity_id text NOT NULL,
                category text NOT NULL,
                strategy text NOT NULL,
                affected bigint NOT NULL,
                held bigint NOT NULL,
                blocked bigint NOT NULL,
                deferred bigint NOT NULL,
                null_anchor bigint NOT NULL,
                PRIMARY KEY (run_id, entity_id)
            );

            CREATE TABLE cohort.retention_run_rows (
                run_id uuid NOT NULL,
                entity_id text NOT NULL,
                record_key text NOT NULL,
                PRIMARY KEY (run_id, entity_id, record_key)
            );
            """
        );
    }

    [Fact]
    public async Task HoldAndLedgerJudges_WithUuidEntityAndTenantColumns_ReadAndVerifyCleanly()
    {
        await using var database = await postgres.CreateDatabaseAsync();

        var holdId = Guid.NewGuid();
        var runId = Guid.NewGuid();
        var entityId = Guid.NewGuid();
        var tenantId = Guid.NewGuid();

        await TestSqlHelpers.ExecuteSqlAsync(
            database.MigratorConnectionString,
            $"""
            CREATE SCHEMA cohort_uuid;

            CREATE TABLE cohort_uuid.retention_holds (
                hold_id uuid PRIMARY KEY,
                entity_id uuid NOT NULL,
                record_key text NOT NULL,
                tenant_id uuid NULL,
                reason text NOT NULL,
                created_at timestamptz NOT NULL,
                expires_at timestamptz NULL,
                removed_at timestamptz NULL
            );

            CREATE TABLE cohort_uuid.retention_runs (
                run_id uuid PRIMARY KEY,
                tenant_id uuid NULL,
                run_kind text NOT NULL,
                status text NOT NULL,
                started_at timestamptz NOT NULL,
                completed_at timestamptz NULL
            );

            CREATE TABLE cohort_uuid.retention_run_entity_summaries (
                run_id uuid NOT NULL,
                entity_id uuid NOT NULL,
                category text NOT NULL,
                strategy text NOT NULL,
                affected bigint NOT NULL,
                held bigint NOT NULL,
                blocked bigint NOT NULL,
                deferred bigint NOT NULL,
                null_anchor bigint NOT NULL,
                PRIMARY KEY (run_id, entity_id)
            );

            CREATE TABLE cohort_uuid.retention_run_rows (
                run_id uuid NOT NULL,
                entity_id uuid NOT NULL,
                record_key text NOT NULL,
                PRIMARY KEY (run_id, entity_id, record_key)
            );

            INSERT INTO cohort_uuid.retention_holds
                (hold_id, entity_id, record_key, tenant_id, reason, created_at)
            VALUES
                ('{holdId}', '{entityId}', '42', '{tenantId}', 'litigation', '2026-01-10T00:00:00Z');

            INSERT INTO cohort_uuid.retention_runs
                (run_id, tenant_id, run_kind, status, started_at, completed_at)
            VALUES
                ('{runId}', '{tenantId}', 'sweep', 'succeeded', '2026-01-10T00:00:00Z', '2026-01-10T00:01:00Z');

            INSERT INTO cohort_uuid.retention_run_entity_summaries
                (run_id, entity_id, category, strategy, affected, held, blocked, deferred, null_anchor)
            VALUES
                ('{runId}', '{entityId}', 'invoices', 'purge', 1, 1, 0, 0, 0);

            INSERT INTO cohort_uuid.retention_run_rows (run_id, entity_id, record_key)
            VALUES ('{runId}', '{entityId}', '99');
            """
        );

        var holdJudge = new HoldAndSqlStateJudge(database.AdminConnectionString);
        var holdResult = await holdJudge.VerifyActiveHoldAsync(
            "cohort_uuid",
            holdId,
            expectedEntityId: entityId.ToString("D"),
            expectedRecordKey: "42",
            expectedTenantId: tenantId.ToString("D"),
            expectedReason: "litigation"
        );
        holdResult.IsMatch.Should().BeTrue(holdResult.FormatDiagnostics());

        var ledgerJudge = new LedgerJudge(database.AdminConnectionString);
        var ledgerResult = await ledgerJudge.VerifyRunAsync(
            "cohort_uuid",
            new ExpectedRetentionRun(
                runId,
                tenantId.ToString("D"),
                "sweep",
                "succeeded",
                [
                    new ExpectedEntitySummary(
                        entityId.ToString("D"),
                        "invoices",
                        "purge",
                        Affected: 1,
                        Held: 1,
                        Blocked: 0,
                        Deferred: 0,
                        NullAnchor: 0,
                        ExpectedRecordKeys: ["99"]
                    ),
                ]
            )
        );
        ledgerResult.IsMatch.Should().BeTrue(ledgerResult.FormatDiagnostics());
    }
}
