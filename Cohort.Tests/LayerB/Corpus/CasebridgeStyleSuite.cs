using System.Data;
using System.Data.Common;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class CasebridgeStyleSuite : ILayerBSuite
{
    private const string SchemaName = "public";
    private const string RedactedBodyLiteral = "[redacted]";

    private const string CaseEntityIdText = "b4020000-0000-0000-0000-000000000001";
    private const string CaseNoteEntityIdText = "b4020000-0000-0000-0000-000000000002";
    private const string PaymentRecordEntityIdText = "b4020000-0000-0000-0000-000000000003";
    private const string SystemAuditEntryEntityIdText = "b4020000-0000-0000-0000-000000000004";

    private static readonly Guid _paymentRecordEntityId = Guid.Parse(PaymentRecordEntityIdText);
    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);

    private static readonly string _templateSchemaSql =
        """
            CREATE TABLE public.cases (
                id uuid NOT NULL,
                organisation_id uuid NOT NULL,
                person_id uuid NOT NULL,
                reference text NOT NULL,
                closed_at timestamp with time zone NULL,
                CONSTRAINT pk_cases PRIMARY KEY (id)
            );

            CREATE INDEX ix_cases_organisation_id ON public.cases (organisation_id);

            CREATE TABLE public.case_notes (
                id uuid NOT NULL,
                organisation_id uuid NOT NULL,
                case_id uuid NOT NULL,
                author_user_id uuid NULL,
                body text NOT NULL,
                created_at timestamp with time zone NOT NULL,
                anonymised_at timestamp with time zone NULL,
                CONSTRAINT pk_case_notes PRIMARY KEY (id),
                CONSTRAINT fk_case_notes_cases_case_id
                    FOREIGN KEY (case_id) REFERENCES public.cases (id) ON DELETE CASCADE
            );

            CREATE INDEX ix_case_notes_organisation_id ON public.case_notes (organisation_id);
            CREATE INDEX ix_case_notes_case_id ON public.case_notes (case_id);

            CREATE TABLE public.payment_records (
                id uuid NOT NULL,
                organisation_id uuid NOT NULL,
                case_id uuid NULL,
                amount_pence integer NOT NULL,
                recorded_at timestamp with time zone NOT NULL,
                CONSTRAINT pk_payment_records PRIMARY KEY (id),
                CONSTRAINT fk_payment_records_cases_case_id
                    FOREIGN KEY (case_id) REFERENCES public.cases (id) ON DELETE SET NULL
            );

            CREATE INDEX ix_payment_records_organisation_id ON public.payment_records (organisation_id);

            CREATE TABLE public.system_audit_entries (
                id uuid NOT NULL,
                event_type text NOT NULL,
                recorded_at timestamp with time zone NOT NULL,
                CONSTRAINT pk_system_audit_entries PRIMARY KEY (id)
            );

            CREATE OR REPLACE FUNCTION public.reject_case_note_delete()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                RAISE EXCEPTION 'case_notes rows are immutable and cannot be deleted'
                    USING ERRCODE = 'P0001';
            END;
            $$;

            CREATE TRIGGER trg_case_notes_no_delete
                BEFORE DELETE ON public.case_notes
                FOR EACH ROW
                EXECUTE FUNCTION public.reject_case_note_delete();

            CREATE OR REPLACE FUNCTION public.reject_history_rewrite()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF OLD.anonymised_at IS NOT NULL THEN
                    RAISE EXCEPTION 'already anonymised case_notes rows cannot be updated'
                        USING ERRCODE = 'P0001';
                END IF;

                IF NEW.id IS DISTINCT FROM OLD.id
                    OR NEW.organisation_id IS DISTINCT FROM OLD.organisation_id
                    OR NEW.case_id IS DISTINCT FROM OLD.case_id
                    OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
                    RAISE EXCEPTION 'immutable columns on case_notes cannot be rewritten'
                        USING ERRCODE = 'P0001';
                END IF;

                IF NEW.anonymised_at IS NULL
                    OR NEW.author_user_id IS NOT NULL
                    OR NEW.body IS DISTINCT FROM '[redacted]' THEN
                    RAISE EXCEPTION 'case_notes updates are permitted only for full PII blanking with anonymised_at'
                        USING ERRCODE = 'P0001';
                END IF;

                RETURN NEW;
            END;
            $$;

            CREATE TRIGGER trg_case_notes_reject_history_rewrite
                BEFORE UPDATE ON public.case_notes
                FOR EACH ROW
                EXECUTE FUNCTION public.reject_history_rewrite();

            ALTER TABLE public.cases ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.case_notes ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.payment_records ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.system_audit_entries ENABLE ROW LEVEL SECURITY;

            CREATE POLICY cases_tenant_isolation ON public.cases
                FOR ALL TO cohort_app_tenant
                USING (organisation_id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid)
                WITH CHECK (organisation_id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid);

            CREATE POLICY cases_system_read ON public.cases
                FOR SELECT TO cohort_app_system
                USING (true);

            CREATE POLICY case_notes_tenant_isolation ON public.case_notes
                FOR ALL TO cohort_app_tenant
                USING (organisation_id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid)
                WITH CHECK (organisation_id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid);

            CREATE POLICY case_notes_system_read ON public.case_notes
                FOR SELECT TO cohort_app_system
                USING (true);

            CREATE POLICY payment_records_tenant_isolation ON public.payment_records
                FOR ALL TO cohort_app_tenant
                USING (organisation_id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid)
                WITH CHECK (organisation_id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid);

            CREATE POLICY payment_records_system_read ON public.payment_records
                FOR SELECT TO cohort_app_system
                USING (true);

            CREATE POLICY system_audit_entries_system_all ON public.system_audit_entries
                FOR ALL TO cohort_app_system
                USING (true)
                WITH CHECK (true);

            GRANT SELECT, INSERT, UPDATE, DELETE ON public.system_audit_entries TO cohort_app_system;
            """
        + Environment.NewLine
        + LayerBCohortTables.BuildCreateTablesAndGrantsSql(SchemaName);

    public string SuiteName => "CasebridgeStyle";

    public async Task<LayerBSuiteResult> RunAsync(
        PostgresContainerFixture postgres,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var templateName = await postgres
            .CreateTemplateDatabaseAsync(
                async connection =>
                {
                    await using var command = new NpgsqlCommand(_templateSchemaSql, connection);
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

                    var migrationBuilder = new MigrationBuilder(
                        CohortMigrationTestHelper.NpgsqlProviderName
                    );
                    migrationBuilder.CreateCohortHoldGuard(SchemaName);
                    migrationBuilder.GuardHeldRows(
                        "cases",
                        Guid.Parse(CaseEntityIdText),
                        schema: SchemaName,
                        cohortSchema: SchemaName
                    );
                    migrationBuilder.GuardHeldRows(
                        "case_notes",
                        Guid.Parse(CaseNoteEntityIdText),
                        schema: SchemaName,
                        cohortSchema: SchemaName
                    );
                    migrationBuilder.GuardHeldRows(
                        "payment_records",
                        _paymentRecordEntityId,
                        schema: SchemaName,
                        cohortSchema: SchemaName
                    );
                    migrationBuilder.GuardHeldRows(
                        "system_audit_entries",
                        Guid.Parse(SystemAuditEntryEntityIdText),
                        schema: SchemaName,
                        cohortSchema: SchemaName
                    );
                    await CohortMigrationTestHelper
                        .ApplyMigrationOperationsAsync(
                            connection,
                            migrationBuilder.Operations,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        var cases = new List<LayerBCaseResult>
        {
            await RunAnonymiseSweepPassesImmutableHistoryTriggerAsync(
                    postgres,
                    templateName,
                    cancellationToken
                )
                .ConfigureAwait(false),
            await RunNullClosedAtSkippedInNullAnchorCountAsync(
                    postgres,
                    templateName,
                    cancellationToken
                )
                .ConfigureAwait(false),
            await RunLegalMinProtectsPaymentRecordsSweepAndHostDeleteAsync(
                    postgres,
                    templateName,
                    cancellationToken
                )
                .ConfigureAwait(false),
            await RunRlsIsolatedTenantSweepAsync(postgres, templateName, cancellationToken)
                .ConfigureAwait(false),
            await RunSystemContextSweepsTenantlessAuditUnderRlsAsync(
                    postgres,
                    templateName,
                    cancellationToken
                )
                .ConfigureAwait(false),
        };

        return new LayerBSuiteResult(SuiteName, cases, []);
    }

    private static async Task<LayerBCaseResult> RunAnonymiseSweepPassesImmutableHistoryTriggerAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        var orgA = Guid.Parse("c1000000-0000-0000-0000-000000000001");
        var caseId = Guid.Parse("c1000000-0000-0000-0000-000000000101");
        var dueNoteId = Guid.Parse("c1000000-0000-0000-0000-000000000201");
        var freshNoteId = Guid.Parse("c1000000-0000-0000-0000-000000000202");
        var personId = Guid.Parse("c1000000-0000-0000-0000-000000000301");
        var authorId = Guid.Parse("c1000000-0000-0000-0000-000000000401");

        await using var provider = BuildServiceProvider(db, DefaultRules());

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/casebridge-style/anonymise-sweep-passes-immutable-history-trigger",
                () =>
                    SeedTenantAsync(
                        provider,
                        orgA,
                        context =>
                        {
                            context.Cases.Add(
                                new CaseEntity
                                {
                                    Id = caseId,
                                    OrganisationId = orgA,
                                    PersonId = personId,
                                    Reference = "CB-2026-001",
                                    ClosedAt = null,
                                }
                            );
                            context.CaseNotes.AddRange(
                                new CaseNoteEntity
                                {
                                    Id = dueNoteId,
                                    OrganisationId = orgA,
                                    CaseId = caseId,
                                    AuthorUserId = authorId,
                                    Body = "Sensitive witness statement",
                                    CreatedAt = _sweepAt.AddDays(-120),
                                    AnonymisedAt = null,
                                },
                                new CaseNoteEntity
                                {
                                    Id = freshNoteId,
                                    OrganisationId = orgA,
                                    CaseId = caseId,
                                    AuthorUserId = authorId,
                                    Body = "Recent case update",
                                    CreatedAt = _sweepAt.AddDays(-10),
                                    AnonymisedAt = null,
                                }
                            );
                        },
                        cancellationToken
                    ),
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(
                            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    EnsureNoEntityFailures(result);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "case_notes",
                                [
                                    RowExpectation.Anonymised(
                                        IdKey(dueNoteId),
                                        TestSqlHelpers.Columns(
                                            ("body", RedactedBodyLiteral),
                                            ("author_user_id", null)
                                        ),
                                        "anonymised_at"
                                    ),
                                    RowExpectation.Present(
                                        IdKey(freshNoteId),
                                        TestSqlHelpers.Columns(
                                            ("body", "Recent case update"),
                                            ("author_user_id", authorId),
                                            ("anonymised_at", null)
                                        )
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "case_notes post-anonymise state"
                    );

                    var holdJudge = new HoldAndSqlStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await holdJudge
                            .AssertStatementBlockedWithSqlStateAsync(
                                db.AdminConnectionString,
                                $"DELETE FROM public.case_notes WHERE id = '{dueNoteId}';",
                                SchemaName,
                                "case_notes",
                                IdKey(dueNoteId),
                                expectedSqlState: "P0001",
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "case_notes immutable BEFORE DELETE trigger"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: orgA.ToString(),
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    BuildSummaries(
                                        casesNullAnchor: 1,
                                        caseNotesAffected: 1,
                                        caseNotesKeys: [dueNoteId.ToString()]
                                    )
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "case_notes anonymise sweep ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static async Task<LayerBCaseResult> RunNullClosedAtSkippedInNullAnchorCountAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        var orgA = Guid.Parse("c2000000-0000-0000-0000-000000000001");
        var openCaseId = Guid.Parse("c2000000-0000-0000-0000-000000000101");
        var closedDueCaseId = Guid.Parse("c2000000-0000-0000-0000-000000000102");
        var closedFreshCaseId = Guid.Parse("c2000000-0000-0000-0000-000000000103");
        var personId = Guid.Parse("c2000000-0000-0000-0000-000000000301");

        await using var provider = BuildServiceProvider(
            db,
            DefaultRules(casesRule: new(RetentionPeriod.FromDays(90), RetentionStrategy.Purge))
        );

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/casebridge-style/null-closed-at-skipped-in-null-anchor-count",
                () =>
                    SeedTenantAsync(
                        provider,
                        orgA,
                        context =>
                        {
                            context.Cases.AddRange(
                                new CaseEntity
                                {
                                    Id = openCaseId,
                                    OrganisationId = orgA,
                                    PersonId = personId,
                                    Reference = "CB-OPEN-001",
                                    ClosedAt = null,
                                },
                                new CaseEntity
                                {
                                    Id = closedDueCaseId,
                                    OrganisationId = orgA,
                                    PersonId = personId,
                                    Reference = "CB-CLOSED-DUE",
                                    ClosedAt = _sweepAt.AddDays(-120),
                                },
                                new CaseEntity
                                {
                                    Id = closedFreshCaseId,
                                    OrganisationId = orgA,
                                    PersonId = personId,
                                    Reference = "CB-CLOSED-FRESH",
                                    ClosedAt = _sweepAt.AddDays(-10),
                                }
                            );
                        },
                        cancellationToken
                    ),
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(
                            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    EnsureNoEntityFailures(result);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "cases",
                                [
                                    RowExpectation.Purged(IdKey(closedDueCaseId)),
                                    RowExpectation.Present(
                                        IdKey(openCaseId),
                                        TestSqlHelpers.Columns(
                                            ("reference", "CB-OPEN-001"),
                                            ("closed_at", null)
                                        )
                                    ),
                                    RowExpectation.Present(
                                        IdKey(closedFreshCaseId),
                                        TestSqlHelpers.Columns(("reference", "CB-CLOSED-FRESH"))
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "cases null-anchor post-state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: orgA.ToString(),
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    BuildSummaries(
                                        casesAffected: 1,
                                        casesNullAnchor: 1,
                                        casesKeys: [closedDueCaseId.ToString()]
                                    )
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "cases null-anchor sweep ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static async Task<LayerBCaseResult> RunLegalMinProtectsPaymentRecordsSweepAndHostDeleteAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        var orgA = Guid.Parse("c3000000-0000-0000-0000-000000000001");
        var paymentId = Guid.Parse("c3000000-0000-0000-0000-000000000501");

        await using var provider = BuildServiceProvider(
            db,
            DefaultRules(
                caseNotesRule: new(RetentionPeriod.FromYears(6), RetentionStrategy.Anonymise),
                // Period (30 days) has elapsed for the 90-day-old payment record, but the 6-year
                // statutory LegalMin still protects it from both sweep retirement and host delete.
                paymentRecordsRule: new(
                    RetentionPeriod.FromDays(30),
                    RetentionStrategy.Purge,
                    LegalMin: RetentionPeriod.FromYears(6)
                )
            )
        );

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/casebridge-style/legal-min-protects-payment-records-sweep-and-host-delete",
                () =>
                    SeedTenantAsync(
                        provider,
                        orgA,
                        context =>
                        {
                            context.PaymentRecords.Add(
                                new PaymentRecordEntity
                                {
                                    Id = paymentId,
                                    OrganisationId = orgA,
                                    CaseId = null,
                                    AmountPence = 12500,
                                    RecordedAt = _sweepAt.AddDays(-90),
                                }
                            );
                        },
                        cancellationToken
                    ),
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(
                            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    EnsureNoEntityFailures(result);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "payment_records",
                                [
                                    RowExpectation.Present(
                                        IdKey(paymentId),
                                        TestSqlHelpers.Columns(("amount_pence", 12500))
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "payment_records post-sweep under LegalMin"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: orgA.ToString(),
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    BuildSummaries()
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "payment_records LegalMin sweep ledger"
                    );

                    var guard = scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>();
                    var deleteExecuted = false;
                    var outcome = await guard
                        .ExecuteAsync(
                            [RetainedRow.ForKey(_paymentRecordEntityId, orgA, paymentId)],
                            _ =>
                            {
                                deleteExecuted = true;
                                return Task.CompletedTask;
                            },
                            tenant: new TenantContext(orgA),
                            cancellationToken: cancellationToken
                        )
                        .ConfigureAwait(false);

                    if (outcome != HostDeleteOutcome.Protected || deleteExecuted)
                    {
                        throw new InvalidOperationException(
                            $"Expected LegalMin to protect payment_records row from host delete, got outcome={outcome}, deleteExecuted={deleteExecuted}."
                        );
                    }

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "payment_records",
                                [
                                    RowExpectation.Present(
                                        IdKey(paymentId),
                                        TestSqlHelpers.Columns(("amount_pence", 12500))
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "payment_records post-host-delete-guard under LegalMin"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static async Task<LayerBCaseResult> RunRlsIsolatedTenantSweepAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        var orgA = Guid.Parse("c4000000-0000-0000-0000-000000000001");
        var orgB = Guid.Parse("c4000000-0000-0000-0000-000000000002");
        var orgADueCaseId = Guid.Parse("c4000000-0000-0000-0000-000000000101");
        var orgAFreshCaseId = Guid.Parse("c4000000-0000-0000-0000-000000000102");
        var orgBDueCaseId = Guid.Parse("c4000000-0000-0000-0000-000000000201");
        var orgBFreshCaseId = Guid.Parse("c4000000-0000-0000-0000-000000000202");
        var personA = Guid.Parse("c4000000-0000-0000-0000-000000000301");
        var personB = Guid.Parse("c4000000-0000-0000-0000-000000000302");

        await using var provider = BuildServiceProvider(
            db,
            DefaultRules(casesRule: new(RetentionPeriod.FromDays(90), RetentionStrategy.Purge))
        );

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/casebridge-style/rls-isolated-tenant-sweep",
                async () =>
                {
                    await SeedTenantAsync(
                            provider,
                            orgA,
                            context =>
                            {
                                context.Cases.AddRange(
                                    new CaseEntity
                                    {
                                        Id = orgADueCaseId,
                                        OrganisationId = orgA,
                                        PersonId = personA,
                                        Reference = "ORG-A-DUE",
                                        ClosedAt = _sweepAt.AddDays(-120),
                                    },
                                    new CaseEntity
                                    {
                                        Id = orgAFreshCaseId,
                                        OrganisationId = orgA,
                                        PersonId = personA,
                                        Reference = "ORG-A-FRESH",
                                        ClosedAt = _sweepAt.AddDays(-10),
                                    }
                                );
                            },
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                    await SeedTenantAsync(
                            provider,
                            orgB,
                            context =>
                            {
                                context.Cases.AddRange(
                                    new CaseEntity
                                    {
                                        Id = orgBDueCaseId,
                                        OrganisationId = orgB,
                                        PersonId = personB,
                                        Reference = "ORG-B-DUE",
                                        ClosedAt = _sweepAt.AddDays(-120),
                                    },
                                    new CaseEntity
                                    {
                                        Id = orgBFreshCaseId,
                                        OrganisationId = orgB,
                                        PersonId = personB,
                                        Reference = "ORG-B-FRESH",
                                        ClosedAt = _sweepAt.AddDays(-10),
                                    }
                                );
                            },
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                },
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(
                            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    EnsureNoEntityFailures(result);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "cases",
                                [
                                    RowExpectation.Purged(IdKey(orgADueCaseId)),
                                    RowExpectation.Present(
                                        IdKey(orgAFreshCaseId),
                                        TestSqlHelpers.Columns(
                                            ("organisation_id", orgA),
                                            ("reference", "ORG-A-FRESH")
                                        )
                                    ),
                                    RowExpectation.Present(
                                        IdKey(orgBDueCaseId),
                                        TestSqlHelpers.Columns(
                                            ("organisation_id", orgB),
                                            ("reference", "ORG-B-DUE")
                                        )
                                    ),
                                    RowExpectation.Present(
                                        IdKey(orgBFreshCaseId),
                                        TestSqlHelpers.Columns(
                                            ("organisation_id", orgB),
                                            ("reference", "ORG-B-FRESH")
                                        )
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "cases RLS tenant isolation post-state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: orgA.ToString(),
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    BuildSummaries(
                                        casesAffected: 1,
                                        casesKeys: [orgADueCaseId.ToString()]
                                    )
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "cases RLS isolated sweep ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static async Task<LayerBCaseResult> RunSystemContextSweepsTenantlessAuditUnderRlsAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        var dueAuditId = Guid.Parse("c5000000-0000-0000-0000-000000000101");
        var freshAuditId = Guid.Parse("c5000000-0000-0000-0000-000000000102");

        await using var provider = BuildServiceProvider(db, DefaultRules());

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/casebridge-style/system-context-sweeps-tenantless-audit-under-rls",
                () =>
                    SeedInScopeAsync(
                        provider,
                        new RetentionExecutionContext.System(RetentionSystemWork.TenantlessPass),
                        context =>
                        {
                            context.SystemAuditEntries.AddRange(
                                new SystemAuditEntryEntity
                                {
                                    Id = dueAuditId,
                                    EventType = "nightly.cleanup",
                                    RecordedAt = _sweepAt.AddDays(-120),
                                },
                                new SystemAuditEntryEntity
                                {
                                    Id = freshAuditId,
                                    EventType = "schema.check",
                                    RecordedAt = _sweepAt.AddDays(-10),
                                }
                            );
                        },
                        cancellationToken
                    ),
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt), cancellationToken)
                        .ConfigureAwait(false);
                    EnsureNoEntityFailures(result);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "system_audit_entries",
                                [
                                    RowExpectation.Purged(IdKey(dueAuditId)),
                                    RowExpectation.Present(
                                        IdKey(freshAuditId),
                                        TestSqlHelpers.Columns(("event_type", "schema.check"))
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "system_audit_entries post-system-sweep state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: null,
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    [
                                        new ExpectedEntitySummary(
                                            SystemAuditEntryEntityIdText,
                                            "casebridge-system-audit",
                                            "purge",
                                            Affected: 1,
                                            ExpectedRecordKeys: [dueAuditId.ToString()]
                                        ),
                                    ]
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "system_audit_entries tenantless sweep ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static ServiceProvider BuildServiceProvider(
        TestPostgresDatabase database,
        IReadOnlyDictionary<string, RetentionRule?> rules
    )
    {
        var rlsScope = new PostgresRlsExecutionScope(
            database.TenantRoleConnectionString,
            database.SystemRoleConnectionString
        );
        var interceptor = new RlsSessionConnectionInterceptor(rlsScope);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_sweepAt));
        services.AddSingleton(rlsScope);
        services.AddSingleton<IRetentionExecutionScope>(rlsScope);
        services.AddSingleton<IRetentionRuleProvider>(new StaticRuleProvider(rules));
        services.AddDbContext<CasebridgeSeedDbContext>(options =>
            options.UseNpgsql(database.TenantRoleConnectionString).AddInterceptors(interceptor)
        );
        services.AddDbContext<CasebridgeDbContext>(options =>
            options.UseNpgsql(database.TenantRoleConnectionString).AddInterceptors(interceptor)
        );
        services.AddCohort<CasebridgeDbContext>(options =>
            options.MultiTenant("OrganisationId").Anonymise("AnonymisedAt")
        );
        return services.BuildServiceProvider();
    }

    private static Dictionary<string, RetentionRule?> DefaultRules(
        RetentionRule? casesRule = null,
        RetentionRule? caseNotesRule = null,
        RetentionRule? paymentRecordsRule = null,
        RetentionRule? systemAuditRule = null
    ) =>
        new(StringComparer.Ordinal)
        {
            ["casebridge-cases"] = casesRule
                ?? new(RetentionPeriod.FromYears(6), RetentionStrategy.Purge),
            ["casebridge-case-notes"] = caseNotesRule
                ?? new(RetentionPeriod.FromDays(90), RetentionStrategy.Anonymise),
            ["casebridge-payment-records"] = paymentRecordsRule
                ?? new(
                    RetentionPeriod.FromYears(6),
                    RetentionStrategy.Purge,
                    LegalMin: RetentionPeriod.FromYears(6)
                ),
            ["casebridge-system-audit"] = systemAuditRule
                ?? new(RetentionPeriod.FromDays(90), RetentionStrategy.Purge),
        };

    private static IReadOnlyList<ExpectedEntitySummary> BuildSummaries(
        long casesAffected = 0,
        long casesNullAnchor = 0,
        IReadOnlyCollection<string>? casesKeys = null,
        long caseNotesAffected = 0,
        IReadOnlyCollection<string>? caseNotesKeys = null,
        long paymentRecordsAffected = 0
    ) =>
        [
            new ExpectedEntitySummary(
                CaseEntityIdText,
                "casebridge-cases",
                "purge",
                Affected: casesAffected,
                NullAnchor: casesNullAnchor,
                ExpectedRecordKeys: casesKeys
            ),
            new ExpectedEntitySummary(
                CaseNoteEntityIdText,
                "casebridge-case-notes",
                "anonymise",
                Affected: caseNotesAffected,
                ExpectedRecordKeys: caseNotesKeys
            ),
            new ExpectedEntitySummary(
                PaymentRecordEntityIdText,
                "casebridge-payment-records",
                "purge",
                Affected: paymentRecordsAffected
            ),
        ];

    private static Task SeedTenantAsync(
        ServiceProvider provider,
        Guid organisationId,
        Action<CasebridgeSeedDbContext> seed,
        CancellationToken cancellationToken
    ) =>
        SeedInScopeAsync(
            provider,
            new RetentionExecutionContext.Tenant(organisationId),
            seed,
            cancellationToken
        );

    private static async Task SeedInScopeAsync(
        ServiceProvider provider,
        RetentionExecutionContext executionContext,
        Action<CasebridgeSeedDbContext> seed,
        CancellationToken cancellationToken
    )
    {
        var executionScope = provider.GetRequiredService<IRetentionExecutionScope>();
        await executionScope
            .RunAsync(
                executionContext,
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var context =
                        scope.ServiceProvider.GetRequiredService<CasebridgeSeedDbContext>();
                    seed(context);
                    await context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private static void EnsureNoEntityFailures(RetentionSweepResult result)
    {
        if (result.EntityFailures.Count > 0)
        {
            throw new InvalidOperationException(
                $"Expected zero entity failures, got {result.EntityFailures.Count}: {string.Join("; ", result.EntityFailures)}"
            );
        }
    }

    private static Dictionary<string, object?> IdKey(Guid id) => TestSqlHelpers.Columns(("id", id));

    private static void ConfigureHostModel(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<CaseEntity>(entity =>
        {
            entity.ToTable("cases", SchemaName);
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.OrganisationId).HasColumnName("organisation_id");
            entity.Property(e => e.PersonId).HasColumnName("person_id");
            entity.Property(e => e.Reference).HasColumnName("reference").IsRequired();
            entity.Property(e => e.ClosedAt).HasColumnName("closed_at");
            entity
                .Property(e => e.RowVersion)
                .HasColumnName("xmin")
                .HasColumnType("xid")
                .ValueGeneratedOnAddOrUpdate()
                .IsConcurrencyToken();
        });

        modelBuilder.Entity<CaseNoteEntity>(entity =>
        {
            entity.ToTable("case_notes", SchemaName);
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.OrganisationId).HasColumnName("organisation_id");
            entity.Property(e => e.CaseId).HasColumnName("case_id");
            entity.Property(e => e.AuthorUserId).HasColumnName("author_user_id");
            entity.Property(e => e.Body).HasColumnName("body").IsRequired();
            entity.Property(e => e.CreatedAt).HasColumnName("created_at");
            entity.Property(e => e.AnonymisedAt).HasColumnName("anonymised_at");
            entity
                .Property(e => e.RowVersion)
                .HasColumnName("xmin")
                .HasColumnType("xid")
                .ValueGeneratedOnAddOrUpdate()
                .IsConcurrencyToken();

            entity
                .HasOne(e => e.Case)
                .WithMany()
                .HasForeignKey(e => e.CaseId)
                .OnDelete(DeleteBehavior.Cascade);
        });

        modelBuilder.Entity<PaymentRecordEntity>(entity =>
        {
            entity.ToTable("payment_records", SchemaName);
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.OrganisationId).HasColumnName("organisation_id");
            entity.Property(e => e.CaseId).HasColumnName("case_id");
            entity.Property(e => e.AmountPence).HasColumnName("amount_pence");
            entity.Property(e => e.RecordedAt).HasColumnName("recorded_at");

            entity
                .HasOne(e => e.Case)
                .WithMany()
                .HasForeignKey(e => e.CaseId)
                .OnDelete(DeleteBehavior.SetNull);
        });

        modelBuilder.Entity<SystemAuditEntryEntity>(entity =>
        {
            entity.ToTable("system_audit_entries", SchemaName);
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.EventType).HasColumnName("event_type").IsRequired();
            entity.Property(e => e.RecordedAt).HasColumnName("recorded_at");
        });
    }

    private sealed record ActiveRlsSession(string ConnectionString, Guid? OrganisationId);

    private sealed class PostgresRlsExecutionScope(
        string tenantRoleConnectionString,
        string systemRoleConnectionString
    ) : IRetentionExecutionScope
    {
        private readonly AsyncLocal<ActiveRlsSession?> _current = new();

        public string ActiveConnectionString =>
            _current.Value?.ConnectionString ?? tenantRoleConnectionString;

        public Guid? ActiveOrganisationId => _current.Value?.OrganisationId;

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(work);

            var previous = _current.Value;
            _current.Value = context switch
            {
                RetentionExecutionContext.Tenant tenant => new ActiveRlsSession(
                    tenantRoleConnectionString,
                    tenant.TenantId
                ),
                RetentionExecutionContext.System => new ActiveRlsSession(
                    systemRoleConnectionString,
                    OrganisationId: null
                ),
                _ => throw new NotSupportedException(
                    $"Unsupported execution context '{context.GetType().Name}'."
                ),
            };

            try
            {
                await work().ConfigureAwait(false);
            }
            finally
            {
                _current.Value = previous;
            }
        }
    }

    private sealed class RlsSessionConnectionInterceptor(PostgresRlsExecutionScope scope)
        : DbConnectionInterceptor
    {
        public override InterceptionResult ConnectionOpening(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            SwitchConnectionStringIfNeeded(connection);
            return base.ConnectionOpening(connection, eventData, result);
        }

        public override ValueTask<InterceptionResult> ConnectionOpeningAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result,
            CancellationToken cancellationToken = default
        )
        {
            SwitchConnectionStringIfNeeded(connection);
            return base.ConnectionOpeningAsync(connection, eventData, result, cancellationToken);
        }

        public override void ConnectionOpened(
            DbConnection connection,
            ConnectionEndEventData eventData
        )
        {
            ApplyOrganisationSetting(connection, scope.ActiveOrganisationId);
        }

        public override async Task ConnectionOpenedAsync(
            DbConnection connection,
            ConnectionEndEventData eventData,
            CancellationToken cancellationToken = default
        )
        {
            await ApplyOrganisationSettingAsync(
                    connection,
                    scope.ActiveOrganisationId,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        public override InterceptionResult ConnectionClosing(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            if (connection.State == ConnectionState.Open)
            {
                ApplyOrganisationSetting(connection, organisationId: null);
            }

            return base.ConnectionClosing(connection, eventData, result);
        }

        public override async ValueTask<InterceptionResult> ConnectionClosingAsync(
            DbConnection connection,
            ConnectionEventData eventData,
            InterceptionResult result
        )
        {
            if (connection.State == ConnectionState.Open)
            {
                await ApplyOrganisationSettingAsync(
                        connection,
                        organisationId: null,
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }

            return await base.ConnectionClosingAsync(connection, eventData, result)
                .ConfigureAwait(false);
        }

        private void SwitchConnectionStringIfNeeded(DbConnection connection)
        {
            var targetConnectionString = scope.ActiveConnectionString;
            if (
                connection.State == ConnectionState.Closed
                && !string.Equals(
                    connection.ConnectionString,
                    targetConnectionString,
                    StringComparison.Ordinal
                )
            )
            {
                connection.ConnectionString = targetConnectionString;
            }
        }

        private static void ApplyOrganisationSetting(DbConnection connection, Guid? organisationId)
        {
            using var command = connection.CreateCommand();
            ConfigureSettingCommand(command, organisationId);
            command.ExecuteNonQuery();
        }

        private static async Task ApplyOrganisationSettingAsync(
            DbConnection connection,
            Guid? organisationId,
            CancellationToken cancellationToken
        )
        {
            await using var command = connection.CreateCommand();
            ConfigureSettingCommand(command, organisationId);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        private static void ConfigureSettingCommand(DbCommand command, Guid? organisationId)
        {
            command.CommandText =
                "SELECT set_config('app.current_organisation_id', @organisationId, false);";
            var parameter = command.CreateParameter();
            parameter.ParameterName = "organisationId";
            parameter.Value = organisationId?.ToString() ?? string.Empty;
            command.Parameters.Add(parameter);
        }
    }

    private sealed class CasebridgeSeedDbContext(DbContextOptions<CasebridgeSeedDbContext> options)
        : DbContext(options)
    {
        public DbSet<CaseEntity> Cases => Set<CaseEntity>();

        public DbSet<CaseNoteEntity> CaseNotes => Set<CaseNoteEntity>();

        public DbSet<PaymentRecordEntity> PaymentRecords => Set<PaymentRecordEntity>();

        public DbSet<SystemAuditEntryEntity> SystemAuditEntries => Set<SystemAuditEntryEntity>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            ConfigureHostModel(modelBuilder);
    }

    private sealed class CasebridgeDbContext(DbContextOptions<CasebridgeDbContext> options)
        : DbContext(options)
    {
        public DbSet<CaseEntity> Cases => Set<CaseEntity>();

        public DbSet<CaseNoteEntity> CaseNotes => Set<CaseNoteEntity>();

        public DbSet<PaymentRecordEntity> PaymentRecords => Set<PaymentRecordEntity>();

        public DbSet<SystemAuditEntryEntity> SystemAuditEntries => Set<SystemAuditEntryEntity>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            ConfigureHostModel(modelBuilder);
            modelBuilder.ConfigureCohortTables();
        }
    }

    [Retain("casebridge-cases", nameof(ClosedAt))]
    [RetentionEntityId(CaseEntityIdText)]
    private sealed class CaseEntity
    {
        public Guid Id { get; set; }

        public Guid OrganisationId { get; set; }

        [ErasureSubject("person")]
        public Guid PersonId { get; set; }

        public string Reference { get; set; } = string.Empty;

        public DateTimeOffset? ClosedAt { get; set; }

        public uint RowVersion { get; set; }
    }

    [Retain("casebridge-case-notes", nameof(CreatedAt))]
    [RetentionEntityId(CaseNoteEntityIdText)]
    private sealed class CaseNoteEntity
    {
        public Guid Id { get; set; }

        public Guid OrganisationId { get; set; }

        public Guid CaseId { get; set; }

        public CaseEntity Case { get; set; } = null!;

        [ErasureSubject("user")]
        [Anonymise(AnonymiseMethod.Null)]
        public Guid? AuthorUserId { get; set; }

        [Anonymise(AnonymiseMethod.FixedLiteral, RedactedBodyLiteral)]
        public string Body { get; set; } = string.Empty;

        public DateTimeOffset CreatedAt { get; set; }

        public DateTimeOffset? AnonymisedAt { get; set; }

        public uint RowVersion { get; set; }
    }

    [Retain("casebridge-payment-records", nameof(RecordedAt))]
    [RetentionEntityId(PaymentRecordEntityIdText)]
    private sealed class PaymentRecordEntity
    {
        public Guid Id { get; set; }

        public Guid OrganisationId { get; set; }

        public Guid? CaseId { get; set; }

        public CaseEntity? Case { get; set; }

        public int AmountPence { get; set; }

        public DateTimeOffset RecordedAt { get; set; }
    }

    [Retain("casebridge-system-audit", nameof(RecordedAt))]
    [RetentionEntityId(SystemAuditEntryEntityIdText)]
    [RetentionTenantless]
    private sealed class SystemAuditEntryEntity
    {
        public Guid Id { get; set; }

        public string EventType { get; set; } = string.Empty;

        public DateTimeOffset RecordedAt { get; set; }
    }
}
