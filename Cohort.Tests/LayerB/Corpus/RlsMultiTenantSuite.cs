using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Globalization;
using Cohort.Application;
using Cohort.Cli;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Xunit;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class RlsMultiTenantTemplateFixture(PostgresContainerFixture postgres)
    : LayerBTemplateFixture(postgres)
{
    internal const string CaseEntityIdText = "b4020000-0000-0000-0000-000000000001";
    internal const string CaseNoteEntityIdText = "b4020000-0000-0000-0000-000000000002";
    internal const string PaymentRecordEntityIdText = "b4020000-0000-0000-0000-000000000003";
    internal const string SystemAuditEntryEntityIdText = "b4020000-0000-0000-0000-000000000004";

    protected override string TemplateDdl { get; } =
        """
            CREATE TABLE public.tenants (
                id uuid NOT NULL,
                CONSTRAINT pk_tenants PRIMARY KEY (id)
            );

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

            ALTER TABLE public.tenants ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.cases ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.case_notes ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.payment_records ENABLE ROW LEVEL SECURITY;
            ALTER TABLE public.system_audit_entries ENABLE ROW LEVEL SECURITY;

            CREATE POLICY tenants_tenant_isolation ON public.tenants
                FOR SELECT TO cohort_app_tenant
                USING (id = NULLIF(current_setting('app.current_organisation_id', true), '')::uuid);

            CREATE POLICY tenants_system_read ON public.tenants
                FOR SELECT TO cohort_app_system
                USING (true);

            GRANT SELECT ON public.tenants TO cohort_app_tenant, cohort_app_system;
            GRANT INSERT, DELETE ON public.tenants TO cohort_app_system;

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
        + LayerBCohortTables.BuildCreateTablesAndGrantsSql("public");

    protected override IReadOnlyList<(string TableName, Guid EntityId)> GuardedTables { get; } =
    [
        ("cases", Guid.Parse(CaseEntityIdText)),
        ("case_notes", Guid.Parse(CaseNoteEntityIdText)),
        ("payment_records", Guid.Parse(PaymentRecordEntityIdText)),
        ("system_audit_entries", Guid.Parse(SystemAuditEntryEntityIdText)),
    ];
}

[Collection(PostgresCollection.Name)]
[Trait("Category", "LayerB")]
public sealed class RlsMultiTenantSuite(RlsMultiTenantTemplateFixture fixture)
    : IClassFixture<RlsMultiTenantTemplateFixture>
{
    private const string SchemaName = "public";
    private const string RedactedBodyLiteral = "[redacted]";

    private const string CaseEntityIdText = RlsMultiTenantTemplateFixture.CaseEntityIdText;
    private const string CaseNoteEntityIdText = RlsMultiTenantTemplateFixture.CaseNoteEntityIdText;
    private const string PaymentRecordEntityIdText =
        RlsMultiTenantTemplateFixture.PaymentRecordEntityIdText;
    private const string SystemAuditEntryEntityIdText =
        RlsMultiTenantTemplateFixture.SystemAuditEntryEntityIdText;

    private static readonly Guid _caseEntityId = Guid.Parse(CaseEntityIdText);
    private static readonly Guid _paymentRecordEntityId = Guid.Parse(PaymentRecordEntityIdText);
    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan _workerTimeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task AnonymiseSweepPassesImmutableHistoryTriggerAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var orgA = Guid.Parse("c1000000-0000-0000-0000-000000000001");
        var caseId = Guid.Parse("c1000000-0000-0000-0000-000000000101");
        var dueNoteId = Guid.Parse("c1000000-0000-0000-0000-000000000201");
        var freshNoteId = Guid.Parse("c1000000-0000-0000-0000-000000000202");
        var personId = Guid.Parse("c1000000-0000-0000-0000-000000000301");
        var authorId = Guid.Parse("c1000000-0000-0000-0000-000000000401");

        await using var provider = BuildServiceProvider(db, DefaultRules());

        await SeedTenantAsync(provider, orgA, context =>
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
        });

        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt)
        );
        LayerBExecutionHelper.EnsureNoEntityFailures(
            result.EntityFailures,
            "case_notes anonymise sweep"
        );

        var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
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
                strictRowCount: true
            ),
            "case_notes post-anonymise state"
        );

        var holdJudge = new HoldAndSqlStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await holdJudge.AssertStatementBlockedWithSqlStateAsync(
                db.AdminConnectionString,
                $"DELETE FROM public.case_notes WHERE id = '{dueNoteId}';",
                SchemaName,
                "case_notes",
                IdKey(dueNoteId),
                expectedSqlState: "P0001"
            ),
            "case_notes immutable BEFORE DELETE trigger"
        );

        var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await ledgerJudge.VerifyRunAsync(
                SchemaName,
                new ExpectedRetentionRun(
                    result.SweepId,
                    TenantId: orgA.ToString(),
                    RunKind: "sweep",
                    Status: "completed",
                    BuildSummaries(
                        casesNullAnchor: 1,
                        caseNotesAffected: 1,
                        caseNotesKeys: [dueNoteId.ToString()]
                    )
                )
            ),
            "case_notes anonymise sweep ledger"
        );
    }

    [Fact]
    public async Task NullClosedAtSkippedInNullAnchorCountAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var orgA = Guid.Parse("c2000000-0000-0000-0000-000000000001");
        var openCaseId = Guid.Parse("c2000000-0000-0000-0000-000000000101");
        var closedDueCaseId = Guid.Parse("c2000000-0000-0000-0000-000000000102");
        var closedFreshCaseId = Guid.Parse("c2000000-0000-0000-0000-000000000103");
        var personId = Guid.Parse("c2000000-0000-0000-0000-000000000301");

        await using var provider = BuildServiceProvider(
            db,
            DefaultRules(casesRule: new(RetentionPeriod.FromDays(90), RetentionStrategy.Purge))
        );

        await SeedTenantAsync(provider, orgA, context =>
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
        });

        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt)
        );
        LayerBExecutionHelper.EnsureNoEntityFailures(
            result.EntityFailures,
            "cases null-anchor sweep"
        );

        var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
                SchemaName,
                "cases",
                [
                    RowExpectation.Purged(IdKey(closedDueCaseId)),
                    RowExpectation.Present(
                        IdKey(openCaseId),
                        TestSqlHelpers.Columns(("reference", "CB-OPEN-001"), ("closed_at", null))
                    ),
                    RowExpectation.Present(
                        IdKey(closedFreshCaseId),
                        TestSqlHelpers.Columns(("reference", "CB-CLOSED-FRESH"))
                    ),
                ],
                strictRowCount: true
            ),
            "cases null-anchor post-state"
        );

        var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await ledgerJudge.VerifyRunAsync(
                SchemaName,
                new ExpectedRetentionRun(
                    result.SweepId,
                    TenantId: orgA.ToString(),
                    RunKind: "sweep",
                    Status: "completed",
                    BuildSummaries(
                        casesAffected: 1,
                        casesNullAnchor: 1,
                        casesKeys: [closedDueCaseId.ToString()]
                    )
                )
            ),
            "cases null-anchor sweep ledger"
        );
    }

    [Fact]
    public async Task LegalMinProtectsPaymentRecordsSweepAndHostDeleteAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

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

        await SeedTenantAsync(provider, orgA, context =>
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
        });

        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt)
        );
        LayerBExecutionHelper.EnsureNoEntityFailures(
            result.EntityFailures,
            "payment_records LegalMin sweep"
        );

        var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
                SchemaName,
                "payment_records",
                [
                    RowExpectation.Present(
                        IdKey(paymentId),
                        TestSqlHelpers.Columns(("amount_pence", 12500))
                    ),
                ],
                strictRowCount: true
            ),
            "payment_records post-sweep under LegalMin"
        );

        var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await ledgerJudge.VerifyRunAsync(
                SchemaName,
                new ExpectedRetentionRun(
                    result.SweepId,
                    TenantId: orgA.ToString(),
                    RunKind: "sweep",
                    Status: "completed",
                    BuildSummaries()
                )
            ),
            "payment_records LegalMin sweep ledger"
        );

        var guard = scope.ServiceProvider.GetRequiredService<IHostDeleteGuard>();
        var deleteExecuted = false;
        var outcome = await guard.ExecuteAsync(
            [RetainedRow.ForKey(_paymentRecordEntityId, orgA, paymentId)],
            _ =>
            {
                deleteExecuted = true;
                return Task.CompletedTask;
            },
            tenant: new TenantContext(orgA)
        );

        if (outcome != HostDeleteOutcome.Protected || deleteExecuted)
        {
            throw new InvalidOperationException(
                $"Expected LegalMin to protect payment_records row from host delete, got outcome={outcome}, deleteExecuted={deleteExecuted}."
            );
        }

        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
                SchemaName,
                "payment_records",
                [
                    RowExpectation.Present(
                        IdKey(paymentId),
                        TestSqlHelpers.Columns(("amount_pence", 12500))
                    ),
                ],
                strictRowCount: true
            ),
            "payment_records post-host-delete-guard under LegalMin"
        );
    }

    [Fact]
    public async Task RlsIsolatedTenantSweepAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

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

        await SeedTenantAsync(provider, orgA, context =>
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
        });

        await SeedTenantAsync(provider, orgB, context =>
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
        });

        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var result = await sweep.ExecuteAsync(
            RetentionSweepRequest.Tenanted(new TenantContext(orgA), _sweepAt)
        );
        LayerBExecutionHelper.EnsureNoEntityFailures(
            result.EntityFailures,
            "cases RLS isolated sweep"
        );

        var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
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
                strictRowCount: true
            ),
            "cases RLS tenant isolation post-state"
        );

        var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await ledgerJudge.VerifyRunAsync(
                SchemaName,
                new ExpectedRetentionRun(
                    result.SweepId,
                    TenantId: orgA.ToString(),
                    RunKind: "sweep",
                    Status: "completed",
                    BuildSummaries(casesAffected: 1, casesKeys: [orgADueCaseId.ToString()])
                )
            ),
            "cases RLS isolated sweep ledger"
        );
    }

    [Fact]
    public async Task SystemContextSweepsTenantlessAuditUnderRlsAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var dueAuditId = Guid.Parse("c5000000-0000-0000-0000-000000000101");
        var freshAuditId = Guid.Parse("c5000000-0000-0000-0000-000000000102");

        await using var provider = BuildServiceProvider(db, DefaultRules());

        await SeedInScopeAsync(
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
            }
        );

        await using var scope = provider.CreateAsyncScope();
        var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
        var result = await sweep.ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt));
        LayerBExecutionHelper.EnsureNoEntityFailures(
            result.EntityFailures,
            "system_audit_entries tenantless sweep"
        );

        var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
                SchemaName,
                "system_audit_entries",
                [
                    RowExpectation.Purged(IdKey(dueAuditId)),
                    RowExpectation.Present(
                        IdKey(freshAuditId),
                        TestSqlHelpers.Columns(("event_type", "schema.check"))
                    ),
                ],
                strictRowCount: true
            ),
            "system_audit_entries post-system-sweep state"
        );

        var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await ledgerJudge.VerifyRunAsync(
                SchemaName,
                new ExpectedRetentionRun(
                    result.SweepId,
                    TenantId: null,
                    RunKind: "sweep",
                    Status: "completed",
                    [
                        new ExpectedEntitySummary(
                            SystemAuditEntryEntityIdText,
                            "rls-system-audit",
                            "purge",
                            Affected: 1,
                            ExpectedRecordKeys: [dueAuditId.ToString()]
                        ),
                    ]
                )
            ),
            "system_audit_entries tenantless sweep ledger"
        );
    }

    [Fact]
    public async Task UnscopedTenantQueryReturnsZeroRowsUnderRlsAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var orgA = Guid.Parse("c6000000-0000-0000-0000-000000000001");
        var orgB = Guid.Parse("c6000000-0000-0000-0000-000000000002");

        await SeedTenantsAsync(db, orgA, orgB);

        await using var provider = BuildServiceProvider(db, DefaultRules());

        // Direct unscoped query as cohort_app_tenant (no app.current_organisation_id set)
        // sees 0 rows.
        await using (var unscopedScope = provider.CreateAsyncScope())
        {
            var tenantSource =
                unscopedScope.ServiceProvider.GetRequiredService<IRetentionTenantSource>();
            var unscopedTenants = await tenantSource.GetTenantsAsync();
            unscopedTenants.Should().BeEmpty();
        }

        // Tenant-scoped query sees only that tenant's own row.
        var executionScope = provider.GetRequiredService<IRetentionExecutionScope>();
        IReadOnlyList<TenantContext> tenantScopedTenants = [];
        await executionScope.RunAsync(new RetentionExecutionContext.Tenant(orgA), async () =>
        {
            await using var scope = provider.CreateAsyncScope();
            var tenantSource = scope.ServiceProvider.GetRequiredService<IRetentionTenantSource>();
            tenantScopedTenants = await tenantSource.GetTenantsAsync();
        });
        tenantScopedTenants.Select(t => t.Id).Should().Equal(orgA);

        // System-scoped query (TenantEnumeration) sees all seeded tenants.
        IReadOnlyList<TenantContext> systemTenants = [];
        await executionScope.RunAsync(
            new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration),
            async () =>
            {
                await using var scope = provider.CreateAsyncScope();
                var tenantSource =
                    scope.ServiceProvider.GetRequiredService<IRetentionTenantSource>();
                systemTenants = await tenantSource.GetTenantsAsync();
            }
        );
        systemTenants.Select(t => t.Id).Should().BeEquivalentTo([orgA, orgB]);
    }

    [Fact]
    public async Task WorkerDiscoversRlsProtectedTenantsAndSweepsEachTenantAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var orgA = Guid.Parse("c7000000-0000-0000-0000-000000000001");
        var orgB = Guid.Parse("c7000000-0000-0000-0000-000000000002");
        var orgADueCaseId = Guid.Parse("c7000000-0000-0000-0000-000000000101");
        var orgAFreshCaseId = Guid.Parse("c7000000-0000-0000-0000-000000000102");
        var orgBDueCaseId = Guid.Parse("c7000000-0000-0000-0000-000000000201");
        var orgBFreshCaseId = Guid.Parse("c7000000-0000-0000-0000-000000000202");
        var personA = Guid.Parse("c7000000-0000-0000-0000-000000000301");
        var personB = Guid.Parse("c7000000-0000-0000-0000-000000000302");

        await SeedTenantsAsync(db, orgA, orgB);

        var clock = new ObservableFakeTimeProvider(_sweepAt.AddMinutes(-5));
        await using var provider = BuildServiceProvider(
            db,
            DefaultRules(casesRule: new(RetentionPeriod.FromDays(90), RetentionStrategy.Purge)),
            timeProvider: clock,
            configureCohort: options => options.Schedule("0 0 * * *").TimeZone("UTC"),
            configureServices: services => services.AddCohortWorker()
        );

        await SeedTenantAsync(provider, orgA, context =>
        {
            context.Cases.AddRange(
                new CaseEntity
                {
                    Id = orgADueCaseId,
                    OrganisationId = orgA,
                    PersonId = personA,
                    Reference = "WORKER-A-DUE",
                    ClosedAt = _sweepAt.AddDays(-120),
                },
                new CaseEntity
                {
                    Id = orgAFreshCaseId,
                    OrganisationId = orgA,
                    PersonId = personA,
                    Reference = "WORKER-A-FRESH",
                    ClosedAt = _sweepAt.AddDays(-10),
                }
            );
        });

        await SeedTenantAsync(provider, orgB, context =>
        {
            context.Cases.AddRange(
                new CaseEntity
                {
                    Id = orgBDueCaseId,
                    OrganisationId = orgB,
                    PersonId = personB,
                    Reference = "WORKER-B-DUE",
                    ClosedAt = _sweepAt.AddDays(-120),
                },
                new CaseEntity
                {
                    Id = orgBFreshCaseId,
                    OrganisationId = orgB,
                    PersonId = personB,
                    Reference = "WORKER-B-FRESH",
                    ClosedAt = _sweepAt.AddDays(-10),
                }
            );
        });

        var worker = provider.GetServices<IHostedService>().Single();
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await clock.WaitForTimerRegistrationAsync(1, _workerTimeout);
            var timersBeforeTick = clock.TimerRegistrations;
            clock.Advance(TimeSpan.FromMinutes(6));
            await clock.WaitForTimerRegistrationAsync(timersBeforeTick + 1, _workerTimeout);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        var rlsScope = provider.GetRequiredService<PostgresRlsExecutionScope>();
        rlsScope
            .ObservedContexts.Should()
            .Contain(new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration));
        rlsScope.ObservedContexts.Should().Contain(new RetentionExecutionContext.Tenant(orgA));
        rlsScope.ObservedContexts.Should().Contain(new RetentionExecutionContext.Tenant(orgB));

        var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
        LayerBExecutionHelper.EnsureJudgeMatch(
            await tableJudge.VerifyAsync(
                SchemaName,
                "cases",
                [
                    RowExpectation.Purged(IdKey(orgADueCaseId)),
                    RowExpectation.Present(
                        IdKey(orgAFreshCaseId),
                        TestSqlHelpers.Columns(
                            ("organisation_id", orgA),
                            ("reference", "WORKER-A-FRESH")
                        )
                    ),
                    RowExpectation.Purged(IdKey(orgBDueCaseId)),
                    RowExpectation.Present(
                        IdKey(orgBFreshCaseId),
                        TestSqlHelpers.Columns(
                            ("organisation_id", orgB),
                            ("reference", "WORKER-B-FRESH")
                        )
                    ),
                ],
                strictRowCount: true
            ),
            "cases post-worker multi-tenant sweep under RLS"
        );
    }

    [Fact]
    public async Task CliDryRunDiscoversRlsProtectedTenantsWithoutAllowUnlistedTenantAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var orgA = Guid.Parse("c8000000-0000-0000-0000-000000000001");
        var orgB = Guid.Parse("c8000000-0000-0000-0000-000000000002");
        var orgADueCaseId = Guid.Parse("c8000000-0000-0000-0000-000000000101");
        var orgBDueCaseId = Guid.Parse("c8000000-0000-0000-0000-000000000201");
        var personA = Guid.Parse("c8000000-0000-0000-0000-000000000301");
        var personB = Guid.Parse("c8000000-0000-0000-0000-000000000302");

        await SeedTenantsAsync(db, orgA, orgB);

        await using var provider = BuildServiceProvider(
            db,
            DefaultRules(casesRule: new(RetentionPeriod.FromDays(90), RetentionStrategy.Purge))
        );

        await SeedTenantAsync(provider, orgA, context =>
        {
            context.Cases.Add(
                new CaseEntity
                {
                    Id = orgADueCaseId,
                    OrganisationId = orgA,
                    PersonId = personA,
                    Reference = "CLI-A-DUE",
                    ClosedAt = _sweepAt.AddDays(-120),
                }
            );
        });

        await SeedTenantAsync(provider, orgB, context =>
        {
            context.Cases.Add(
                new CaseEntity
                {
                    Id = orgBDueCaseId,
                    OrganisationId = orgB,
                    PersonId = personB,
                    Reference = "CLI-B-DUE",
                    ClosedAt = _sweepAt.AddDays(-120),
                }
            );
        });

        var host = new CliTestHost(provider);
        var rlsScope = provider.GetRequiredService<PostgresRlsExecutionScope>();

        // 1. cohort dry-run --all-tenants
        var allTenantsStdout = new StringWriter(CultureInfo.InvariantCulture);
        var allTenantsStderr = new StringWriter(CultureInfo.InvariantCulture);
        var previousExitCode = Environment.ExitCode;
        try
        {
            Environment.ExitCode = 0;
            var handled = await host.TryRunCohortCliAsync(
                ["cohort", "dry-run", "--all-tenants"],
                allTenantsStdout,
                allTenantsStderr,
                new StringReader(string.Empty)
            );

            handled.Should().BeTrue();
            Environment.ExitCode.Should().Be(0);
            allTenantsStderr.ToString().Should().BeEmpty();
            allTenantsStdout.ToString().Should().Contain(orgA.ToString());
            allTenantsStdout.ToString().Should().Contain(orgB.ToString());
            allTenantsStdout.ToString().Should().Contain("Dry run complete");
        }
        finally
        {
            Environment.ExitCode = previousExitCode;
        }

        // 2. cohort dry-run --tenant <id> (without --allow-unlisted-tenant)
        var singleTenantStdout = new StringWriter(CultureInfo.InvariantCulture);
        var singleTenantStderr = new StringWriter(CultureInfo.InvariantCulture);
        previousExitCode = Environment.ExitCode;
        try
        {
            Environment.ExitCode = 0;
            var handled = await host.TryRunCohortCliAsync(
                ["cohort", "dry-run", "--tenant", orgA.ToString()],
                singleTenantStdout,
                singleTenantStderr,
                new StringReader(string.Empty)
            );

            handled.Should().BeTrue();
            Environment.ExitCode.Should().Be(0);
            singleTenantStderr.ToString().Should().BeEmpty();
            singleTenantStdout.ToString().Should().Contain("CaseEntity");
            singleTenantStdout.ToString().Should().Contain("rls-cases");
            singleTenantStdout.ToString().Should().Contain("|           1 |");
            singleTenantStdout.ToString().Should().Contain("Dry run complete");
        }
        finally
        {
            Environment.ExitCode = previousExitCode;
        }

        rlsScope
            .ObservedContexts.Count(c =>
                c.Equals(
                    new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration)
                )
            )
            .Should()
            .BeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task ListActiveHoldsIsolatesTenantsUnderRlsAsync()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var orgA = Guid.Parse("c9000000-0000-0000-0000-000000000001");
        var orgB = Guid.Parse("c9000000-0000-0000-0000-000000000002");
        var orgACaseId = Guid.Parse("c9000000-0000-0000-0000-000000000101");
        var orgBCaseId = Guid.Parse("c9000000-0000-0000-0000-000000000201");
        var personA = Guid.Parse("c9000000-0000-0000-0000-000000000301");
        var personB = Guid.Parse("c9000000-0000-0000-0000-000000000302");
        var holdAId = Guid.Parse("c9000000-0000-0000-0000-000000000401");
        var holdBId = Guid.Parse("c9000000-0000-0000-0000-000000000402");

        await using var provider = BuildServiceProvider(db, DefaultRules());

        await SeedTenantAsync(provider, orgA, context =>
        {
            context.Cases.Add(
                new CaseEntity
                {
                    Id = orgACaseId,
                    OrganisationId = orgA,
                    PersonId = personA,
                    Reference = "HOLD-A-001",
                    ClosedAt = _sweepAt.AddDays(-120),
                }
            );
        });

        await SeedTenantAsync(provider, orgB, context =>
        {
            context.Cases.Add(
                new CaseEntity
                {
                    Id = orgBCaseId,
                    OrganisationId = orgB,
                    PersonId = personB,
                    Reference = "HOLD-B-001",
                    ClosedAt = _sweepAt.AddDays(-120),
                }
            );
        });

        await using var scope = provider.CreateAsyncScope();
        var holds = scope.ServiceProvider.GetRequiredService<IRetentionHolds>();

        var orgARow = RetainedRow.ForKey(_caseEntityId, orgA, orgACaseId);
        var orgBRow = RetainedRow.ForKey(_caseEntityId, orgB, orgBCaseId);

        (await holds.PlaceAsync(new PlaceHoldRequest(holdAId, orgARow, "Tenant A litigation hold")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        (await holds.PlaceAsync(new PlaceHoldRequest(holdBId, orgBRow, "Tenant B litigation hold")))
            .Should()
            .Be(PlaceHoldOutcome.Placed);

        // Tenant A sees its own active hold and cannot see Tenant B's hold.
        var tenantAHolds = await holds.ListActiveAsync(orgARow);
        tenantAHolds.Should().ContainSingle();
        tenantAHolds[0].HoldId.Should().Be(holdAId);
        tenantAHolds[0].Reason.Should().Be("Tenant A litigation hold");
        tenantAHolds[0].Row.Should().Be(orgARow);
        tenantAHolds[0].CreatedAt.Should().Be(_sweepAt);
        tenantAHolds[0].ExpiresAt.Should().BeNull();

        var tenantALookingAtB = await holds.ListActiveAsync(
            RetainedRow.ForKey(_caseEntityId, orgA, orgBCaseId)
        );
        tenantALookingAtB.Should().BeEmpty();

        // Tenant B sees its own active hold and cannot see Tenant A's hold.
        var tenantBHolds = await holds.ListActiveAsync(orgBRow);
        tenantBHolds.Should().ContainSingle();
        tenantBHolds[0].HoldId.Should().Be(holdBId);
        tenantBHolds[0].Reason.Should().Be("Tenant B litigation hold");

        var tenantBLookingAtA = await holds.ListActiveAsync(
            RetainedRow.ForKey(_caseEntityId, orgB, orgACaseId)
        );
        tenantBLookingAtA.Should().BeEmpty();
    }

    private static ServiceProvider BuildServiceProvider(
        TestPostgresDatabase database,
        IReadOnlyDictionary<string, RetentionRule?> rules,
        TimeProvider? timeProvider = null,
        Action<CohortOptionsBuilder>? configureCohort = null,
        Action<IServiceCollection>? configureServices = null
    )
    {
        var rlsScope = new PostgresRlsExecutionScope(
            database.TenantRoleConnectionString,
            database.SystemRoleConnectionString
        );
        var interceptor = new RlsSessionConnectionInterceptor(rlsScope);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(timeProvider ?? new FakeTimeProvider(_sweepAt));
        services.AddSingleton(rlsScope);
        services.AddSingleton<IRetentionExecutionScope>(rlsScope);
        services.AddSingleton<IRetentionRuleProvider>(new StaticRuleProvider(rules));
        services.AddScoped<IRetentionTenantSource, EfRlsTenantSource>();
        services.AddDbContext<RlsMultiTenantDbContext>(options =>
            options.UseNpgsql(database.TenantRoleConnectionString).AddInterceptors(interceptor)
        );
        services.AddCohort<RlsMultiTenantDbContext>(options =>
        {
            options.MultiTenant("OrganisationId").Anonymise("AnonymisedAt");
            configureCohort?.Invoke(options);
        });
        configureServices?.Invoke(services);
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
            ["rls-cases"] = casesRule ?? new(RetentionPeriod.FromYears(6), RetentionStrategy.Purge),
            ["rls-case-notes"] = caseNotesRule
                ?? new(RetentionPeriod.FromDays(90), RetentionStrategy.Anonymise),
            ["rls-payment-records"] = paymentRecordsRule
                ?? new(
                    RetentionPeriod.FromYears(6),
                    RetentionStrategy.Purge,
                    LegalMin: RetentionPeriod.FromYears(6)
                ),
            ["rls-system-audit"] = systemAuditRule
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
                "rls-cases",
                "purge",
                Affected: casesAffected,
                NullAnchor: casesNullAnchor,
                ExpectedRecordKeys: casesKeys
            ),
            new ExpectedEntitySummary(
                CaseNoteEntityIdText,
                "rls-case-notes",
                "anonymise",
                Affected: caseNotesAffected,
                ExpectedRecordKeys: caseNotesKeys
            ),
            new ExpectedEntitySummary(
                PaymentRecordEntityIdText,
                "rls-payment-records",
                "purge",
                Affected: paymentRecordsAffected
            ),
        ];

    private static async Task SeedTenantsAsync(
        TestPostgresDatabase database,
        params Guid[] tenantIds
    )
    {
        await using var connection = new NpgsqlConnection(database.AdminConnectionString);
        await connection.OpenAsync();
        foreach (var tenantId in tenantIds)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO public.tenants (id) VALUES (@id);",
                connection
            );
            command.Parameters.AddWithValue("id", tenantId);
            await command.ExecuteNonQueryAsync();
        }
    }

    private static Task SeedTenantAsync(
        ServiceProvider provider,
        Guid organisationId,
        Action<RlsMultiTenantDbContext> seed
    ) => SeedInScopeAsync(provider, new RetentionExecutionContext.Tenant(organisationId), seed);

    private static async Task SeedInScopeAsync(
        ServiceProvider provider,
        RetentionExecutionContext executionContext,
        Action<RlsMultiTenantDbContext> seed
    )
    {
        var executionScope = provider.GetRequiredService<IRetentionExecutionScope>();
        await executionScope.RunAsync(executionContext, async () =>
        {
            await using var scope = provider.CreateAsyncScope();
            var context = scope.ServiceProvider.GetRequiredService<RlsMultiTenantDbContext>();
            seed(context);
            await context.SaveChangesAsync();
        });
    }

    private static Dictionary<string, object?> IdKey(Guid id) => TestSqlHelpers.Columns(("id", id));

    private sealed record ActiveRlsSession(string ConnectionString, Guid? OrganisationId);

    private sealed class PostgresRlsExecutionScope(
        string tenantRoleConnectionString,
        string systemRoleConnectionString
    ) : IRetentionExecutionScope
    {
        private readonly AsyncLocal<ActiveRlsSession?> _current = new();
        private readonly ConcurrentQueue<RetentionExecutionContext> _observedContexts = new();

        public IReadOnlyCollection<RetentionExecutionContext> ObservedContexts => _observedContexts;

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

            _observedContexts.Enqueue(context);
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
                await work();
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
            );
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
                );
            }

            return await base.ConnectionClosingAsync(connection, eventData, result);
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
            await command.ExecuteNonQueryAsync(cancellationToken);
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

    private sealed class EfRlsTenantSource(RlsMultiTenantDbContext context) : IRetentionTenantSource
    {
        public async Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
            CancellationToken cancellationToken = default
        )
        {
            var ids = await context
                .Tenants.AsNoTracking()
                .OrderBy(t => t.Id)
                .Select(t => t.Id)
                .ToListAsync(cancellationToken);
            return ids.Select(id => new TenantContext(id)).ToList();
        }
    }

    private sealed class CliTestHost(IServiceProvider services) : IHost
    {
        public IServiceProvider Services => services;

        public Task StartAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public void Dispose() { }
    }

    private sealed class RlsMultiTenantDbContext(DbContextOptions<RlsMultiTenantDbContext> options)
        : DbContext(options)
    {
        public DbSet<TenantEntity> Tenants => Set<TenantEntity>();

        public DbSet<CaseEntity> Cases => Set<CaseEntity>();

        public DbSet<CaseNoteEntity> CaseNotes => Set<CaseNoteEntity>();

        public DbSet<PaymentRecordEntity> PaymentRecords => Set<PaymentRecordEntity>();

        public DbSet<SystemAuditEntryEntity> SystemAuditEntries => Set<SystemAuditEntryEntity>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TenantEntity>(entity =>
            {
                entity.ToTable("tenants", SchemaName);
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).HasColumnName("id");
            });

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

            modelBuilder.ConfigureCohortTables();
        }
    }

    [ExemptFromRetention("Tenant registry table")]
    private sealed class TenantEntity
    {
        public Guid Id { get; set; }
    }

    [Retain("rls-cases", nameof(ClosedAt))]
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

    [Retain("rls-case-notes", nameof(CreatedAt))]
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

    [Retain("rls-payment-records", nameof(RecordedAt))]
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

    [Retain("rls-system-audit", nameof(RecordedAt))]
    [RetentionEntityId(SystemAuditEntryEntityIdText)]
    [RetentionTenantless]
    private sealed class SystemAuditEntryEntity
    {
        public Guid Id { get; set; }

        public string EventType { get; set; } = string.Empty;

        public DateTimeOffset RecordedAt { get; set; }
    }
}
