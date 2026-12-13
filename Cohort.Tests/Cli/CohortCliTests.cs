using System.Globalization;
using System.Text.Json;
using Cohort.Application;
using Cohort.Cli;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Tests.Support;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Cohort.Tests.Cli;

public sealed class CohortCliTests
{
    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly Guid _tenantOneId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid _tenantTwoId = Guid.Parse("22222222-2222-2222-2222-222222222222");
    private static readonly Guid _tenantThreeId = Guid.Parse(
        "33333333-3333-3333-3333-333333333333"
    );
    private static readonly Guid _unlistedTenantId = Guid.Parse(
        "99999999-9999-9999-9999-999999999999"
    );

    [Fact]
    public async Task TryRunCohortCliAsync_validates_null_arguments()
    {
        IHost? nullHost = null;
        var host = new FakeHost(new ServiceCollection().BuildServiceProvider());

        var actHost = () => nullHost!.TryRunCohortCliAsync([]);
        await actHost.Should().ThrowAsync<ArgumentNullException>().WithParameterName("host");

        var actArgs = () => host.TryRunCohortCliAsync(null!);
        await actArgs.Should().ThrowAsync<ArgumentNullException>().WithParameterName("args");
    }

    [Theory]
    [InlineData]
    [InlineData("--urls", "http://localhost:5000")]
    [InlineData("migrate", "--dry-run")]
    public async Task TryRunCohortCliAsync_returns_false_for_non_cohort_args_without_touching_services_or_output(
        params string[] args
    )
    {
        var host = new FakeHost(new ThrowingServiceProvider());
        var stdout = new StringWriter(CultureInfo.InvariantCulture);
        var stderr = new StringWriter(CultureInfo.InvariantCulture);

        var handled = await host.TryRunCohortCliAsync(args, stdout, stderr, new StringReader(""));

        handled.Should().BeFalse();
        stdout.ToString().Should().BeEmpty();
        stderr.ToString().Should().BeEmpty();
    }

    [Fact]
    public async Task TryRunCohortCliAsync_returns_true_for_cohort_args_case_insensitively()
    {
        var preview = new FakeRetentionPreview();
        await using var provider = BuildSingleTenantProvider(preview: preview);
        var host = new FakeHost(provider);
        var stdout = new StringWriter(CultureInfo.InvariantCulture);
        var stderr = new StringWriter(CultureInfo.InvariantCulture);

        var handled = await host.TryRunCohortCliAsync(
            ["COHORT", "dry-run"],
            stdout,
            stderr,
            new StringReader("")
        );

        handled.Should().BeTrue();
        stderr.ToString().Should().BeEmpty();
        stdout.ToString().Should().Contain("(no retained entities matched)");
        preview.SweepCalls.Should().ContainSingle();
    }

    [Theory]
    [InlineData]
    [InlineData("other", "dry-run")]
    public async Task RunAsync_returns_null_for_empty_and_non_cohort_args(params string[] args)
    {
        var stdout = new StringWriter(CultureInfo.InvariantCulture);
        var stderr = new StringWriter(CultureInfo.InvariantCulture);

        var exitCode = await CohortCliRunner.RunAsync(
            new ThrowingServiceProvider(),
            args,
            stdout,
            stderr,
            new StringReader("")
        );

        exitCode.Should().BeNull();
        stdout.ToString().Should().BeEmpty();
        stderr.ToString().Should().BeEmpty();
    }

    [Fact]
    public async Task DryRun_single_tenant_renders_aligned_preview_table_caveats_banner_and_never_executes_sweep()
    {
        var preview = new FakeRetentionPreview
        {
            SweepHandler = (_, _) =>
                new RetentionPreviewResult(
                    _asOf,
                    [
                        new EntityPreviewCount(
                            typeof(SampleRecord),
                            "orders",
                            null,
                            RetentionStrategy.Purge,
                            WouldAffect: 12,
                            HeldCount: 3,
                            CurrentlyBlockedCount: 4,
                            SkippedCount: 5,
                            NullAnchorCount: 6,
                            RetainedCount: 78
                        ),
                    ],
                    [],
                    [
                        "Snapshot reflects point-in-time reads without row locks.",
                        "Restricting foreign keys on child tables may block live deletes.",
                    ]
                ),
        };
        var sweep = new FakeRetentionSweep();
        await using var provider = BuildSingleTenantProvider(preview: preview, sweep: sweep);

        var (exitCode, stdout, stderr) = await RunCliAsync(provider, ["cohort", "dry-run"]);

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        sweep.Calls.Should().BeEmpty();
        preview
            .SweepCalls.Should()
            .ContainSingle()
            .Which.Request.Should()
            .BeOfType<RetentionSweepRequest.UntenantedRequest>();

        var lines = SplitLines(stdout);
        lines[0]
            .Should()
            .Be(
                "Entity       | Category | Strategy | WouldAffect | Held | Blocked | Skipped | NullAnchor | Retained"
            );
        lines[1]
            .Should()
            .Be(
                "-------------+----------+----------+-------------+------+---------+---------+------------+---------"
            );
        lines[2]
            .Should()
            .Be(
                "SampleRecord | orders   | Purge    |          12 |    3 |       4 |       5 |          6 |       78"
            );
        lines[3].Should().BeEmpty();
        lines[4].Should().Be("WARNING / CAVEATS");
        lines[5].Should().Be("- Snapshot reflects point-in-time reads without row locks.");
        lines[6].Should().Be("- Restricting foreign keys on child tables may block live deletes.");
        lines[7]
            .Should()
            .Be("Dry run complete. No rows were modified. Re-run with --apply to execute.");
    }

    [Fact]
    public async Task DryRun_single_tenant_with_empty_counts_prints_empty_notice_and_omits_caveats_when_none()
    {
        var preview = new FakeRetentionPreview();
        await using var provider = BuildSingleTenantProvider(preview: preview);

        var (exitCode, stdout, stderr) = await RunCliAsync(provider, ["cohort", "dry-run"]);

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        stdout.Should().Contain("(no retained entities matched)");
        stdout.Should().NotContain("WARNING / CAVEATS");
        stdout
            .Should()
            .Contain("Dry run complete. No rows were modified. Re-run with --apply to execute.");
    }

    [Theory]
    [InlineData("n\n")]
    [InlineData("\n")]
    [InlineData("no\n")]
    public async Task DryRun_apply_aborts_without_executing_when_declined_or_empty_line(
        string input
    )
    {
        var preview = new FakeRetentionPreview();
        var sweep = new FakeRetentionSweep();
        await using var provider = BuildSingleTenantProvider(preview: preview, sweep: sweep);

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--apply"],
            stdinText: input
        );

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        sweep.Calls.Should().BeEmpty();
        stdout.Should().Contain("Proceed with live execution? [y/N]: ");
        stdout.Should().Contain("Aborted. No rows were modified.");
    }

    [Fact]
    public async Task DryRun_apply_aborts_without_executing_on_eof_stdin()
    {
        var preview = new FakeRetentionPreview();
        var sweep = new FakeRetentionSweep();
        await using var provider = BuildSingleTenantProvider(preview: preview, sweep: sweep);

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--apply"],
            stdinText: string.Empty
        );

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        sweep.Calls.Should().BeEmpty();
        stdout.Should().Contain("Proceed with live execution? [y/N]: ");
        stdout
            .Should()
            .Contain(
                "Aborted (non-interactive stdin; pass --yes to skip confirmation). No rows were modified."
            );
    }

    [Theory]
    [InlineData("y\n")]
    [InlineData("YES\n")]
    public async Task DryRun_apply_executes_live_sweep_on_confirmation_and_renders_live_table(
        string input
    )
    {
        var preview = new FakeRetentionPreview();
        var sweep = new FakeRetentionSweep
        {
            Handler = (_, _) =>
                new RetentionSweepResult(
                    Guid.NewGuid(),
                    _asOf,
                    _asOf.AddSeconds(1),
                    [
                        new EntitySweepCount(
                            typeof(SampleRecord),
                            "orders",
                            null,
                            RetentionStrategy.Purge,
                            Affected: 11,
                            HeldCount: 2,
                            SkippedCount: 4,
                            NullAnchorCount: 5,
                            RetainedCount: 6,
                            DeferredCount: 7,
                            BlockedCount: 3
                        ),
                    ],
                    []
                ),
        };
        await using var provider = BuildSingleTenantProvider(preview: preview, sweep: sweep);

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--apply"],
            stdinText: input
        );

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        sweep.Calls.Should().ContainSingle();
        stdout.Should().Contain("Proceed with live execution? [y/N]: ");
        stdout
            .Should()
            .Contain(
                "Entity       | Category | Strategy | Affected | Held | Blocked | Skipped | NullAnchor | Retained | Deferred"
            );
        stdout
            .Should()
            .Contain(
                "SampleRecord | orders   | Purge    |       11 |    2 |       3 |       4 |          5 |        6 |        7"
            );
    }

    [Fact]
    public async Task DryRun_apply_with_yes_skips_prompt_and_executes_live_sweep()
    {
        var preview = new FakeRetentionPreview();
        var sweep = new FakeRetentionSweep();
        await using var provider = BuildSingleTenantProvider(preview: preview, sweep: sweep);

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--apply", "--yes"],
            stdinText: string.Empty
        );

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        sweep.Calls.Should().ContainSingle();
        stdout.Should().NotContain("Proceed with live execution? [y/N]: ");
    }

    [Theory]
    [InlineData("dry-run")]
    [InlineData("dry-run", "--all-tenants")]
    public async Task DryRun_multi_tenant_enumerates_in_fresh_scopes_deduplicates_caveats_and_omits_tenantless_when_none(
        params string[] subArgs
    )
    {
        var preview = new FakeRetentionPreview
        {
            SweepHandler = (req, _) =>
            {
                var tenantId = (req as RetentionSweepRequest.TenantedRequest)?.Tenant.Id;
                var caveats =
                    tenantId == _tenantOneId
                        ? new[] { "caveat-A", "caveat-B" }
                        : new[] { "caveat-B", "caveat-C" };
                return new RetentionPreviewResult(_asOf, [], [], caveats);
            },
        };
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: tenantSource
        );

        var (exitCode, stdout, stderr) = await RunCliAsync(provider, ["cohort", .. subArgs]);

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        preview.SweepCalls.Should().HaveCount(2);
        preview
            .SweepCalls.Select(c => c.ScopeId)
            .Distinct()
            .Should()
            .HaveCount(2, "each tenant preview must run in its own DI scope");
        preview
            .SweepCalls.Select(c => ((RetentionSweepRequest.TenantedRequest)c.Request).Tenant.Id)
            .Should()
            .Equal(_tenantOneId, _tenantTwoId);

        stdout.Should().Contain($"Tenant: {_tenantOneId}");
        stdout.Should().Contain($"Tenant: {_tenantTwoId}");
        stdout.Should().NotContain("Tenantless");

        var caveatLines = SplitLines(stdout)
            .Where(l => l.StartsWith("- ", StringComparison.Ordinal));
        caveatLines.Should().Equal("- caveat-A", "- caveat-B", "- caveat-C");
    }

    [Fact]
    public async Task DryRun_all_tenants_appends_untenanted_pass_when_tenantless_entities_exist()
    {
        var preview = new FakeRetentionPreview();
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        await using var provider = BuildMultiTenantProvider<WithTenantlessDbContext>(
            preview: preview,
            tenantSource: tenantSource
        );

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--all-tenants"]
        );

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        preview.SweepCalls.Should().HaveCount(3);
        preview
            .SweepCalls.Select(c => c.ScopeId)
            .Distinct()
            .Should()
            .HaveCount(3, "each tenant and tenantless pass runs in a fresh DI scope");
        preview.SweepCalls[2].Request.Should().BeOfType<RetentionSweepRequest.UntenantedRequest>();
        stdout.Should().Contain("Tenantless");
    }

    [Fact]
    public async Task DryRun_all_tenants_apply_previews_all_tenants_before_prompting_once()
    {
        var preview = new FakeRetentionPreview();
        var sweep = new FakeRetentionSweep();
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            sweep: sweep,
            tenantSource: tenantSource
        );

        var previewCountAtPrompt = -1;
        var promptReads = 0;
        var stdin = new ObservingTextReader(() =>
        {
            promptReads++;
            previewCountAtPrompt = preview.SweepCalls.Count;
            return "y";
        });

        var stdout = new StringWriter(CultureInfo.InvariantCulture);
        var stderr = new StringWriter(CultureInfo.InvariantCulture);
        var exitCode = await CohortCliRunner.RunAsync(
            provider,
            ["cohort", "dry-run", "--all-tenants", "--apply"],
            stdout,
            stderr,
            stdin
        );

        exitCode.Should().Be(0);
        stderr.ToString().Should().BeEmpty();
        promptReads.Should().Be(1);
        previewCountAtPrompt
            .Should()
            .Be(2, "all tenant previews must finish before prompting once for --apply");
        sweep.Calls.Should().HaveCount(2);
        sweep.Calls.Select(c => c.ScopeId).Distinct().Should().HaveCount(2);
        sweep
            .Calls.Select(c => c.ScopeId)
            .Should()
            .NotIntersectWith(preview.SweepCalls.Select(c => c.ScopeId));
    }

    [Fact]
    public async Task DryRun_all_tenants_continues_remaining_tenants_on_entity_failures_and_null_tenant()
    {
        var preview = new FakeRetentionPreview
        {
            SweepHandler = (req, _) =>
            {
                var tenantId = ((RetentionSweepRequest.TenantedRequest)req).Tenant.Id;
                return tenantId == _tenantOneId
                    ? new RetentionPreviewResult(_asOf, [], ["Orders preview failed"], [])
                    : new RetentionPreviewResult(
                        _asOf,
                        [
                            new EntityPreviewCount(
                                typeof(SampleRecord),
                                "orders",
                                tenantId,
                                RetentionStrategy.Purge,
                                2,
                                0,
                                0,
                                0,
                                0,
                                5
                            ),
                        ],
                        [],
                        []
                    );
            },
        };
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            null!,
            new TenantContext(_tenantTwoId),
        ]);
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: tenantSource
        );

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--all-tenants"]
        );

        exitCode.Should().Be(1);
        preview.SweepCalls.Should().HaveCount(2);
        stderr.Should().Contain("null TenantContext");
        stderr.Should().Contain($"[tenant '{_tenantOneId}'] Orders preview failed");
        stdout.Should().Contain($"Tenant: {_tenantTwoId}");
        stdout.Should().Contain("SampleRecord");
        stdout.Should().NotContain("Dry run complete");
    }

    [Fact]
    public async Task DryRun_tenant_preserves_jurisdiction_and_tags_from_source_and_overlays_explicit_overrides()
    {
        var preview = new FakeRetentionPreview();
        var tenantSource = new FakeTenantSource([
            new TenantContext(
                _tenantOneId,
                "UK",
                new Dictionary<string, string> { ["tier"] = "enterprise", ["region"] = "eu" }
            ),
        ]);
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: tenantSource
        );

        var (exit1, _, stderr1) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--tenant", _tenantOneId.ToString()]
        );

        exit1.Should().Be(0);
        stderr1.Should().BeEmpty();
        var firstTenant = (
            (RetentionSweepRequest.TenantedRequest)preview.SweepCalls[0].Request
        ).Tenant;
        firstTenant.Id.Should().Be(_tenantOneId);
        firstTenant.Jurisdiction.Should().Be("UK");
        firstTenant.Tags.Should().Contain("tier", "enterprise").And.Contain("region", "eu");

        var (exit2, _, stderr2) = await RunCliAsync(
            provider,
            [
                "cohort",
                "dry-run",
                "--tenant",
                _tenantOneId.ToString(),
                "--jurisdiction",
                "DE",
                "--tag",
                "tier=custom",
                "--tag",
                "extra=1",
            ]
        );

        exit2.Should().Be(0);
        stderr2.Should().BeEmpty();
        var secondTenant = (
            (RetentionSweepRequest.TenantedRequest)preview.SweepCalls[1].Request
        ).Tenant;
        secondTenant.Jurisdiction.Should().Be("DE");
        secondTenant
            .Tags.Should()
            .Contain("tier", "custom")
            .And.Contain("region", "eu")
            .And.Contain("extra", "1");
    }

    [Fact]
    public async Task DryRun_tenant_rejects_unlisted_tenant_unless_allow_unlisted_or_override_is_supplied()
    {
        var preview = new FakeRetentionPreview();
        var tenantSource = new FakeTenantSource([new TenantContext(_tenantOneId)]);
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: tenantSource
        );

        var (rejectedExit, rejectedOut, rejectedErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--tenant", _unlistedTenantId.ToString()]
        );
        rejectedExit.Should().Be(1);
        rejectedOut.Should().NotContain("Dry run complete");
        rejectedErr.Should().Contain(_unlistedTenantId.ToString());
        preview.SweepCalls.Should().BeEmpty();

        var (allowedExit, _, allowedErr) = await RunCliAsync(
            provider,
            [
                "cohort",
                "dry-run",
                "--tenant",
                _unlistedTenantId.ToString(),
                "--allow-unlisted-tenant",
            ]
        );
        allowedExit.Should().Be(0);
        allowedErr.Should().BeEmpty();
        ((RetentionSweepRequest.TenantedRequest)preview.SweepCalls[0].Request)
            .Tenant.Id.Should()
            .Be(_unlistedTenantId);

        var (tagOnlyExit, _, tagOnlyErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--tenant", _unlistedTenantId.ToString(), "--tag", "env=staging"]
        );
        tagOnlyExit.Should().Be(0);
        tagOnlyErr.Should().BeEmpty();
        var tagOnlyTenant = (
            (RetentionSweepRequest.TenantedRequest)preview.SweepCalls[1].Request
        ).Tenant;
        tagOnlyTenant.Id.Should().Be(_unlistedTenantId);
        tagOnlyTenant.Jurisdiction.Should().BeNull();
        tagOnlyTenant.Tags.Should().Contain("env", "staging");
    }

    [Fact]
    public async Task DryRun_tenant_without_tenant_source_constructs_context_with_optional_jurisdiction_and_tags()
    {
        var preview = new FakeRetentionPreview();
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: null
        );

        var (exit1, _, stderr1) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--tenant", _tenantOneId.ToString()]
        );
        exit1.Should().Be(0);
        stderr1.Should().BeEmpty();
        var plainTenant = (
            (RetentionSweepRequest.TenantedRequest)preview.SweepCalls[0].Request
        ).Tenant;
        plainTenant.Id.Should().Be(_tenantOneId);
        plainTenant.Jurisdiction.Should().BeNull();
        plainTenant.Tags.Should().BeEmpty();

        var (exit2, _, stderr2) = await RunCliAsync(
            provider,
            [
                "cohort",
                "dry-run",
                "--tenant",
                _tenantTwoId.ToString(),
                "--jurisdiction",
                "FR",
                "--tag",
                "plan=pro",
                "--tag",
                "region=west",
            ]
        );
        exit2.Should().Be(0);
        stderr2.Should().BeEmpty();
        var overriddenTenant = (
            (RetentionSweepRequest.TenantedRequest)preview.SweepCalls[1].Request
        ).Tenant;
        overriddenTenant.Id.Should().Be(_tenantTwoId);
        overriddenTenant.Jurisdiction.Should().Be("FR");
        overriddenTenant.Tags.Should().Contain("plan", "pro").And.Contain("region", "west");
    }

    [Fact]
    public async Task Erasure_single_tenant_previews_confirms_and_prints_erasure_complete_true_and_false()
    {
        var preview = new FakeRetentionPreview();
        var completeFlag = true;
        var erasure = new FakeRetentionErasure
        {
            Handler = (req, _) =>
                new ErasureResult(
                    Guid.NewGuid(),
                    _asOf,
                    _asOf.AddSeconds(1),
                    req.Scope,
                    [],
                    [],
                    completeFlag
                ),
        };
        await using var provider = BuildSingleTenantProvider(preview: preview, erasure: erasure);

        var (previewExit, previewOut, previewErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-42"]
        );
        previewExit.Should().Be(0);
        previewErr.Should().BeEmpty();
        previewOut
            .Should()
            .Contain("Dry run complete. No rows were modified. Re-run with --apply to execute.");
        erasure.Calls.Should().BeEmpty();
        var previewReq = preview
            .ErasureCalls.Should()
            .ContainSingle()
            .Which.Request.Should()
            .BeOfType<RetentionErasureRequest.UntenantedRequest>()
            .Subject;
        previewReq.Scope.Should().Be(ErasureScope.For("user", "u-42"));

        var (declinedExit, declinedOut, _) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-42", "--apply"],
            stdinText: "n\n"
        );
        declinedExit.Should().Be(0);
        declinedOut.Should().Contain("Aborted. No rows were modified.");
        erasure.Calls.Should().BeEmpty();

        var (applyTrueExit, applyTrueOut, applyTrueErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-42", "--apply"],
            stdinText: "y\n"
        );
        applyTrueExit.Should().Be(0);
        applyTrueErr.Should().BeEmpty();
        applyTrueOut.Should().Contain("Erasure complete: true");
        erasure.Calls.Should().ContainSingle();

        completeFlag = false;
        var (applyFalseExit, applyFalseOut, applyFalseErr) = await RunCliAsync(
            provider,
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-42",
                "--apply",
                "--yes",
            ]
        );
        applyFalseExit.Should().Be(0);
        applyFalseErr.Should().BeEmpty();
        applyFalseOut.Should().Contain("Erasure complete: false");
    }

    [Fact]
    public async Task Erasure_enforces_tenant_or_untenanted_in_multi_tenant_and_rejects_both_in_single_tenant()
    {
        var multiPreview = new FakeRetentionPreview();
        await using var multiProvider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: multiPreview,
            tenantSource: null
        );

        var (missingScopeExit, _, missingScopeErr) = await RunCliAsync(
            multiProvider,
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1"]
        );
        missingScopeExit.Should().Be(1);
        missingScopeErr.Should().Contain("--tenant").And.Contain("--untenanted");

        var (bothScopeExit, _, bothScopeErr) = await RunCliAsync(
            multiProvider,
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--tenant",
                _tenantOneId.ToString(),
                "--untenanted",
            ]
        );
        bothScopeExit.Should().Be(1);
        bothScopeErr.Should().Contain("mutually exclusive");

        var (untenantedExit, _, untenantedErr) = await RunCliAsync(
            multiProvider,
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1", "--untenanted"]
        );
        untenantedExit.Should().Be(0);
        untenantedErr.Should().BeEmpty();
        multiPreview
            .ErasureCalls[0]
            .Request.Should()
            .BeOfType<RetentionErasureRequest.UntenantedRequest>();

        var (tenantedExit, _, tenantedErr) = await RunCliAsync(
            multiProvider,
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--tenant",
                _tenantOneId.ToString(),
            ]
        );
        tenantedExit.Should().Be(0);
        tenantedErr.Should().BeEmpty();
        multiPreview
            .ErasureCalls[1]
            .Request.Should()
            .BeOfType<RetentionErasureRequest.TenantedRequest>()
            .Which.Tenant.Id.Should()
            .Be(_tenantOneId);

        var singlePreview = new FakeRetentionPreview();
        await using var singleProvider = BuildSingleTenantProvider(preview: singlePreview);

        var (singleTenantFlagExit, _, singleTenantFlagErr) = await RunCliAsync(
            singleProvider,
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--tenant",
                _tenantOneId.ToString(),
            ]
        );
        singleTenantFlagExit.Should().Be(1);
        singleTenantFlagErr.Should().Contain("SingleTenant");

        var (singleUntenantedExit, _, singleUntenantedErr) = await RunCliAsync(
            singleProvider,
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1", "--untenanted"]
        );
        singleUntenantedExit.Should().Be(1);
        singleUntenantedErr.Should().Contain("SingleTenant");
        singlePreview.ErasureCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task DryRun_rejects_invalid_conflicting_and_misplaced_flags()
    {
        var singlePreview = new FakeRetentionPreview();
        await using var singleProvider = BuildSingleTenantProvider(preview: singlePreview);

        var singleCases = new string[][]
        {
            ["cohort", "dry-run", "--unknown-flag"],
            ["cohort", "dry-run", "--tenant", _tenantOneId.ToString()],
            ["cohort", "dry-run", "--all-tenants"],
            ["cohort", "dry-run", "--allow-unlisted-tenant"],
            ["cohort", "dry-run", "--jurisdiction", "UK"],
            ["cohort", "dry-run", "--tag", "a=1"],
            ["cohort", "dry-run", "--tag", "noequals"],
            ["cohort", "dry-run", "--tag", "=missingkey"],
            ["cohort", "dry-run", "--tag", "   =blankkey"],
        };

        foreach (var args in singleCases)
        {
            var (exitCode, _, stderr) = await RunCliAsync(singleProvider, args);
            exitCode.Should().NotBe(0, $"args '{string.Join(' ', args)}' should fail");
            stderr.Should().NotBeNullOrWhiteSpace();
        }

        singlePreview.SweepCalls.Should().BeEmpty();

        var multiPreview = new FakeRetentionPreview();
        await using var multiProvider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: multiPreview,
            tenantSource: new FakeTenantSource([])
        );

        var multiCases = new string[][]
        {
            ["cohort", "dry-run", "--tenant", _tenantOneId.ToString(), "--all-tenants"],
            ["cohort", "dry-run", "--allow-unlisted-tenant"],
            ["cohort", "dry-run", "--jurisdiction", "UK"],
            ["cohort", "dry-run", "--tag", "k=v"],
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--untenanted",
                "--allow-unlisted-tenant",
            ],
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--untenanted",
                "--jurisdiction",
                "UK",
            ],
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--untenanted",
                "--tag",
                "k=v",
            ],
        };

        foreach (var args in multiCases)
        {
            var (exitCode, _, stderr) = await RunCliAsync(multiProvider, args);
            exitCode.Should().NotBe(0, $"args '{string.Join(' ', args)}' should fail");
            stderr.Should().NotBeNullOrWhiteSpace();
        }

        multiPreview.SweepCalls.Should().BeEmpty();
        multiPreview.ErasureCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task DryRun_parses_explicit_utc_and_offset_at_and_rejects_bare_timestamps()
    {
        var preview = new FakeRetentionPreview();
        await using var provider = BuildSingleTenantProvider(preview: preview);

        var validCases = new (string Raw, DateTimeOffset Expected)[]
        {
            ("2026-06-15T14:00:00Z", new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.Zero)),
            ("2026-06-15T14:00:00z", new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.Zero)),
            (
                "2026-06-15T14:00:00+02:00",
                new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.FromHours(2))
            ),
            (
                "2026-06-15T14:00:00-0500",
                new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.FromHours(-5))
            ),
        };

        foreach (var (raw, expected) in validCases)
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--at", raw]
            );
            exitCode.Should().Be(0);
            stderr.Should().BeEmpty();
            preview.SweepCalls[^1].Request.At.Should().Be(expected);
        }

        var invalidValues = new[] { "2026-06-15T14:00:00", "2026-06-15", "not-a-timestamp", "" };
        var countBeforeInvalid = preview.SweepCalls.Count;
        foreach (var raw in invalidValues)
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--at", raw]
            );
            exitCode.Should().Be(1);
            stderr.Should().Contain("Invalid --at");
        }

        preview.SweepCalls.Should().HaveCount(countBeforeInvalid);
    }

    [Fact]
    public async Task DryRun_returns_1_with_stderr_when_cohort_or_required_services_are_missing_or_unconfigured()
    {
        await using (var emptyProvider = new ServiceCollection().BuildServiceProvider())
        {
            var (exitCode, _, stderr) = await RunCliAsync(emptyProvider, ["cohort", "dry-run"]);
            exitCode.Should().Be(1);
            stderr.Should().Contain("AddCohort");
        }

        await using (
            var unconfiguredProvider = new ServiceCollection()
                .AddSingleton(CreateCohortOptions(TenancyMode.Unconfigured))
                .BuildServiceProvider()
        )
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                unconfiguredProvider,
                ["cohort", "dry-run"]
            );
            exitCode.Should().Be(1);
            stderr
                .Should()
                .Contain("Unconfigured")
                .And.Contain("call SingleTenant() or MultiTenant(...) in AddCohort<TContext>(...)");
        }

        await using (var noPreviewProvider = BuildSingleTenantProvider(preview: null))
        {
            var (exitCode, _, stderr) = await RunCliAsync(noPreviewProvider, ["cohort", "dry-run"]);
            exitCode.Should().Be(1);
            stderr.Should().Contain("IRetentionPreview");
        }

        await using (
            var noSweepProvider = BuildSingleTenantProvider(
                preview: new FakeRetentionPreview(),
                sweep: null
            )
        )
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                noSweepProvider,
                ["cohort", "dry-run", "--apply", "--yes"]
            );
            exitCode.Should().Be(1);
            stderr.Should().Contain("IRetentionSweep");
        }

        await using (
            var noErasureProvider = BuildSingleTenantProvider(
                preview: new FakeRetentionPreview(),
                erasure: null
            )
        )
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                noErasureProvider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--apply",
                    "--yes",
                ]
            );
            exitCode.Should().Be(1);
            stderr.Should().Contain("IRetentionErasure");
        }

        await using (
            var noTenantSourceProvider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: new FakeRetentionPreview(),
                tenantSource: null
            )
        )
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                noTenantSourceProvider,
                ["cohort", "dry-run", "--all-tenants"]
            );
            exitCode.Should().Be(1);
            stderr.Should().Contain("IRetentionTenantSource");
        }
    }

    [Fact]
    public async Task DryRun_single_pass_preview_exception_and_entity_failures_return_1_and_abort_apply()
    {
        var throwingPreview = new FakeRetentionPreview
        {
            SweepHandler = (_, _) => throw new InvalidOperationException("preview boom"),
        };
        var sweep = new FakeRetentionSweep();
        await using (
            var provider = BuildSingleTenantProvider(preview: throwingPreview, sweep: sweep)
        )
        {
            var (dryExit, dryOut, dryErr) = await RunCliAsync(provider, ["cohort", "dry-run"]);
            dryExit.Should().Be(1);
            dryOut.Should().NotContain("Dry run complete");
            dryErr.Should().Contain("Preview failed: preview boom");

            var (applyExit, _, applyErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--apply", "--yes"]
            );
            applyExit.Should().Be(1);
            applyErr.Should().Contain("Preview failed: preview boom");
            applyErr
                .Should()
                .Contain(
                    "Preview reported errors; aborting live execution. No rows were modified."
                );
            sweep.Calls.Should().BeEmpty();
        }

        var failingPreview = new FakeRetentionPreview
        {
            SweepHandler = (_, _) =>
                new RetentionPreviewResult(_asOf, [], ["Invoice preview failed"], []),
        };
        await using (
            var provider = BuildSingleTenantProvider(preview: failingPreview, sweep: sweep)
        )
        {
            var (dryExit, dryOut, dryErr) = await RunCliAsync(provider, ["cohort", "dry-run"]);
            dryExit.Should().Be(1);
            dryOut.Should().NotContain("Dry run complete");
            dryErr.Should().Contain("Invoice preview failed");

            var (applyExit, _, applyErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--apply", "--yes"]
            );
            applyExit.Should().Be(1);
            applyErr.Should().Contain("Invoice preview failed");
            applyErr
                .Should()
                .Contain(
                    "Preview reported errors; aborting live execution. No rows were modified."
                );
            sweep.Calls.Should().BeEmpty();
        }

        var readinessFailingPreview = new FakeRetentionPreview
        {
            SweepHandler = (_, _) =>
                throw new CohortReadinessException(["hold-guard trigger missing on orders"]),
        };
        await using (
            var provider = BuildSingleTenantProvider(preview: readinessFailingPreview, sweep: sweep)
        )
        {
            var (dryExit, dryOut, dryErr) = await RunCliAsync(provider, ["cohort", "dry-run"]);
            dryExit.Should().Be(1);
            dryOut.Should().NotContain("Dry run complete");
            dryErr.Should().Contain("hold-guard trigger missing on orders");
            sweep.Calls.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task DryRun_apply_live_sweep_entity_failures_write_stderr_and_return_1()
    {
        var preview = new FakeRetentionPreview();
        var sweep = new FakeRetentionSweep
        {
            Handler = (_, _) =>
                new RetentionSweepResult(
                    Guid.NewGuid(),
                    _asOf,
                    _asOf.AddSeconds(1),
                    [],
                    ["Order delete failed"]
                ),
        };
        await using var provider = BuildSingleTenantProvider(preview: preview, sweep: sweep);

        var (exitCode, _, stderr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--apply", "--yes"]
        );

        exitCode.Should().Be(1);
        stderr.Trim().Should().Be("Order delete failed");
    }

    [Fact]
    public async Task DryRun_all_tenants_continues_on_preview_exception_and_live_failures_or_exceptions()
    {
        var previewWithError = new FakeRetentionPreview
        {
            SweepHandler = (req, _) =>
            {
                var tenantId = ((RetentionSweepRequest.TenantedRequest)req).Tenant.Id;
                if (tenantId == _tenantOneId)
                {
                    throw new InvalidOperationException("tenant1 preview crash");
                }

                return new RetentionPreviewResult(_asOf, [], [], []);
            },
        };
        var twoTenants = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        await using (
            var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: previewWithError,
                tenantSource: twoTenants
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--all-tenants"]
            );
            exitCode.Should().Be(1);
            previewWithError.SweepCalls.Should().HaveCount(2);
            stderr
                .Should()
                .Contain($"Preview failed for tenant '{_tenantOneId}': tenant1 preview crash");
            stdout.Should().Contain($"Tenant: {_tenantTwoId}");
            stdout.Should().NotContain("Dry run complete");
        }

        var totalErrorPreview = new FakeRetentionPreview
        {
            SweepHandler = (req, _) =>
            {
                var tenantId = ((RetentionSweepRequest.TenantedRequest)req).Tenant.Id;
                throw new InvalidOperationException($"preview crash for {tenantId}");
            },
        };
        await using (
            var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: totalErrorPreview,
                tenantSource: twoTenants
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--all-tenants"]
            );
            exitCode.Should().Be(1);
            totalErrorPreview.SweepCalls.Should().HaveCount(2);
            stderr
                .Should()
                .Contain(
                    $"Preview failed for tenant '{_tenantOneId}': preview crash for {_tenantOneId}"
                )
                .And.Contain(
                    $"Preview failed for tenant '{_tenantTwoId}': preview crash for {_tenantTwoId}"
                );
            stdout.Should().NotContain("Dry run complete");
        }

        var cleanPreview = new FakeRetentionPreview();
        var liveSweep = new FakeRetentionSweep
        {
            Handler = (req, _) =>
            {
                var tenantId = ((RetentionSweepRequest.TenantedRequest)req).Tenant.Id;
                if (tenantId == _tenantOneId)
                {
                    return new RetentionSweepResult(
                        Guid.NewGuid(),
                        _asOf,
                        _asOf,
                        [],
                        ["Batch failed"]
                    );
                }

                if (tenantId == _tenantTwoId)
                {
                    throw new InvalidOperationException("tenant2 live crash");
                }

                return new RetentionSweepResult(
                    Guid.NewGuid(),
                    _asOf,
                    _asOf,
                    [
                        new EntitySweepCount(
                            typeof(SampleRecord),
                            "orders",
                            tenantId,
                            RetentionStrategy.Purge,
                            4,
                            0,
                            0,
                            0,
                            1,
                            0,
                            0
                        ),
                    ],
                    []
                );
            },
        };
        var threeTenants = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
            new TenantContext(_tenantThreeId),
        ]);
        await using (
            var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: cleanPreview,
                sweep: liveSweep,
                tenantSource: threeTenants
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--all-tenants", "--apply", "--yes"]
            );
            exitCode.Should().Be(1);
            liveSweep.Calls.Should().HaveCount(3);
            stderr.Should().Contain($"[tenant '{_tenantOneId}'] Batch failed");
            stderr
                .Should()
                .Contain($"Live sweep failed for tenant '{_tenantTwoId}': tenant2 live crash");
            stdout.Should().Contain($"Tenant: {_tenantThreeId}");
            stdout.Should().Contain("SampleRecord");
        }
    }

    [Fact]
    public async Task Erasure_rejects_missing_or_whitespace_kind_subject_and_all_tenants()
    {
        var preview = new FakeRetentionPreview();
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: new FakeTenantSource([])
        );

        var invalidCases = new string[][]
        {
            ["cohort", "dry-run", "erasure", "--subject", "u-1", "--untenanted"],
            ["cohort", "dry-run", "erasure", "--kind", "user", "--untenanted"],
            ["cohort", "dry-run", "erasure", "--kind", "   ", "--subject", "u-1", "--untenanted"],
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "   ", "--untenanted"],
            ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1", "--all-tenants"],
        };

        foreach (var args in invalidCases)
        {
            var (exitCode, _, stderr) = await RunCliAsync(provider, args);
            exitCode.Should().NotBe(0, $"args '{string.Join(' ', args)}' should fail");
            stderr.Should().NotBeNullOrWhiteSpace();
        }

        preview.ErasureCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task Erasure_missing_preview_preview_errors_and_live_errors_write_stderr_and_return_1()
    {
        await using (var noPreview = BuildSingleTenantProvider(preview: null))
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                noPreview,
                ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1"]
            );
            exitCode.Should().Be(1);
            stdout.Should().NotContain("Dry run complete");
            stderr.Should().Contain("IRetentionPreview");
        }

        var erasure = new FakeRetentionErasure();
        var failingPreview = new FakeRetentionPreview
        {
            ErasureHandler = (_, _) =>
                new RetentionPreviewResult(_asOf, [], ["UserProfile preview error"], []),
        };
        await using (
            var provider = BuildSingleTenantProvider(preview: failingPreview, erasure: erasure)
        )
        {
            var (dryExit, dryOut, dryErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1"]
            );
            dryExit.Should().Be(1);
            dryOut.Should().NotContain("Dry run complete");
            dryErr.Should().Contain("UserProfile preview error");

            var (applyExit, _, applyErr) = await RunCliAsync(
                provider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--apply",
                    "--yes",
                ]
            );
            applyExit.Should().Be(1);
            applyErr.Should().Contain("UserProfile preview error");
            applyErr
                .Should()
                .Contain(
                    "Preview reported errors; aborting live execution. No rows were modified."
                );
            erasure.Calls.Should().BeEmpty();
        }

        var throwingPreview = new FakeRetentionPreview
        {
            ErasureHandler = (_, _) => throw new InvalidOperationException("erasure preview crash"),
        };
        await using (
            var provider = BuildSingleTenantProvider(preview: throwingPreview, erasure: erasure)
        )
        {
            var (dryExit, dryOut, dryErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1"]
            );
            dryExit.Should().Be(1);
            dryOut.Should().NotContain("Dry run complete");
            dryErr.Should().Contain("Preview failed: erasure preview crash");

            var (applyExit, _, applyErr) = await RunCliAsync(
                provider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--apply",
                    "--yes",
                ]
            );
            applyExit.Should().Be(1);
            applyErr.Should().Contain("Preview failed: erasure preview crash");
            applyErr
                .Should()
                .Contain(
                    "Preview reported errors; aborting live execution. No rows were modified."
                );
            erasure.Calls.Should().BeEmpty();
        }

        var readinessFailingPreview = new FakeRetentionPreview
        {
            ErasureHandler = (_, _) =>
                throw new CohortReadinessException(["hold-guard trigger missing on users"]),
        };
        await using (
            var provider = BuildSingleTenantProvider(
                preview: readinessFailingPreview,
                erasure: erasure
            )
        )
        {
            var (dryExit, dryOut, dryErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1"]
            );
            dryExit.Should().Be(1);
            dryOut.Should().NotContain("Dry run complete");
            dryErr.Should().Contain("hold-guard trigger missing on users");
            erasure.Calls.Should().BeEmpty();
        }

        var throwingLiveErasure = new FakeRetentionErasure
        {
            Handler = (_, _) => throw new InvalidOperationException("live erasure crash"),
        };
        await using (
            var provider = BuildSingleTenantProvider(
                preview: new FakeRetentionPreview(),
                erasure: throwingLiveErasure
            )
        )
        {
            var (exitCode, _, stderr) = await RunCliAsync(
                provider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--apply",
                    "--yes",
                ]
            );
            exitCode.Should().Be(1);
            stderr.Should().Contain("Live erasure failed: live erasure crash");
        }

        var failingLiveErasure = new FakeRetentionErasure
        {
            Handler = (req, _) =>
                new ErasureResult(
                    Guid.NewGuid(),
                    _asOf,
                    _asOf,
                    req.Scope,
                    [],
                    ["AuditLog erasure failed"],
                    Complete: false
                ),
        };
        await using (
            var provider = BuildSingleTenantProvider(
                preview: new FakeRetentionPreview(),
                erasure: failingLiveErasure
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                provider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--apply",
                    "--yes",
                ]
            );
            exitCode.Should().Be(1);
            stdout.Should().Contain("Erasure complete: false");
            stderr.Should().Contain("AuditLog erasure failed");
        }
    }

    [Fact]
    public async Task DryRun_and_erasure_propagate_OperationCanceledException_on_preview_and_live_paths()
    {
        using var alreadyCancelled = new CancellationTokenSource();
        await alreadyCancelled.CancelAsync();

        var preview = new FakeRetentionPreview();
        await using (var provider = BuildSingleTenantProvider(preview: preview))
        {
            var sweepPreviewAct = () =>
                CohortCliRunner.RunAsync(
                    provider,
                    ["cohort", "dry-run"],
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringReader(""),
                    alreadyCancelled.Token
                );
            await sweepPreviewAct.Should().ThrowAsync<OperationCanceledException>();

            var erasurePreviewAct = () =>
                CohortCliRunner.RunAsync(
                    provider,
                    ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1"],
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringReader(""),
                    alreadyCancelled.Token
                );
            await erasurePreviewAct.Should().ThrowAsync<OperationCanceledException>();
        }

        using var liveSweepCts = new CancellationTokenSource();
        var cancellingSweep = new FakeRetentionSweep
        {
            Handler = (_, ct) =>
            {
                liveSweepCts.Cancel();
                ct.ThrowIfCancellationRequested();
                return new RetentionSweepResult(Guid.NewGuid(), _asOf, _asOf, [], []);
            },
        };
        await using (
            var provider = BuildSingleTenantProvider(
                preview: new FakeRetentionPreview(),
                sweep: cancellingSweep
            )
        )
        {
            var liveSweepAct = () =>
                CohortCliRunner.RunAsync(
                    provider,
                    ["cohort", "dry-run", "--apply", "--yes"],
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringReader(""),
                    liveSweepCts.Token
                );
            await liveSweepAct.Should().ThrowAsync<OperationCanceledException>();
        }

        using var liveErasureCts = new CancellationTokenSource();
        var cancellingErasure = new FakeRetentionErasure
        {
            Handler = (req, ct) =>
            {
                liveErasureCts.Cancel();
                ct.ThrowIfCancellationRequested();
                return new ErasureResult(Guid.NewGuid(), _asOf, _asOf, req.Scope, [], [], true);
            },
        };
        await using (
            var provider = BuildSingleTenantProvider(
                preview: new FakeRetentionPreview(),
                erasure: cancellingErasure
            )
        )
        {
            var liveErasureAct = () =>
                CohortCliRunner.RunAsync(
                    provider,
                    [
                        "cohort",
                        "dry-run",
                        "erasure",
                        "--kind",
                        "user",
                        "--subject",
                        "u-1",
                        "--apply",
                        "--yes",
                    ],
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringWriter(CultureInfo.InvariantCulture),
                    new StringReader(""),
                    liveErasureCts.Token
                );
            await liveErasureAct.Should().ThrowAsync<OperationCanceledException>();
        }
    }

    [Fact]
    public async Task DryRun_handles_tenant_source_and_db_context_accessor_exceptions_cleanly()
    {
        var throwingTenantSource = new FakeTenantSource([])
        {
            ExceptionToThrow = new InvalidOperationException("tenant directory offline"),
        };
        await using (
            var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: new FakeRetentionPreview(),
                tenantSource: throwingTenantSource
            )
        )
        {
            var (singleExit, singleOut, singleErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--tenant", _tenantOneId.ToString()]
            );
            singleExit.Should().Be(1);
            singleOut.Should().NotContain("Dry run complete");
            singleErr.Should().Contain("tenant directory offline");

            var (allExit, allOut, allErr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--all-tenants"]
            );
            allExit.Should().Be(1);
            allOut.Should().NotContain("Dry run complete");
            allErr.Should().Contain("tenant directory offline");
        }

        var preview = new FakeRetentionPreview();
        await using (
            var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: preview,
                tenantSource: new FakeTenantSource([new TenantContext(_tenantOneId)]),
                configureExtra: services =>
                    services.AddScoped<ICohortDbContextAccessor>(_ => new ThrowingDbContextAccessor(
                        "model inspection exploded"
                    ))
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                provider,
                ["cohort", "dry-run", "--all-tenants"]
            );
            exitCode.Should().Be(1);
            stderr.Should().Contain("model inspection exploded");
            stdout.Should().Contain($"Tenant: {_tenantOneId}");
            stdout.Should().NotContain("Dry run complete");
            preview.SweepCalls.Should().ContainSingle();
        }
    }

    [Fact]
    public async Task DryRun_all_tenants_and_tenant_enumerate_tenants_inside_TenantEnumeration_execution_scope()
    {
        var expectedContext = new RetentionExecutionContext.System(
            RetentionSystemWork.TenantEnumeration
        );
        var trackingScope = new TrackingExecutionScope();
        var observedContexts = new List<RetentionExecutionContext?>();
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ])
        {
            OnGetTenants = () => observedContexts.Add(trackingScope.CurrentContext),
        };
        var preview = new FakeRetentionPreview();
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: tenantSource,
            configureExtra: services =>
            {
                RemoveService<IRetentionExecutionScope>(services);
                services.AddSingleton<IRetentionExecutionScope>(trackingScope);
            }
        );

        var (allExit, _, allErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--all-tenants"]
        );
        allExit.Should().Be(0);
        allErr.Should().BeEmpty();
        observedContexts.Should().ContainSingle().Which.Should().Be(expectedContext);
        trackingScope.CurrentContext.Should().BeNull();

        observedContexts.Clear();
        var (singleExit, _, singleErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--tenant", _tenantOneId.ToString()]
        );
        singleExit.Should().Be(0);
        singleErr.Should().BeEmpty();
        observedContexts.Should().ContainSingle().Which.Should().Be(expectedContext);
        trackingScope.CurrentContext.Should().BeNull();

        observedContexts.Clear();
        var (erasureExit, _, erasureErr) = await RunCliAsync(
            provider,
            [
                "cohort",
                "dry-run",
                "erasure",
                "--kind",
                "user",
                "--subject",
                "u-1",
                "--tenant",
                _tenantTwoId.ToString(),
            ]
        );
        erasureExit.Should().Be(0);
        erasureErr.Should().BeEmpty();
        observedContexts.Should().ContainSingle().Which.Should().Be(expectedContext);
        trackingScope.CurrentContext.Should().BeNull();
    }

    [Fact]
    public async Task DryRun_all_tenants_and_tenant_succeed_when_execution_scope_is_unregistered()
    {
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId),
            new TenantContext(_tenantTwoId),
        ]);
        var preview = new FakeRetentionPreview();
        await using var provider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
            preview: preview,
            tenantSource: tenantSource,
            configureExtra: RemoveService<IRetentionExecutionScope>
        );

        var (allExit, _, allErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--all-tenants"]
        );
        allExit.Should().Be(0);
        allErr.Should().BeEmpty();
        preview.SweepCalls.Should().HaveCount(2);

        var (singleExit, _, singleErr) = await RunCliAsync(
            provider,
            ["cohort", "dry-run", "--tenant", _tenantOneId.ToString()]
        );
        singleExit.Should().Be(0);
        singleErr.Should().BeEmpty();
        preview.SweepCalls.Should().HaveCount(3);
    }

    [Fact]
    public void WriteLiveTable_formats_columns_in_exact_order_with_separator_section_header_and_empty_state()
    {
        var writer = new StringWriter(CultureInfo.InvariantCulture);
        CohortCliFormatter.WriteLiveTable(
            writer,
            [
                new EntitySweepCount(
                    typeof(SampleRecord),
                    "orders",
                    _tenantOneId,
                    RetentionStrategy.Anonymise,
                    Affected: 11,
                    HeldCount: 22,
                    SkippedCount: 44,
                    NullAnchorCount: 55,
                    RetainedCount: 66,
                    DeferredCount: 77,
                    BlockedCount: 33
                ),
            ],
            sectionHeader: $"Tenant: {_tenantOneId}",
            erasureComplete: true
        );

        var lines = SplitLines(writer.ToString());
        lines
            .Should()
            .Equal(
                $"Tenant: {_tenantOneId}",
                "Entity       | Category | Strategy  | Affected | Held | Blocked | Skipped | NullAnchor | Retained | Deferred",
                "-------------+----------+-----------+----------+------+---------+---------+------------+----------+---------",
                "SampleRecord | orders   | Anonymise |       11 |   22 |      33 |      44 |         55 |       66 |       77",
                "Erasure complete: true"
            );

        var emptyWriter = new StringWriter(CultureInfo.InvariantCulture);
        CohortCliFormatter.WriteLiveTable(
            emptyWriter,
            [],
            sectionHeader: "Tenantless",
            erasureComplete: false
        );

        SplitLines(emptyWriter.ToString())
            .Should()
            .Equal("Tenantless", "(no retained entities matched)", "Erasure complete: false");
    }

    [Fact]
    public async Task Erasure_parses_at_including_compact_offset_rejects_single_tenant_overrides_and_resolves_multi_tenant_overrides()
    {
        var singlePreview = new FakeRetentionPreview();
        await using (var singleProvider = BuildSingleTenantProvider(preview: singlePreview))
        {
            var (validAtExit, _, validAtErr) = await RunCliAsync(
                singleProvider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--at",
                    "2026-06-15T14:00:00+0200",
                ]
            );
            validAtExit.Should().Be(0);
            validAtErr.Should().BeEmpty();
            singlePreview
                .ErasureCalls.Should()
                .ContainSingle()
                .Which.Request.At.Should()
                .Be(new DateTimeOffset(2026, 6, 15, 14, 0, 0, TimeSpan.FromHours(2)));

            var (bareAtExit, _, bareAtErr) = await RunCliAsync(
                singleProvider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--at",
                    "2026-06-15T14:00:00",
                ]
            );
            bareAtExit.Should().Be(1);
            bareAtErr.Should().Contain("Invalid --at");

            foreach (
                var extra in new string[][]
                {
                    ["--allow-unlisted-tenant"],
                    ["--jurisdiction", "UK"],
                    ["--tag", "k=v"],
                }
            )
            {
                var (exitCode, _, stderr) = await RunCliAsync(
                    singleProvider,
                    ["cohort", "dry-run", "erasure", "--kind", "user", "--subject", "u-1", .. extra]
                );
                exitCode.Should().Be(1);
                stderr.Should().Contain("SingleTenant");
            }
        }

        var multiPreview = new FakeRetentionPreview();
        var tenantSource = new FakeTenantSource([
            new TenantContext(_tenantOneId, "UK", new Dictionary<string, string> { ["a"] = "1" }),
        ]);
        await using (
            var multiProvider = BuildMultiTenantProvider<TenantedOnlyDbContext>(
                preview: multiPreview,
                tenantSource: tenantSource
            )
        )
        {
            var (overrideExit, _, overrideErr) = await RunCliAsync(
                multiProvider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--tenant",
                    _tenantOneId.ToString(),
                    "--jurisdiction",
                    "DE",
                    "--tag",
                    "b=2",
                ]
            );
            overrideExit.Should().Be(0);
            overrideErr.Should().BeEmpty();
            var resolvedTenant = (
                (RetentionErasureRequest.TenantedRequest)multiPreview.ErasureCalls[0].Request
            ).Tenant;
            resolvedTenant.Jurisdiction.Should().Be("DE");
            resolvedTenant.Tags.Should().Contain("a", "1").And.Contain("b", "2");

            var (unlistedExit, _, unlistedErr) = await RunCliAsync(
                multiProvider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--tenant",
                    _unlistedTenantId.ToString(),
                ]
            );
            unlistedExit.Should().Be(1);
            unlistedErr.Should().Contain(_unlistedTenantId.ToString());

            var (allowedExit, _, allowedErr) = await RunCliAsync(
                multiProvider,
                [
                    "cohort",
                    "dry-run",
                    "erasure",
                    "--kind",
                    "user",
                    "--subject",
                    "u-1",
                    "--tenant",
                    _unlistedTenantId.ToString(),
                    "--allow-unlisted-tenant",
                ]
            );
            allowedExit.Should().Be(0);
            allowedErr.Should().BeEmpty();
            ((RetentionErasureRequest.TenantedRequest)multiPreview.ErasureCalls[1].Request)
                .Tenant.Id.Should()
                .Be(_unlistedTenantId);
        }
    }

    [Fact]
    public async Task Inventory_text_renders_retained_and_exempt_tables_with_anchor_table_and_erasure_formatting()
    {
        var orderId = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var auditId = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var orderEntity = new RetainedEntityDescriptor(
            orderId,
            typeof(SampleRecord),
            "orders",
            AnchorMember: "CreatedAt",
            AnchorColumn: "created_at",
            Tables:
            [
                new RetainedTableDescriptor("app", "orders"),
                new RetainedTableDescriptor("app", "order_details"),
            ],
            Tenancy: RetentionTenancyScope.TenantScoped,
            AnonymisedColumns: ["email"],
            ErasureSubjectKinds: ["customer", "user"]
        );
        var auditEntity = new RetainedEntityDescriptor(
            auditId,
            typeof(TenantlessRecord),
            "audit",
            AnchorMember: "Anchor",
            AnchorColumn: "Anchor",
            Tables: [],
            Tenancy: RetentionTenancyScope.Tenantless,
            AnonymisedColumns: [],
            ErasureSubjectKinds: []
        );
        var exemptMapped = new ExemptEntityDescriptor(
            typeof(ExemptReferenceRecord),
            "Statutory lookup data",
            [new RetainedTableDescriptor("public", "ref_codes")]
        );
        var exemptUnmapped = new ExemptEntityDescriptor(
            typeof(TenantedRecord),
            "Abstract base exemption",
            []
        );

        var snapshot = new RetentionInventorySnapshot(
            Categories:
            [
                new RetentionCategoryInventory("audit", [auditEntity], RequiresTenant: false),
                new RetentionCategoryInventory("orders", [orderEntity], RequiresTenant: true),
            ],
            Entities: [orderEntity, auditEntity],
            ExemptEntities: [exemptMapped, exemptUnmapped]
        );

        await using var provider = BuildSingleTenantProvider(
            inventory: new FakeRetentionInventory(() => snapshot)
        );

        var (exitCode, stdout, stderr) = await RunCliAsync(provider, ["cohort", "inventory"]);

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();
        SplitLines(stdout)
            .Should()
            .Equal(
                "Retained Entities",
                "Entity           | Category | EntityId                             | Tenancy      | Anchor                 | Tables                        | Erasure       ",
                "-----------------+----------+--------------------------------------+--------------+------------------------+-------------------------------+---------------",
                "SampleRecord     | orders   | aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa | TenantScoped | CreatedAt (created_at) | app.orders, app.order_details | customer, user",
                "TenantlessRecord | audit    | bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb | Tenantless   | Anchor                 | -                             | -             ",
                "",
                "Exempt Entities",
                "Entity                | Tables           | Reason                 ",
                "----------------------+------------------+------------------------",
                "ExemptReferenceRecord | public.ref_codes | Statutory lookup data  ",
                "TenantedRecord        | -                | Abstract base exemption"
            );
    }

    [Fact]
    public async Task Inventory_json_serializes_categories_entities_and_exempt_entities_in_camel_case()
    {
        var orderId = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        var auditId = Guid.Parse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        var orderEntity = new RetainedEntityDescriptor(
            orderId,
            typeof(SampleRecord),
            "orders",
            AnchorMember: "CreatedAt",
            AnchorColumn: "created_at",
            Tables: [new RetainedTableDescriptor("app", "orders")],
            Tenancy: RetentionTenancyScope.TenantScoped,
            AnonymisedColumns: ["email", "phone"],
            ErasureSubjectKinds: ["user"]
        );
        var auditEntity = new RetainedEntityDescriptor(
            auditId,
            typeof(TenantlessRecord),
            "audit",
            AnchorMember: "Anchor",
            AnchorColumn: "Anchor",
            Tables: [new RetainedTableDescriptor("public", "audit_logs")],
            Tenancy: RetentionTenancyScope.Tenantless,
            AnonymisedColumns: [],
            ErasureSubjectKinds: []
        );
        var exempt = new ExemptEntityDescriptor(
            typeof(ExemptReferenceRecord),
            "Statutory lookup data",
            [new RetainedTableDescriptor("public", "ref_codes")]
        );
        var snapshot = new RetentionInventorySnapshot(
            Categories:
            [
                new RetentionCategoryInventory("audit", [auditEntity], RequiresTenant: false),
                new RetentionCategoryInventory("orders", [orderEntity], RequiresTenant: true),
            ],
            Entities: [orderEntity, auditEntity],
            ExemptEntities: [exempt]
        );

        await using var provider = BuildSingleTenantProvider(
            inventory: new FakeRetentionInventory(() => snapshot)
        );

        var (exitCode, stdout, stderr) = await RunCliAsync(
            provider,
            ["cohort", "inventory", "--json"]
        );

        exitCode.Should().Be(0);
        stderr.Should().BeEmpty();

        using var doc = JsonDocument.Parse(stdout);
        var root = doc.RootElement;

        var categories = root.GetProperty("categories");
        categories.GetArrayLength().Should().Be(2);
        categories[0].GetProperty("category").GetString().Should().Be("audit");
        categories[0].GetProperty("requiresTenant").GetBoolean().Should().BeFalse();
        categories[0].GetProperty("entities").GetArrayLength().Should().Be(1);
        categories[1].GetProperty("category").GetString().Should().Be("orders");
        categories[1].GetProperty("requiresTenant").GetBoolean().Should().BeTrue();

        var entities = root.GetProperty("entities");
        entities.GetArrayLength().Should().Be(2);

        var first = entities[0];
        first.GetProperty("entityId").GetGuid().Should().Be(orderId);
        first.GetProperty("clrType").GetString().Should().Be(typeof(SampleRecord).FullName);
        first.GetProperty("category").GetString().Should().Be("orders");
        first.GetProperty("anchorMember").GetString().Should().Be("CreatedAt");
        first.GetProperty("anchorColumn").GetString().Should().Be("created_at");
        first.GetProperty("tenancy").GetString().Should().Be("TenantScoped");
        first.GetProperty("supportsErasure").GetBoolean().Should().BeTrue();
        first
            .GetProperty("tables")
            .EnumerateArray()
            .Select(t =>
                (t.GetProperty("schema").GetString(), t.GetProperty("tableName").GetString())
            )
            .Should()
            .Equal(("app", "orders"));
        first
            .GetProperty("anonymisedColumns")
            .EnumerateArray()
            .Select(e => e.GetString())
            .Should()
            .Equal("email", "phone");
        first
            .GetProperty("erasureSubjectKinds")
            .EnumerateArray()
            .Select(e => e.GetString())
            .Should()
            .Equal("user");

        var second = entities[1];
        second.GetProperty("tenancy").GetString().Should().Be("Tenantless");
        second.GetProperty("supportsErasure").GetBoolean().Should().BeFalse();
        second.GetProperty("anonymisedColumns").GetArrayLength().Should().Be(0);
        second.GetProperty("erasureSubjectKinds").GetArrayLength().Should().Be(0);

        var exemptEntities = root.GetProperty("exemptEntities");
        exemptEntities.GetArrayLength().Should().Be(1);
        exemptEntities[0]
            .GetProperty("clrType")
            .GetString()
            .Should()
            .Be(typeof(ExemptReferenceRecord).FullName);
        exemptEntities[0].GetProperty("reason").GetString().Should().Be("Statutory lookup data");
        exemptEntities[0]
            .GetProperty("tables")
            .EnumerateArray()
            .Select(t =>
                (t.GetProperty("schema").GetString(), t.GetProperty("tableName").GetString())
            )
            .Should()
            .Equal(("public", "ref_codes"));
    }

    [Fact]
    public async Task Inventory_handles_empty_model_and_exempt_only_model_in_text_and_json_modes()
    {
        var emptySnapshot = new RetentionInventorySnapshot([], [], []);
        await using (
            var emptyProvider = BuildSingleTenantProvider(
                inventory: new FakeRetentionInventory(() => emptySnapshot)
            )
        )
        {
            var (textExit, textOut, textErr) = await RunCliAsync(
                emptyProvider,
                ["cohort", "inventory"]
            );
            textExit.Should().Be(0);
            textErr.Should().BeEmpty();
            SplitLines(textOut).Should().Equal("(no retained entities registered)");

            var (jsonExit, jsonOut, jsonErr) = await RunCliAsync(
                emptyProvider,
                ["cohort", "inventory", "--json"]
            );
            jsonExit.Should().Be(0);
            jsonErr.Should().BeEmpty();
            using var doc = JsonDocument.Parse(jsonOut);
            doc.RootElement.GetProperty("categories").GetArrayLength().Should().Be(0);
            doc.RootElement.GetProperty("entities").GetArrayLength().Should().Be(0);
            doc.RootElement.GetProperty("exemptEntities").GetArrayLength().Should().Be(0);
        }

        var exemptOnlySnapshot = new RetentionInventorySnapshot(
            [],
            [],
            [
                new ExemptEntityDescriptor(
                    typeof(ExemptReferenceRecord),
                    "Lookup table",
                    [new RetainedTableDescriptor("public", "ref_codes")]
                ),
            ]
        );
        await using (
            var exemptOnlyProvider = BuildSingleTenantProvider(
                inventory: new FakeRetentionInventory(() => exemptOnlySnapshot)
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                exemptOnlyProvider,
                ["cohort", "inventory"]
            );
            exitCode.Should().Be(0);
            stderr.Should().BeEmpty();
            SplitLines(stdout)
                .Should()
                .Equal(
                    "(no retained entities registered)",
                    "",
                    "Exempt Entities",
                    "Entity                | Tables           | Reason      ",
                    "----------------------+------------------+-------------",
                    "ExemptReferenceRecord | public.ref_codes | Lookup table"
                );
        }
    }

    [Fact]
    public async Task Inventory_returns_exit_code_1_on_missing_registration_readiness_error_or_unexpected_exception_and_propagates_cancellation()
    {
        await using (var unregisteredProvider = new ServiceCollection().BuildServiceProvider())
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                unregisteredProvider,
                ["cohort", "inventory"]
            );
            exitCode.Should().Be(1);
            stdout.Should().BeEmpty();
            stderr.Should().Contain("AddCohort");
        }

        await using (var missingInventoryProvider = BuildSingleTenantProvider(inventory: null))
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                missingInventoryProvider,
                ["cohort", "inventory"]
            );
            exitCode.Should().Be(1);
            stdout.Should().BeEmpty();
            stderr.Should().Contain("IRetentionInventory is not registered");
        }

        await using (
            var readinessErrorProvider = BuildSingleTenantProvider(
                inventory: new FakeRetentionInventory(() =>
                    throw new CohortReadinessException([
                        "Entity 'Order' is missing [RetentionEntityId].",
                    ])
                )
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                readinessErrorProvider,
                ["cohort", "inventory"]
            );
            exitCode.Should().Be(1);
            stdout.Should().BeEmpty();
            stderr
                .Should()
                .Contain("Cohort readiness check failed")
                .And.Contain("missing [RetentionEntityId]");
        }

        await using (
            var unexpectedErrorProvider = BuildSingleTenantProvider(
                inventory: new FakeRetentionInventory(() =>
                    throw new InvalidOperationException("model exploded")
                )
            )
        )
        {
            var (exitCode, stdout, stderr) = await RunCliAsync(
                unexpectedErrorProvider,
                ["cohort", "inventory"]
            );
            exitCode.Should().Be(1);
            stdout.Should().BeEmpty();
            stderr.Should().Contain("Inventory failed: model exploded");
        }

        await using (
            var cancelledProvider = BuildSingleTenantProvider(
                inventory: new FakeRetentionInventory(() =>
                    new RetentionInventorySnapshot([], [], [])
                )
            )
        )
        {
            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();

            var act = () =>
                RunCliAsync(
                    cancelledProvider,
                    ["cohort", "inventory"],
                    cancellationToken: cts.Token
                );
            await act.Should().ThrowAsync<OperationCanceledException>();
        }
    }

    [Fact]
    public async Task Inventory_runs_end_to_end_via_AddCohort_without_opening_a_database_connection()
    {
        var services = new ServiceCollection();
        services.AddDbContext<WithTenantlessDbContext>(o =>
            o.UseNpgsql("Host=127.0.0.1;Port=1;Database=cohort_unreachable;Timeout=1")
        );
        services.AddCohort<WithTenantlessDbContext>(o => o.MultiTenant("TenantId"));
        await using var provider = services.BuildServiceProvider();

        var (textExit, textOut, textErr) = await RunCliAsync(provider, ["cohort", "inventory"]);
        textExit.Should().Be(0);
        textErr.Should().BeEmpty();
        textOut.Should().Contain("Retained Entities");
        textOut.Should().Contain("TenantedRecord");
        textOut.Should().Contain("TenantlessRecord");
        textOut.Should().Contain("20000000-0000-0000-0000-000000000001");
        textOut.Should().Contain("20000000-0000-0000-0000-000000000002");

        var (jsonExit, jsonOut, jsonErr) = await RunCliAsync(
            provider,
            ["cohort", "inventory", "--json"]
        );
        jsonExit.Should().Be(0);
        jsonErr.Should().BeEmpty();
        using var doc = JsonDocument.Parse(jsonOut);
        doc.RootElement.GetProperty("entities").GetArrayLength().Should().Be(2);
        doc.RootElement.GetProperty("categories").GetArrayLength().Should().Be(2);
    }

    private static async Task<(int? ExitCode, string Stdout, string Stderr)> RunCliAsync(
        IServiceProvider provider,
        string[] args,
        string stdinText = "",
        CancellationToken cancellationToken = default
    )
    {
        var stdout = new StringWriter(CultureInfo.InvariantCulture);
        var stderr = new StringWriter(CultureInfo.InvariantCulture);
        var stdin = new StringReader(stdinText);

        var exitCode = await CohortCliRunner.RunAsync(
            provider,
            args,
            stdout,
            stderr,
            stdin,
            cancellationToken
        );

        return (exitCode, stdout.ToString(), stderr.ToString());
    }

    private static string[] SplitLines(string text) =>
        text.Replace("\r\n", "\n", StringComparison.Ordinal).TrimEnd('\n').Split('\n');

    private static CohortOptions CreateCohortOptions(TenancyMode tenancyMode) =>
        new(
            tenancyMode,
            tenantPropertyName: tenancyMode == TenancyMode.MultiTenant ? "TenantId" : null,
            softDeleteWriter: null,
            anonymisedAtPropertyName: null,
            anonymiseUpdateHook: null,
            batchSize: 1000,
            lockTimeout: TimeSpan.FromSeconds(5),
            schedule: null,
            timeZone: "UTC"
        );

    private static ServiceProvider BuildSingleTenantProvider(
        FakeRetentionPreview? preview = null,
        FakeRetentionSweep? sweep = null,
        FakeRetentionErasure? erasure = null,
        FakeRetentionInventory? inventory = null
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton(CreateCohortOptions(TenancyMode.SingleTenant));
        services.AddScoped<ScopeToken>();
        if (preview is not null)
        {
            services.AddScoped<IRetentionPreview>(sp => new ScopedPreviewAdapter(
                preview,
                sp.GetRequiredService<ScopeToken>().Id
            ));
        }

        if (sweep is not null)
        {
            services.AddScoped<IRetentionSweep>(sp => new ScopedSweepAdapter(
                sweep,
                sp.GetRequiredService<ScopeToken>().Id
            ));
        }

        if (erasure is not null)
        {
            services.AddScoped<IRetentionErasure>(sp => new ScopedErasureAdapter(
                erasure,
                sp.GetRequiredService<ScopeToken>().Id
            ));
        }

        if (inventory is not null)
        {
            services.AddScoped<IRetentionInventory>(_ => inventory);
        }

        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildMultiTenantProvider<TContext>(
        FakeRetentionPreview? preview = null,
        FakeRetentionSweep? sweep = null,
        FakeRetentionErasure? erasure = null,
        FakeTenantSource? tenantSource = null,
        Action<IServiceCollection>? configureExtra = null
    )
        where TContext : DbContext
    {
        var services = new ServiceCollection();
        services.AddDbContext<TContext>(o =>
            o.UseNpgsql("Host=localhost;Database=cohort_cli_unused")
        );
        services.AddCohort<TContext>(o => o.MultiTenant("TenantId"));
        services.AddScoped<ScopeToken>();

        // Replace Cohort's registered preview/sweep/erasure with test doubles or omit them.
        RemoveService<IRetentionPreview>(services);
        RemoveService<IRetentionSweep>(services);
        RemoveService<IRetentionErasure>(services);

        if (preview is not null)
        {
            services.AddScoped<IRetentionPreview>(sp => new ScopedPreviewAdapter(
                preview,
                sp.GetRequiredService<ScopeToken>().Id
            ));
        }

        if (sweep is not null)
        {
            services.AddScoped<IRetentionSweep>(sp => new ScopedSweepAdapter(
                sweep,
                sp.GetRequiredService<ScopeToken>().Id
            ));
        }

        if (erasure is not null)
        {
            services.AddScoped<IRetentionErasure>(sp => new ScopedErasureAdapter(
                erasure,
                sp.GetRequiredService<ScopeToken>().Id
            ));
        }

        if (tenantSource is not null)
        {
            services.AddSingleton<IRetentionTenantSource>(tenantSource);
        }

        configureExtra?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static void RemoveService<TService>(IServiceCollection services)
    {
        for (var i = services.Count - 1; i >= 0; i--)
        {
            if (services[i].ServiceType == typeof(TService))
            {
                services.RemoveAt(i);
            }
        }
    }

    private sealed class ScopeToken
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    private sealed record PreviewSweepCall(RetentionSweepRequest Request, Guid ScopeId);

    private sealed record PreviewErasureCall(RetentionErasureRequest Request, Guid ScopeId);

    private sealed record CheckErasureCall(RetentionErasureRequest Request, Guid ScopeId);

    private sealed record LiveSweepCall(RetentionSweepRequest Request, Guid ScopeId);

    private sealed record LiveErasureCall(RetentionErasureRequest Request, Guid ScopeId);

    private sealed class FakeRetentionPreview
    {
        public List<PreviewSweepCall> SweepCalls { get; } = [];
        public List<PreviewErasureCall> ErasureCalls { get; } = [];
        public List<CheckErasureCall> CheckErasureCalls { get; } = [];

        public Func<
            RetentionSweepRequest,
            CancellationToken,
            RetentionPreviewResult
        >? SweepHandler { get; set; }

        public Func<
            RetentionErasureRequest,
            CancellationToken,
            RetentionPreviewResult
        >? ErasureHandler { get; set; }

        public Func<
            RetentionErasureRequest,
            CancellationToken,
            ErasureCheckResult
        >? CheckErasureHandler { get; set; }
    }

    private sealed class ScopedPreviewAdapter(FakeRetentionPreview inner, Guid scopeId)
        : IRetentionPreview
    {
        public Task<RetentionPreviewResult> PreviewSweepAsync(
            RetentionSweepRequest request,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            inner.SweepCalls.Add(new PreviewSweepCall(request, scopeId));
            var result = inner.SweepHandler?.Invoke(request, cancellationToken)
                ?? new RetentionPreviewResult(_asOf, [], [], []);
            return Task.FromResult(result);
        }

        public Task<RetentionPreviewResult> PreviewErasureAsync(
            RetentionErasureRequest request,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            inner.ErasureCalls.Add(new PreviewErasureCall(request, scopeId));
            var result = inner.ErasureHandler?.Invoke(request, cancellationToken)
                ?? new RetentionPreviewResult(_asOf, [], [], []);
            return Task.FromResult(result);
        }

        public Task<ErasureCheckResult> CheckErasureAsync(
            RetentionErasureRequest request,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            inner.CheckErasureCalls.Add(new CheckErasureCall(request, scopeId));
            var result = inner.CheckErasureHandler?.Invoke(request, cancellationToken)
                ?? new ErasureCheckResult(
                    _asOf,
                    true,
                    ErasureBlockReason.None,
                    null,
                    null,
                    null,
                    []
                );
            return Task.FromResult(result);
        }
    }

    private sealed class FakeRetentionSweep
    {
        public List<LiveSweepCall> Calls { get; } = [];

        public Func<
            RetentionSweepRequest,
            CancellationToken,
            RetentionSweepResult
        >? Handler { get; set; }
    }

    private sealed class ScopedSweepAdapter(FakeRetentionSweep inner, Guid scopeId)
        : IRetentionSweep
    {
        public Task<RetentionSweepResult> ExecuteAsync(
            RetentionSweepRequest request,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            inner.Calls.Add(new LiveSweepCall(request, scopeId));
            var result = inner.Handler?.Invoke(request, cancellationToken)
                ?? new RetentionSweepResult(Guid.NewGuid(), _asOf, _asOf, [], []);
            return Task.FromResult(result);
        }
    }

    private sealed class FakeRetentionErasure
    {
        public List<LiveErasureCall> Calls { get; } = [];

        public Func<
            RetentionErasureRequest,
            CancellationToken,
            ErasureResult
        >? Handler { get; set; }
    }

    private sealed class ScopedErasureAdapter(FakeRetentionErasure inner, Guid scopeId)
        : IRetentionErasure
    {
        public Task<ErasureResult> ExecuteAsync(
            RetentionErasureRequest request,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            inner.Calls.Add(new LiveErasureCall(request, scopeId));
            var result = inner.Handler?.Invoke(request, cancellationToken)
                ?? new ErasureResult(Guid.NewGuid(), _asOf, _asOf, request.Scope, [], [], true);
            return Task.FromResult(result);
        }
    }

    private sealed class FakeTenantSource(IReadOnlyList<TenantContext> tenants)
        : IRetentionTenantSource
    {
        public Exception? ExceptionToThrow { get; set; }
        public Action? OnGetTenants { get; set; }

        public Task<IReadOnlyList<TenantContext>> GetTenantsAsync(
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            OnGetTenants?.Invoke();
            if (ExceptionToThrow is not null)
            {
                throw ExceptionToThrow;
            }

            return Task.FromResult(tenants);
        }
    }

    private sealed class TrackingExecutionScope : IRetentionExecutionScope
    {
        private readonly AsyncLocal<RetentionExecutionContext?> _current = new();

        public RetentionExecutionContext? CurrentContext => _current.Value;

        public async Task RunAsync(
            RetentionExecutionContext context,
            Func<Task> work,
            CancellationToken cancellationToken = default
        )
        {
            var previous = _current.Value;
            _current.Value = context;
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

    private sealed class ThrowingDbContextAccessor(string message) : ICohortDbContextAccessor
    {
        public DbContext? TryGetDbContext() => throw new InvalidOperationException(message);

        public DbContext GetRequiredDbContext() => throw new InvalidOperationException(message);
    }

    private sealed class ThrowingServiceProvider : IServiceProvider
    {
        public object? GetService(Type serviceType) =>
            throw new InvalidOperationException(
                $"Service provider should not be queried for '{serviceType.Name}'."
            );
    }

    private sealed class FakeHost(IServiceProvider services) : IHost
    {
        public IServiceProvider Services => services;

        public Task StartAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public void Dispose() { }
    }

    private sealed class ObservingTextReader(Func<string?> onReadLine) : TextReader
    {
        public override ValueTask<string?> ReadLineAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult(onReadLine());
    }

    private sealed class FakeRetentionInventory(Func<RetentionInventorySnapshot> handler)
        : IRetentionInventory
    {
        public RetentionInventorySnapshot GetSnapshot() => handler();
    }

    private sealed class SampleRecord;

    private sealed class ExemptReferenceRecord;

    [Retain("tenanted-records", nameof(Anchor))]
    [RetentionEntityId("20000000-0000-0000-0000-000000000001")]
    private sealed class TenantedRecord
    {
        public int Id { get; set; }
        public Guid TenantId { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    [Retain("tenantless-records", nameof(Anchor))]
    [RetentionEntityId("20000000-0000-0000-0000-000000000002")]
    [RetentionTenantless]
    private sealed class TenantlessRecord
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class TenantedOnlyDbContext(DbContextOptions<TenantedOnlyDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TenantedRecord>().ToTable("cli_tenanted");
        }
    }

    private sealed class WithTenantlessDbContext(DbContextOptions<WithTenantlessDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<TenantedRecord>().ToTable("cli_tenanted");
            modelBuilder.Entity<TenantlessRecord>().ToTable("cli_tenantless");
        }
    }
}

[Collection(PostgresCollection.Name)]
public sealed class CohortCliTestsPostgres(PostgresContainerFixture fixture)
{
    private static readonly DateTimeOffset _asOf = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task DryRun_leaves_due_rows_and_retention_runs_untouched_and_apply_retires_due_rows_and_records_run()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var services = new ServiceCollection();
        services.AddDbContext<CliE2eDbContext>(o => o.UseNpgsql(db.MigratorConnectionString));
        services.AddCohort<CliE2eDbContext>(o => o.SingleTenant());
        services.AddSingleton<IRetentionRuleProvider>(
            new StaticRuleProvider(
                (
                    "cli-records",
                    new RetentionRule(RetentionPeriod.FromDays(30), RetentionStrategy.Purge)
                )
            )
        );
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(_asOf));

        await using var provider = services.BuildServiceProvider();
        await using (var seedScope = provider.CreateAsyncScope())
        {
            var context = seedScope.ServiceProvider.GetRequiredService<CliE2eDbContext>();
            await context.Database.EnsureCreatedAsync();

            context
                .Set<CliRecord>()
                .AddRange(
                    new CliRecord { Id = 1, Anchor = _asOf.AddDays(-60) },
                    new CliRecord { Id = 2, Anchor = _asOf.AddDays(-45) },
                    new CliRecord { Id = 3, Anchor = _asOf.AddDays(-5) }
                );
            await context.SaveChangesAsync();
        }

        var host = new PostgresFakeHost(provider);

        var dryOut = new StringWriter(CultureInfo.InvariantCulture);
        var dryErr = new StringWriter(CultureInfo.InvariantCulture);
        var dryHandled = await host.TryRunCohortCliAsync(
            ["cohort", "dry-run"],
            dryOut,
            dryErr,
            new StringReader("")
        );

        dryHandled.Should().BeTrue();
        dryErr.ToString().Should().BeEmpty();
        var dryText = dryOut.ToString();
        dryText.Should().Contain("CliRecord");
        dryText.Should().Contain("cli-records");
        dryText.Should().Contain("Purge");
        dryText.Should().Contain("WARNING / CAVEATS");
        dryText
            .Should()
            .Contain("Dry run complete. No rows were modified. Re-run with --apply to execute.");

        (await TestSqlHelpers.CountRowsAsync(db.MigratorConnectionString, "cli_records"))
            .Should()
            .Be(3, "dry-run must not delete due rows");
        (await TestSqlHelpers.CountRowsAsync(db.MigratorConnectionString, "retention_runs"))
            .Should()
            .Be(0, "dry-run must not insert retention_runs rows");

        var applyOut = new StringWriter(CultureInfo.InvariantCulture);
        var applyErr = new StringWriter(CultureInfo.InvariantCulture);
        var applyHandled = await host.TryRunCohortCliAsync(
            ["cohort", "dry-run", "--apply"],
            applyOut,
            applyErr,
            new StringReader("y\n")
        );

        applyHandled.Should().BeTrue();
        applyErr.ToString().Should().BeEmpty();
        var applyText = applyOut.ToString();
        applyText.Should().Contain("Proceed with live execution? [y/N]: ");
        applyText.Should().Contain("Affected");
        applyText.Should().Contain("CliRecord");

        (await TestSqlHelpers.CountRowsAsync(db.MigratorConnectionString, "cli_records"))
            .Should()
            .Be(1, "live --apply must retire the two due rows and retain the recent row");
        (await TestSqlHelpers.CountRowsAsync(db.MigratorConnectionString, "retention_runs"))
            .Should()
            .Be(1, "live --apply must record one run row in retention_runs");
    }

    [Retain("cli-records", nameof(Anchor))]
    [RetentionEntityId("20000000-0000-0000-0000-000000000003")]
    private sealed class CliRecord
    {
        public int Id { get; set; }
        public DateTimeOffset Anchor { get; set; }
    }

    private sealed class CliE2eDbContext(DbContextOptions<CliE2eDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureCohortTables();
            modelBuilder.Entity<CliRecord>().ToTable("cli_records");
        }
    }

    private sealed class PostgresFakeHost(IServiceProvider services) : IHost
    {
        public IServiceProvider Services => services;

        public Task StartAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public void Dispose() { }
    }
}
