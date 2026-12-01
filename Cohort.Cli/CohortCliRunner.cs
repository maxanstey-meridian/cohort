using System.CommandLine;
using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Registry.Infrastructure;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Cli;

internal static class CohortCliRunner
{
    private const string DryRunCompleteMessage =
        "Dry run complete. No rows were modified. Re-run with --apply to execute.";

    private const string PreviewErrorsAbortMessage =
        "Preview reported errors; aborting live execution. No rows were modified.";

    private const string ConfirmPrompt = "Proceed with live execution? [y/N]: ";

    private const string NonInteractiveAbortMessage =
        "Aborted (non-interactive stdin; pass --yes to skip confirmation). No rows were modified.";

    private const string DeclinedAbortMessage = "Aborted. No rows were modified.";

    internal static async Task<int?> RunAsync(
        IServiceProvider services,
        string[] args,
        TextWriter stdout,
        TextWriter stderr,
        TextReader stdin,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(args);
        ArgumentNullException.ThrowIfNull(stdout);
        ArgumentNullException.ThrowIfNull(stderr);
        ArgumentNullException.ThrowIfNull(stdin);

        if (
            args.Length == 0
            || !string.Equals(args[0], "cohort", StringComparison.OrdinalIgnoreCase)
        )
        {
            return null;
        }

        var rootCommand = BuildCommandTree(services, stdout, stderr, stdin);
        var parseResult = rootCommand.Parse(args[1..]);

        // Disable System.CommandLine's default exception handler so OperationCanceledException
        // propagates to the host caller instead of being swallowed into an exit code.
        var invocationConfig = new InvocationConfiguration
        {
            Output = stdout,
            Error = stderr,
            EnableDefaultExceptionHandler = false,
        };

        return await parseResult
            .InvokeAsync(invocationConfig, cancellationToken)
            .ConfigureAwait(false);
    }

    private static RootCommand BuildCommandTree(
        IServiceProvider services,
        TextWriter stdout,
        TextWriter stderr,
        TextReader stdin
    )
    {
        var root = new RootCommand("Cohort retention CLI");

        var dryRunCommand = new Command(
            "dry-run",
            "Preview a retention sweep without modifying data or acquiring row locks."
        );

        var sweepTenantOption = new Option<Guid?>("--tenant")
        {
            Description = "Target a single tenant by GUID (MultiTenant mode only).",
        };
        var allTenantsOption = new Option<bool>("--all-tenants")
        {
            Description =
                "Preview all tenants from IRetentionTenantSource (default in MultiTenant mode).",
        };
        var sweepAtOption = new Option<string?>("--at")
        {
            Description =
                "Override the evaluation timestamp (ISO-8601 with explicit UTC 'Z' or numeric offset).",
        };
        var sweepApplyOption = new Option<bool>("--apply")
        {
            Description = "Prompt and execute the live retention sweep after previewing.",
        };
        var sweepYesOption = new Option<bool>("--yes")
        {
            Description = "Skip the interactive confirmation prompt when used with --apply.",
        };
        var sweepAllowUnlistedOption = new Option<bool>("--allow-unlisted-tenant")
        {
            Description = "Allow --tenant when not returned by IRetentionTenantSource.",
        };
        var sweepJurisdictionOption = new Option<string?>("--jurisdiction")
        {
            Description = "Override TenantContext.Jurisdiction for --tenant.",
        };
        var sweepTagOption = new Option<string[]>("--tag")
        {
            Description = "Override a TenantContext tag as key=value (repeatable).",
            AllowMultipleArgumentsPerToken = false,
        };

        dryRunCommand.Add(sweepTenantOption);
        dryRunCommand.Add(allTenantsOption);
        dryRunCommand.Add(sweepAtOption);
        dryRunCommand.Add(sweepApplyOption);
        dryRunCommand.Add(sweepYesOption);
        dryRunCommand.Add(sweepAllowUnlistedOption);
        dryRunCommand.Add(sweepJurisdictionOption);
        dryRunCommand.Add(sweepTagOption);

        dryRunCommand.SetAction(
            (parseResult, ct) =>
            {
                var input = new SweepCliInput(
                    parseResult.GetValue(sweepTenantOption),
                    parseResult.GetValue(allTenantsOption),
                    parseResult.GetValue(sweepAtOption),
                    parseResult.GetValue(sweepApplyOption),
                    parseResult.GetValue(sweepYesOption),
                    parseResult.GetValue(sweepAllowUnlistedOption),
                    parseResult.GetValue(sweepJurisdictionOption),
                    parseResult.GetValue(sweepTagOption) ?? []
                );
                return ExecuteSweepAsync(services, input, stdout, stderr, stdin, ct);
            }
        );

        var erasureCommand = new Command(
            "erasure",
            "Preview a data-subject erasure without modifying data or acquiring row locks."
        );

        var kindOption = new Option<string>("--kind")
        {
            Description = "The erasure subject kind matching [ErasureSubject].",
            Required = true,
        };
        var subjectOption = new Option<string>("--subject")
        {
            Description = "The erasure subject identifier.",
            Required = true,
        };
        var erasureTenantOption = new Option<Guid?>("--tenant")
        {
            Description = "Target a single tenant by GUID (MultiTenant mode only).",
        };
        var untenantedOption = new Option<bool>("--untenanted")
        {
            Description =
                "Target [RetentionTenantless] entities without a tenant scope (MultiTenant mode only).",
        };
        var erasureAtOption = new Option<string?>("--at")
        {
            Description =
                "Override the evaluation timestamp (ISO-8601 with explicit UTC 'Z' or numeric offset).",
        };
        var erasureApplyOption = new Option<bool>("--apply")
        {
            Description = "Prompt and execute the live data-subject erasure after previewing.",
        };
        var erasureYesOption = new Option<bool>("--yes")
        {
            Description = "Skip the interactive confirmation prompt when used with --apply.",
        };
        var erasureAllowUnlistedOption = new Option<bool>("--allow-unlisted-tenant")
        {
            Description = "Allow --tenant when not returned by IRetentionTenantSource.",
        };
        var erasureJurisdictionOption = new Option<string?>("--jurisdiction")
        {
            Description = "Override TenantContext.Jurisdiction for --tenant.",
        };
        var erasureTagOption = new Option<string[]>("--tag")
        {
            Description = "Override a TenantContext tag as key=value (repeatable).",
            AllowMultipleArgumentsPerToken = false,
        };

        erasureCommand.Add(kindOption);
        erasureCommand.Add(subjectOption);
        erasureCommand.Add(erasureTenantOption);
        erasureCommand.Add(untenantedOption);
        erasureCommand.Add(erasureAtOption);
        erasureCommand.Add(erasureApplyOption);
        erasureCommand.Add(erasureYesOption);
        erasureCommand.Add(erasureAllowUnlistedOption);
        erasureCommand.Add(erasureJurisdictionOption);
        erasureCommand.Add(erasureTagOption);

        erasureCommand.SetAction(
            (parseResult, ct) =>
            {
                var input = new ErasureCliInput(
                    parseResult.GetValue(kindOption) ?? string.Empty,
                    parseResult.GetValue(subjectOption) ?? string.Empty,
                    parseResult.GetValue(erasureTenantOption),
                    parseResult.GetValue(untenantedOption),
                    parseResult.GetValue(erasureAtOption),
                    parseResult.GetValue(erasureApplyOption),
                    parseResult.GetValue(erasureYesOption),
                    parseResult.GetValue(erasureAllowUnlistedOption),
                    parseResult.GetValue(erasureJurisdictionOption),
                    parseResult.GetValue(erasureTagOption) ?? []
                );
                return ExecuteErasureAsync(services, input, stdout, stderr, stdin, ct);
            }
        );

        dryRunCommand.Add(erasureCommand);
        root.Add(dryRunCommand);

        var inventoryCommand = new Command(
            "inventory",
            "Inspect registered retention entities, categories, and exemptions without opening a database connection."
        );

        var inventoryJsonOption = new Option<bool>("--json")
        {
            Description = "Output the retention inventory as formatted JSON.",
        };

        inventoryCommand.Add(inventoryJsonOption);
        inventoryCommand.SetAction(
            (parseResult, ct) =>
                ExecuteInventoryAsync(
                    services,
                    parseResult.GetValue(inventoryJsonOption),
                    stdout,
                    stderr,
                    ct
                )
        );

        root.Add(inventoryCommand);
        return root;
    }

    private static async Task<int> ExecuteSweepAsync(
        IServiceProvider services,
        SweepCliInput input,
        TextWriter stdout,
        TextWriter stderr,
        TextReader stdin,
        CancellationToken cancellationToken
    )
    {
        if (!TryParseAt(input.AtRaw, stderr, out var at))
        {
            return 1;
        }

        if (!TryParseTags(input.RawTags, stderr, out var tags))
        {
            return 1;
        }

        if (!TryResolveHostServices(services, stderr, out var options, out var scopeFactory))
        {
            return 1;
        }

        var passes = new List<SweepPass>();
        var hasErrors = false;
        var isMultiPass = false;

        if (options.TenancyMode == TenancyMode.SingleTenant)
        {
            if (
                input.TenantId.HasValue
                || input.AllTenants
                || input.AllowUnlistedTenant
                || input.Jurisdiction is not null
                || tags.Count > 0
            )
            {
                stderr.WriteLine(
                    "Options --tenant, --all-tenants, --allow-unlisted-tenant, --jurisdiction, and --tag cannot be used in SingleTenant mode."
                );
                return 1;
            }

            passes.Add(
                new SweepPass(
                    RetentionSweepRequest.Untenanted(at),
                    SectionHeader: null,
                    "untenanted"
                )
            );
        }
        else
        {
            if (input.TenantId.HasValue && input.AllTenants)
            {
                stderr.WriteLine("Options --tenant and --all-tenants are mutually exclusive.");
                return 1;
            }

            if (
                !input.TenantId.HasValue
                && (input.AllowUnlistedTenant || input.Jurisdiction is not null || tags.Count > 0)
            )
            {
                stderr.WriteLine(
                    "Options --allow-unlisted-tenant, --jurisdiction, and --tag require --tenant."
                );
                return 1;
            }

            if (input.TenantId is { } tenantId)
            {
                var resolved = await ResolveTenantContextAsync(
                        scopeFactory,
                        tenantId,
                        input.AllowUnlistedTenant,
                        input.Jurisdiction,
                        tags,
                        stderr,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (resolved is null)
                {
                    return 1;
                }

                passes.Add(
                    new SweepPass(
                        RetentionSweepRequest.Tenanted(resolved, at),
                        SectionHeader: null,
                        $"tenant '{resolved.Id}'"
                    )
                );
            }
            else
            {
                isMultiPass = true;
                var tenants = await LoadAllTenantsAsync(scopeFactory, stderr, cancellationToken)
                    .ConfigureAwait(false);
                if (tenants is null)
                {
                    return 1;
                }

                foreach (var tenant in tenants)
                {
                    if (tenant is null)
                    {
                        stderr.WriteLine(
                            "IRetentionTenantSource returned a null TenantContext; skipping entry."
                        );
                        hasErrors = true;
                        continue;
                    }

                    passes.Add(
                        new SweepPass(
                            RetentionSweepRequest.Tenanted(tenant, at),
                            SectionHeader: $"Tenant: {tenant.Id}",
                            ScopeLabel: $"tenant '{tenant.Id}'"
                        )
                    );
                }

                var tenantlessCheck = await HasRetainedTenantlessEntitiesAsync(
                        scopeFactory,
                        stderr,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (tenantlessCheck.Failed)
                {
                    hasErrors = true;
                }
                else if (tenantlessCheck.HasTenantless)
                {
                    passes.Add(
                        new SweepPass(
                            RetentionSweepRequest.Untenanted(at),
                            SectionHeader: "Tenantless",
                            ScopeLabel: "untenanted"
                        )
                    );
                }
            }
        }

        var allCaveats = new List<string>();
        var previewMissing = false;

        for (var i = 0; i < passes.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var pass = passes[i];

            try
            {
                await using var scope = scopeFactory.CreateAsyncScope();
                var preview = scope.ServiceProvider.GetService<IRetentionPreview>();
                if (preview is null)
                {
                    stderr.WriteLine(
                        "IRetentionPreview is not registered; ensure AddCohort<TContext>(...) is configured."
                    );
                    previewMissing = true;
                    break;
                }

                var result = await preview
                    .PreviewSweepAsync(pass.Request, cancellationToken)
                    .ConfigureAwait(false);

                if (i > 0)
                {
                    stdout.WriteLine();
                }

                CohortCliFormatter.WritePreviewTable(stdout, result.Counts, pass.SectionHeader);

                if (result.Caveats is { Count: > 0 })
                {
                    allCaveats.AddRange(result.Caveats);
                }

                if (result.EntityFailures is { Count: > 0 })
                {
                    CohortCliFormatter.WriteEntityFailures(
                        stderr,
                        result.EntityFailures,
                        isMultiPass ? pass.ScopeLabel : null
                    );
                    hasErrors = true;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                stderr.WriteLine(
                    isMultiPass
                        ? $"Preview failed for {pass.ScopeLabel}: {ex.Message}"
                        : $"Preview failed: {ex.Message}"
                );
                hasErrors = true;
            }
        }

        if (previewMissing)
        {
            return 1;
        }

        CohortCliFormatter.WriteCaveatsBanner(stdout, allCaveats);

        if (!input.Apply)
        {
            if (!hasErrors)
            {
                stdout.WriteLine(DryRunCompleteMessage);
            }

            return hasErrors ? 1 : 0;
        }

        if (hasErrors)
        {
            stderr.WriteLine(PreviewErrorsAbortMessage);
            return 1;
        }

        if (!input.Yes)
        {
            var confirmed = await ConfirmApplyAsync(stdout, stdin, cancellationToken)
                .ConfigureAwait(false);
            if (!confirmed)
            {
                return 0;
            }
        }

        var hasLiveErrors = false;
        for (var i = 0; i < passes.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var pass = passes[i];

            try
            {
                await using var scope = scopeFactory.CreateAsyncScope();
                var sweep = scope.ServiceProvider.GetService<IRetentionSweep>();
                if (sweep is null)
                {
                    stderr.WriteLine(
                        "IRetentionSweep is not registered; ensure AddCohort<TContext>(...) is configured."
                    );
                    return 1;
                }

                var liveResult = await sweep
                    .ExecuteAsync(pass.Request, cancellationToken)
                    .ConfigureAwait(false);

                if (i > 0)
                {
                    stdout.WriteLine();
                }

                CohortCliFormatter.WriteLiveTable(stdout, liveResult.Counts, pass.SectionHeader);

                if (liveResult.EntityFailures is { Count: > 0 })
                {
                    CohortCliFormatter.WriteEntityFailures(
                        stderr,
                        liveResult.EntityFailures,
                        isMultiPass ? pass.ScopeLabel : null
                    );
                    hasLiveErrors = true;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                stderr.WriteLine(
                    isMultiPass
                        ? $"Live sweep failed for {pass.ScopeLabel}: {ex.Message}"
                        : $"Live sweep failed: {ex.Message}"
                );
                hasLiveErrors = true;
            }
        }

        return hasLiveErrors ? 1 : 0;
    }

    private static async Task<int> ExecuteErasureAsync(
        IServiceProvider services,
        ErasureCliInput input,
        TextWriter stdout,
        TextWriter stderr,
        TextReader stdin,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrWhiteSpace(input.Kind))
        {
            stderr.WriteLine("Option --kind must be a non-empty string.");
            return 1;
        }

        if (string.IsNullOrWhiteSpace(input.Subject))
        {
            stderr.WriteLine("Option --subject must be a non-empty string.");
            return 1;
        }

        if (!TryParseAt(input.AtRaw, stderr, out var at))
        {
            return 1;
        }

        if (!TryParseTags(input.RawTags, stderr, out var tags))
        {
            return 1;
        }

        if (!TryResolveHostServices(services, stderr, out var options, out var scopeFactory))
        {
            return 1;
        }

        var scopeObj = ErasureScope.For(input.Kind, input.Subject);
        RetentionErasureRequest request;

        if (options.TenancyMode == TenancyMode.SingleTenant)
        {
            if (
                input.TenantId.HasValue
                || input.Untenanted
                || input.AllowUnlistedTenant
                || input.Jurisdiction is not null
                || tags.Count > 0
            )
            {
                stderr.WriteLine(
                    "Options --tenant, --untenanted, --allow-unlisted-tenant, --jurisdiction, and --tag cannot be used in SingleTenant mode."
                );
                return 1;
            }

            request = RetentionErasureRequest.Untenanted(scopeObj, at);
        }
        else
        {
            if (input.TenantId.HasValue && input.Untenanted)
            {
                stderr.WriteLine("Options --tenant and --untenanted are mutually exclusive.");
                return 1;
            }

            if (!input.TenantId.HasValue && !input.Untenanted)
            {
                stderr.WriteLine(
                    "In MultiTenant mode, cohort dry-run erasure requires either --tenant <guid> or --untenanted."
                );
                return 1;
            }

            if (
                input.Untenanted
                && (input.AllowUnlistedTenant || input.Jurisdiction is not null || tags.Count > 0)
            )
            {
                stderr.WriteLine(
                    "Options --allow-unlisted-tenant, --jurisdiction, and --tag cannot be used with --untenanted."
                );
                return 1;
            }

            if (input.TenantId is { } tenantId)
            {
                var resolved = await ResolveTenantContextAsync(
                        scopeFactory,
                        tenantId,
                        input.AllowUnlistedTenant,
                        input.Jurisdiction,
                        tags,
                        stderr,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (resolved is null)
                {
                    return 1;
                }

                request = RetentionErasureRequest.Tenanted(resolved, scopeObj, at);
            }
            else
            {
                request = RetentionErasureRequest.Untenanted(scopeObj, at);
            }
        }

        var hasErrors = false;
        var allCaveats = new List<string>();

        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var preview = scope.ServiceProvider.GetService<IRetentionPreview>();
            if (preview is null)
            {
                stderr.WriteLine(
                    "IRetentionPreview is not registered; ensure AddCohort<TContext>(...) is configured."
                );
                return 1;
            }

            var result = await preview
                .PreviewErasureAsync(request, cancellationToken)
                .ConfigureAwait(false);

            CohortCliFormatter.WritePreviewTable(stdout, result.Counts);

            if (result.Caveats is { Count: > 0 })
            {
                allCaveats.AddRange(result.Caveats);
            }

            if (result.EntityFailures is { Count: > 0 })
            {
                CohortCliFormatter.WriteEntityFailures(stderr, result.EntityFailures);
                hasErrors = true;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            stderr.WriteLine($"Preview failed: {ex.Message}");
            hasErrors = true;
        }

        CohortCliFormatter.WriteCaveatsBanner(stdout, allCaveats);

        if (!input.Apply)
        {
            if (!hasErrors)
            {
                stdout.WriteLine(DryRunCompleteMessage);
            }

            return hasErrors ? 1 : 0;
        }

        if (hasErrors)
        {
            stderr.WriteLine(PreviewErrorsAbortMessage);
            return 1;
        }

        if (!input.Yes)
        {
            var confirmed = await ConfirmApplyAsync(stdout, stdin, cancellationToken)
                .ConfigureAwait(false);
            if (!confirmed)
            {
                return 0;
            }
        }

        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var erasure = scope.ServiceProvider.GetService<IRetentionErasure>();
            if (erasure is null)
            {
                stderr.WriteLine(
                    "IRetentionErasure is not registered; ensure AddCohort<TContext>(...) is configured."
                );
                return 1;
            }

            var liveResult = await erasure
                .ExecuteAsync(request, cancellationToken)
                .ConfigureAwait(false);

            CohortCliFormatter.WriteLiveTable(
                stdout,
                liveResult.Counts,
                erasureComplete: liveResult.Complete
            );

            if (liveResult.EntityFailures is { Count: > 0 })
            {
                CohortCliFormatter.WriteEntityFailures(stderr, liveResult.EntityFailures);
                return 1;
            }

            return 0;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            stderr.WriteLine($"Live erasure failed: {ex.Message}");
            return 1;
        }
    }

    private static async Task<int> ExecuteInventoryAsync(
        IServiceProvider services,
        bool outputJson,
        TextWriter stdout,
        TextWriter stderr,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (!TryResolveHostServices(services, stderr, out _, out var scopeFactory))
        {
            return 1;
        }

        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var inventory = scope.ServiceProvider.GetService<IRetentionInventory>();
            if (inventory is null)
            {
                stderr.WriteLine(
                    "IRetentionInventory is not registered; ensure AddCohort<TContext>(...) is configured."
                );
                return 1;
            }

            var snapshot = inventory.GetSnapshot();

            if (outputJson)
            {
                CohortCliFormatter.WriteInventoryJson(stdout, snapshot);
            }
            else
            {
                CohortCliFormatter.WriteInventory(stdout, snapshot);
            }

            return 0;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (CohortReadinessException ex)
        {
            stderr.WriteLine(ex.Message);
            return 1;
        }
        catch (Exception ex)
        {
            stderr.WriteLine($"Inventory failed: {ex.Message}");
            return 1;
        }
    }

    private static bool TryResolveHostServices(
        IServiceProvider services,
        TextWriter stderr,
        out CohortOptions options,
        out IServiceScopeFactory scopeFactory
    )
    {
        var resolvedOptions = services.GetService<CohortOptions>();
        if (resolvedOptions is null)
        {
            stderr.WriteLine(
                "Cohort is not registered; call AddCohort<TContext>(...) before TryRunCohortCliAsync."
            );
            options = null!;
            scopeFactory = null!;
            return false;
        }

        if (
            resolvedOptions.TenancyMode is not (TenancyMode.SingleTenant or TenancyMode.MultiTenant)
        )
        {
            stderr.WriteLine(
                $"Cohort TenancyMode '{resolvedOptions.TenancyMode}' is not configured; call SingleTenant() or MultiTenant(...) in AddCohort<TContext>(...)."
            );
            options = null!;
            scopeFactory = null!;
            return false;
        }

        var resolvedScopeFactory = services.GetService<IServiceScopeFactory>();
        if (resolvedScopeFactory is null)
        {
            stderr.WriteLine(
                "IServiceScopeFactory is not registered in the host service provider."
            );
            options = null!;
            scopeFactory = null!;
            return false;
        }

        options = resolvedOptions;
        scopeFactory = resolvedScopeFactory;
        return true;
    }

    private static async Task<TenantContext?> ResolveTenantContextAsync(
        IServiceScopeFactory scopeFactory,
        Guid tenantId,
        bool allowUnlistedTenant,
        string? jurisdictionOverride,
        Dictionary<string, string> tagOverrides,
        TextWriter stderr,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var tenantSource = scope.ServiceProvider.GetService<IRetentionTenantSource>();
            if (tenantSource is null)
            {
                return new TenantContext(
                    tenantId,
                    jurisdictionOverride,
                    tagOverrides.Count > 0 ? tagOverrides : null
                );
            }

            var executionScope = scope.ServiceProvider.GetService<IRetentionExecutionScope>()
                ?? RetentionExecutionScope.Unisolated;
            IReadOnlyList<TenantContext> tenants = [];
            await executionScope
                .RunAsync(
                    new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration),
                    async () =>
                    {
                        tenants = await tenantSource
                            .GetTenantsAsync(cancellationToken)
                            .ConfigureAwait(false)
                            ?? [];
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            TenantContext? matched = null;
            foreach (var candidate in tenants)
            {
                if (candidate is not null && candidate.Id == tenantId)
                {
                    matched = candidate;
                    break;
                }
            }

            if (matched is not null)
            {
                var effectiveJurisdiction = jurisdictionOverride ?? matched.Jurisdiction;
                IReadOnlyDictionary<string, string>? effectiveTags;
                if (tagOverrides.Count == 0)
                {
                    effectiveTags = matched.Tags;
                }
                else
                {
                    var merged = new Dictionary<string, string>(
                        matched.Tags,
                        StringComparer.Ordinal
                    );
                    foreach (var (key, value) in tagOverrides)
                    {
                        merged[key] = value;
                    }

                    effectiveTags = merged;
                }

                return new TenantContext(matched.Id, effectiveJurisdiction, effectiveTags);
            }

            if (allowUnlistedTenant || jurisdictionOverride is not null || tagOverrides.Count > 0)
            {
                return new TenantContext(
                    tenantId,
                    jurisdictionOverride,
                    tagOverrides.Count > 0 ? tagOverrides : null
                );
            }

            stderr.WriteLine(
                $"Tenant '{tenantId}' was not returned by IRetentionTenantSource. Pass --allow-unlisted-tenant (or explicit --jurisdiction / --tag overrides) to target it anyway."
            );
            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            stderr.WriteLine($"Failed to resolve tenant '{tenantId}': {ex.Message}");
            return null;
        }
    }

    private static async Task<IReadOnlyList<TenantContext>?> LoadAllTenantsAsync(
        IServiceScopeFactory scopeFactory,
        TextWriter stderr,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var tenantSource = scope.ServiceProvider.GetService<IRetentionTenantSource>();
            if (tenantSource is null)
            {
                stderr.WriteLine(
                    "IRetentionTenantSource is not registered; register one or pass --tenant <guid>."
                );
                return null;
            }

            var executionScope = scope.ServiceProvider.GetService<IRetentionExecutionScope>()
                ?? RetentionExecutionScope.Unisolated;
            IReadOnlyList<TenantContext> tenants = [];
            await executionScope
                .RunAsync(
                    new RetentionExecutionContext.System(RetentionSystemWork.TenantEnumeration),
                    async () =>
                    {
                        tenants = await tenantSource
                            .GetTenantsAsync(cancellationToken)
                            .ConfigureAwait(false)
                            ?? [];
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            return tenants;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            stderr.WriteLine(
                $"Failed to retrieve tenants from IRetentionTenantSource: {ex.Message}"
            );
            return null;
        }
    }

    private static async Task<TenantlessCheckResult> HasRetainedTenantlessEntitiesAsync(
        IServiceScopeFactory scopeFactory,
        TextWriter stderr,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var accessor = scope.ServiceProvider.GetService<ICohortDbContextAccessor>();
            var dbContext = accessor?.TryGetDbContext();
            if (dbContext is null)
            {
                return new TenantlessCheckResult(HasTenantless: false, Failed: false);
            }

            var hasTenantless = EfRetentionRegistry.HasRetainedTenantlessEntities(dbContext.Model);
            return new TenantlessCheckResult(HasTenantless: hasTenantless, Failed: false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            stderr.WriteLine(
                $"Failed to inspect host DbContext model for [RetentionTenantless] entities: {ex.Message}"
            );
            return new TenantlessCheckResult(HasTenantless: false, Failed: true);
        }
    }

    private static async Task<bool> ConfirmApplyAsync(
        TextWriter stdout,
        TextReader stdin,
        CancellationToken cancellationToken
    )
    {
        stdout.Write(ConfirmPrompt);
        await stdout.FlushAsync(cancellationToken).ConfigureAwait(false);

        var response = await stdin.ReadLineAsync(cancellationToken).ConfigureAwait(false);
        if (response is null)
        {
            stdout.WriteLine(NonInteractiveAbortMessage);
            return false;
        }

        var trimmed = response.Trim();
        if (
            !string.Equals(trimmed, "y", StringComparison.OrdinalIgnoreCase)
            && !string.Equals(trimmed, "yes", StringComparison.OrdinalIgnoreCase)
        )
        {
            stdout.WriteLine(DeclinedAbortMessage);
            return false;
        }

        return true;
    }

    private static bool TryParseAt(string? raw, TextWriter stderr, out DateTimeOffset? at)
    {
        if (raw is null)
        {
            at = null;
            return true;
        }

        var trimmed = raw.Trim();
        if (
            !HasExplicitOffset(trimmed)
            || !DateTimeOffset.TryParse(
                trimmed,
                CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind,
                out var parsed
            )
        )
        {
            stderr.WriteLine(
                $"Invalid --at value '{raw}'. Expected an ISO-8601 timestamp with an explicit UTC 'Z' or numeric offset (for example, 2026-01-01T00:00:00Z or 2026-01-01T02:00:00+02:00)."
            );
            at = null;
            return false;
        }

        at = parsed;
        return true;
    }

    private static bool HasExplicitOffset(string value)
    {
        if (value.Length == 0)
        {
            return false;
        }

        var last = value[^1];
        if (last is 'Z' or 'z')
        {
            return true;
        }

        // Match +/-HH:MM suffix (6 characters).
        if (
            value.Length >= 6
            && value[^6] is '+' or '-'
            && value[^3] == ':'
            && char.IsAsciiDigit(value[^5])
            && char.IsAsciiDigit(value[^4])
            && char.IsAsciiDigit(value[^2])
            && char.IsAsciiDigit(value[^1])
        )
        {
            return true;
        }

        // Match +/-HHMM suffix when a time separator is present so bare dates cannot match.
        if (
            value.Length >= 5
            && (value.Contains('T') || value.Contains('t') || value.Contains(' '))
            && value[^5] is '+' or '-'
            && char.IsAsciiDigit(value[^4])
            && char.IsAsciiDigit(value[^3])
            && char.IsAsciiDigit(value[^2])
            && char.IsAsciiDigit(value[^1])
        )
        {
            return true;
        }

        return false;
    }

    private static bool TryParseTags(
        string[] rawTags,
        TextWriter stderr,
        out Dictionary<string, string> tags
    )
    {
        tags = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var rawTag in rawTags)
        {
            var separatorIndex = rawTag.IndexOf('=', StringComparison.Ordinal);
            if (separatorIndex <= 0)
            {
                stderr.WriteLine(
                    $"Invalid --tag value '{rawTag}'. Expected key=value with a non-empty key."
                );
                return false;
            }

            var key = rawTag[..separatorIndex];
            if (string.IsNullOrWhiteSpace(key))
            {
                stderr.WriteLine(
                    $"Invalid --tag value '{rawTag}'. Expected key=value with a non-empty key."
                );
                return false;
            }

            var value = rawTag[(separatorIndex + 1)..];
            tags[key] = value;
        }

        return true;
    }

    private sealed record SweepCliInput(
        Guid? TenantId,
        bool AllTenants,
        string? AtRaw,
        bool Apply,
        bool Yes,
        bool AllowUnlistedTenant,
        string? Jurisdiction,
        string[] RawTags
    );

    private sealed record ErasureCliInput(
        string Kind,
        string Subject,
        Guid? TenantId,
        bool Untenanted,
        string? AtRaw,
        bool Apply,
        bool Yes,
        bool AllowUnlistedTenant,
        string? Jurisdiction,
        string[] RawTags
    );

    private sealed record SweepPass(
        RetentionSweepRequest Request,
        string? SectionHeader,
        string ScopeLabel
    );

    private sealed record TenantlessCheckResult(bool HasTenantless, bool Failed);
}
