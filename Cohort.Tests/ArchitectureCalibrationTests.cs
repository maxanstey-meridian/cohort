using ArchUnitNET.Domain;
using ArchUnitNET.Fluent.Syntax.Elements.Types;
using ArchUnitNET.Loader;
using ArchUnitNET.xUnit;
using Cohort.Domain;
using FluentAssertions;
using Xunit;
using static ArchUnitNET.Fluent.ArchRuleDefinition;

namespace Cohort.Tests;

public sealed class ArchitectureCalibrationTests
{
    private static readonly Architecture _cohortArchitecture = new ArchLoader()
        .LoadAssemblies(typeof(HoldGuard).Assembly)
        .Build();

    private static readonly GivenTypesConjunctionWithDescription _registryTypes = Types()
        .That()
        .ResideInNamespaceMatching(@"^Cohort\.Modules\.Registry(\.|$)")
        .As("Cohort.Modules.Registry");

    private static readonly GivenTypesConjunctionWithDescription _holdsTypes = Types()
        .That()
        .ResideInNamespaceMatching(@"^Cohort\.Modules\.Holds(\.|$)")
        .As("Cohort.Modules.Holds");

    private static readonly GivenTypesConjunctionWithDescription _retentionTypes = Types()
        .That()
        .ResideInNamespaceMatching(@"^Cohort\.Modules\.Retention(\.|$)")
        .As("Cohort.Modules.Retention");

    private static readonly GivenTypesConjunctionWithDescription _erasureTypes = Types()
        .That()
        .ResideInNamespaceMatching(@"^Cohort\.Modules\.Erasure(\.|$)")
        .As("Cohort.Modules.Erasure");

    private static readonly GivenTypesConjunctionWithDescription _domainTypes = Types()
        .That()
        .ResideInNamespaceMatching(@"^Cohort\.Domain(\.|$)")
        .As("Cohort.Domain");

    private static readonly GivenTypesConjunctionWithDescription _applicationTypes = Types()
        .That()
        .ResideInNamespaceMatching(@"^Cohort\.Application(\.|$)")
        .As("Cohort.Application");

    [Fact]
    public void AllModuleNamespaces_AreNonEmpty()
    {
        _registryTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _holdsTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _retentionTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _erasureTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _domainTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _applicationTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
    }

    [Fact]
    public void Domain_HasZeroDependencyOnOuterLayersOrFrameworks()
    {
        Types()
            .That()
            .Are(_domainTypes)
            .Should()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Cohort\.Application(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Cohort\.Hosting(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Cohort\.Migrations(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Cohort\.Modules(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Microsoft\.EntityFrameworkCore(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Npgsql(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Cronos(\.|$)")
            .Check(_cohortArchitecture);
    }

    [Fact]
    public void Application_HasZeroDependencyOnInfrastructureNamespaces()
    {
        Types()
            .That()
            .Are(_applicationTypes)
            .Should()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"(^|\.)Infrastructure(\.|$)")
            .Check(_cohortArchitecture);
    }

    [Fact]
    public void Modules_DoNotDependOnSiblingInternals()
    {
        var modules = new (string Name, GivenTypesConjunctionWithDescription Types)[]
        {
            ("Registry", _registryTypes),
            ("Holds", _holdsTypes),
            ("Retention", _retentionTypes),
            ("Erasure", _erasureTypes),
        };

        foreach (var (moduleName, moduleTypes) in modules)
        {
            foreach (var (siblingName, _) in modules)
            {
                if (string.Equals(moduleName, siblingName, StringComparison.Ordinal))
                {
                    continue;
                }

                Types()
                    .That()
                    .Are(moduleTypes)
                    .Should()
                    .NotDependOnAnyTypesThat()
                    .ResideInNamespaceMatching(
                        $@"^Cohort\.Modules\.{siblingName}\.(Domain|Application|Infrastructure)(\.|$)"
                    )
                    .Check(_cohortArchitecture);
            }
        }
    }

    [Fact]
    public void RegistryModule_DoesNotDependOnSiblingModules()
    {
        Types()
            .That()
            .Are(_registryTypes)
            .Should()
            .NotDependOnAny(_holdsTypes)
            .AndShould()
            .NotDependOnAny(_retentionTypes)
            .AndShould()
            .NotDependOnAny(_erasureTypes)
            .Check(_cohortArchitecture);
    }

    [Fact]
    public void HoldsModule_DoesNotDependOnRetentionOrErasure()
    {
        Types()
            .That()
            .Are(_holdsTypes)
            .Should()
            .NotDependOnAny(_retentionTypes)
            .AndShould()
            .NotDependOnAny(_erasureTypes)
            .Check(_cohortArchitecture);
    }

    [Fact]
    public void RetentionModule_DoesNotDependOnErasure()
    {
        Types()
            .That()
            .Are(_retentionTypes)
            .Should()
            .NotDependOnAny(_erasureTypes)
            .Check(_cohortArchitecture);
    }

    [Fact]
    public void Modules_Contracts_Contain_Only_Interfaces_And_Data_Contracts()
    {
        var contractNamespacePattern = new System.Text.RegularExpressions.Regex(
            @"^Cohort\.Modules\.[^.]+\.Contracts(\.|$)",
            System.Text.RegularExpressions.RegexOptions.Compiled
        );

        var contractTypes = typeof(HoldGuard)
            .Assembly.GetTypes()
            .Where(t =>
                t.Namespace is not null
                && contractNamespacePattern.IsMatch(t.Namespace)
                && !t.IsDefined(
                    typeof(System.Runtime.CompilerServices.CompilerGeneratedAttribute),
                    inherit: false
                )
            )
            .ToList();

        contractTypes.Should().NotBeEmpty();

        foreach (var type in contractTypes)
        {
            var isRecord = type.IsClass && type.GetMethod("<Clone>$") is not null;
            var isAllowedKind =
                type.IsInterface
                || type.IsEnum
                || typeof(Delegate).IsAssignableFrom(type)
                || isRecord;

            isAllowedKind
                .Should()
                .BeTrue(
                    $"type '{type.FullName}' in Modules.*.Contracts must be an interface, enum, delegate, or pure contract record"
                );
            typeof(IDisposable)
                .IsAssignableFrom(type)
                .Should()
                .BeFalse($"contract type '{type.FullName}' must not implement IDisposable");
            typeof(IAsyncDisposable)
                .IsAssignableFrom(type)
                .Should()
                .BeFalse($"contract type '{type.FullName}' must not implement IAsyncDisposable");
        }

        Types()
            .That()
            .ResideInNamespaceMatching(@"^Cohort\.Modules\.[^.]+\.Contracts(\.|$)")
            .Should()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Cohort\.(?:.+\.)?Infrastructure(\.|$)")
            .AndShould()
            .NotDependOnAnyTypesThat()
            .ResideInNamespaceMatching(@"^Npgsql(\.|$)")
            .Check(_cohortArchitecture);
    }
}
