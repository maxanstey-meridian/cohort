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

    [Fact]
    public void AllModuleNamespaces_AreNonEmpty()
    {
        _registryTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _holdsTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _retentionTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
        _erasureTypes.GetObjects(_cohortArchitecture).Should().NotBeEmpty();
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
}
