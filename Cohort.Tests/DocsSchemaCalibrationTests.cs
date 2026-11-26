using System.Text.Json;
using Cohort.Tests.Support;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests;

public sealed class DocsSchemaCalibrationTests
{
    private static readonly string[] _canonicalSlices =
    [
        "readiness",
        "holds",
        "sweep-purge",
        "sweep-strategies",
        "fk-graph",
        "erasure",
        "host-delete",
        "runtime",
        "worker",
    ];

    private static readonly string[] _capabilityCollections =
    [
        "strategies",
        "fkActions",
        "efMappings",
        "softDeleteShapes",
        "runtimeModes",
        "readinessRefusals",
    ];

    [Fact]
    public void CapabilitiesJson_MatchesPinnedSchemaAndCanonicalSlices()
    {
        var path = Path.Combine(TestRepoPaths.FindRepoRoot(), "docs", "capabilities.json");
        File.Exists(path).Should().BeTrue($"expected {path} to exist");

        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var root = document.RootElement;

        root.GetProperty("schemaVersion").GetInt32().Should().Be(1);

        var slicesElement = root.GetProperty("slices");
        slicesElement.ValueKind.Should().Be(JsonValueKind.Array);

        var sliceIds = new List<string>();
        foreach (var slice in slicesElement.EnumerateArray())
        {
            var id = ReadRequiredString(slice, "id");
            _ = ReadRequiredString(slice, "description");
            sliceIds.Add(id);
        }

        sliceIds.Should().OnlyHaveUniqueItems();
        sliceIds.Should().BeEquivalentTo(_canonicalSlices);

        var canonicalSet = _canonicalSlices.ToHashSet(StringComparer.Ordinal);

        foreach (var collectionName in _capabilityCollections)
        {
            var items = root.GetProperty(collectionName);
            items.ValueKind.Should().Be(JsonValueKind.Array);
            items.GetArrayLength().Should().BeGreaterThan(0, $"{collectionName} must not be empty");

            var ids = new List<string>();
            foreach (var item in items.EnumerateArray())
            {
                var id = ReadRequiredString(item, "id");
                var slice = ReadRequiredString(item, "slice");
                _ = ReadRequiredString(item, "description");

                canonicalSet
                    .Should()
                    .Contain(slice, $"{collectionName}.{id} must reference a canonical slice");
                ids.Add(id);
            }

            ids.Should().OnlyHaveUniqueItems($"{collectionName} IDs must be unique");
        }
    }

    [Fact]
    public void RulingsJson_MatchesPinnedSchemaAndCanonicalSlices()
    {
        var path = Path.Combine(TestRepoPaths.FindRepoRoot(), "docs", "rulings.json");
        File.Exists(path).Should().BeTrue($"expected {path} to exist");

        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var root = document.RootElement;

        root.GetProperty("schemaVersion").GetInt32().Should().Be(1);

        var rulingsElement = root.GetProperty("rulings");
        rulingsElement.ValueKind.Should().Be(JsonValueKind.Array);
        rulingsElement.GetArrayLength().Should().Be(18);

        var canonicalSet = _canonicalSlices.ToHashSet(StringComparer.Ordinal);
        var ids = new List<string>();

        foreach (var ruling in rulingsElement.EnumerateArray())
        {
            var id = ReadRequiredString(ruling, "id");
            var slice = ReadRequiredString(ruling, "slice");
            _ = ReadRequiredString(ruling, "title");
            _ = ReadRequiredString(ruling, "summary");
            _ = ReadRequiredString(ruling, "rule");

            canonicalSet.Should().Contain(slice, $"ruling '{id}' must reference a canonical slice");
            ids.Add(id);
        }

        ids.Should().OnlyHaveUniqueItems("ruling IDs must be unique");
    }

    [Fact]
    public void PublicApiJson_MatchesPinnedSchemaAndCanonicalSlices()
    {
        var path = Path.Combine(TestRepoPaths.FindRepoRoot(), "docs", "public-api.json");
        File.Exists(path).Should().BeTrue($"expected {path} to exist");

        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var root = document.RootElement;

        root.GetProperty("schemaVersion").GetInt32().Should().Be(1);

        var symbolsElement = root.GetProperty("symbols");
        symbolsElement.ValueKind.Should().Be(JsonValueKind.Array);
        symbolsElement.GetArrayLength().Should().BeGreaterThan(0, "symbols must not be empty");

        var canonicalSet = _canonicalSlices.ToHashSet(StringComparer.Ordinal);
        var symbols = new List<string>();

        foreach (var entry in symbolsElement.EnumerateArray())
        {
            var symbol = ReadRequiredString(entry, "symbol");
            var slice = ReadRequiredString(entry, "slice");

            symbol
                .Should()
                .NotContainAny(
                    ["<", ">", "(", ")", "`"],
                    $"symbol '{symbol}' must be unparameterised"
                );
            canonicalSet
                .Should()
                .Contain(slice, $"symbol '{symbol}' must reference a canonical slice");
            symbols.Add(symbol);
        }

        symbols.Should().OnlyHaveUniqueItems("public API symbols must be unique");
    }

    private static string ReadRequiredString(JsonElement element, string propertyName)
    {
        element
            .TryGetProperty(propertyName, out var property)
            .Should()
            .BeTrue($"expected property '{propertyName}'");
        property.ValueKind.Should().Be(JsonValueKind.String);
        var value = property.GetString();
        value.Should().NotBeNullOrWhiteSpace($"property '{propertyName}' must not be blank");
        return value!;
    }
}
