#:property ManagePackageVersionsCentrally=false
#:property TreatWarningsAsErrors=true
#:package Microsoft.CodeAnalysis.CSharp@5.0.0

using System.Buffers;
using System.Text;
using System.Text.Json;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

try
{
    var repoRoot = Discoverer.ResolveRepoRoot(args);
    var rows = Discoverer.DiscoverRows(repoRoot);
    var buffer = new ArrayBufferWriter<byte>(256);

    foreach (var row in rows)
    {
        buffer.Clear();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("id", row.Id);
            writer.WriteString("slice", row.Slice);
            writer.WriteString("where", row.Where);
            writer.WriteEndObject();
        }

        Console.WriteLine(Encoding.UTF8.GetString(buffer.WrittenSpan));
    }

    return 0;
}
catch (DiscoveryException ex)
{
    Console.Error.WriteLine($"rows.cs: {ex.Message}");
    return 1;
}
catch (Exception ex) when (ex is IOException or JsonException or UnauthorizedAccessException)
{
    Console.Error.WriteLine($"rows.cs: {ex.Message}");
    return 1;
}

file sealed class DiscoveryException : Exception
{
    public DiscoveryException(string message)
        : base(message) { }
}

file sealed record OracleRow(string Id, string Slice, string Where);

file static class Discoverer
{
    private static readonly (string ArrayName, string Prefix)[] _capabilityArrays =
    [
        ("strategies", "cap_strategy_"),
        ("fkActions", "cap_fk_"),
        ("efMappings", "cap_ef_"),
        ("softDeleteShapes", "cap_soft_delete_"),
        ("runtimeModes", "cap_runtime_"),
        ("readinessRefusals", "cap_readiness_"),
    ];

    public static string ResolveRepoRoot(string[] cliArgs)
    {
        var envRoot = Environment.GetEnvironmentVariable("COHORT_REPO_ROOT");
        if (!string.IsNullOrWhiteSpace(envRoot))
        {
            var fullEnvRoot = Path.GetFullPath(envRoot);
            if (!Directory.Exists(fullEnvRoot))
            {
                throw new DiscoveryException($"COHORT_REPO_ROOT does not exist: '{fullEnvRoot}'.");
            }

            return fullEnvRoot;
        }

        if (cliArgs.Length > 0 && !string.IsNullOrWhiteSpace(cliArgs[0]))
        {
            var fromArg = WalkUpForSolution(cliArgs[0]);
            if (fromArg is not null)
            {
                return fromArg;
            }
        }

        var fromCwd = WalkUpForSolution(Environment.CurrentDirectory);
        if (fromCwd is not null)
        {
            return fromCwd;
        }

        throw new DiscoveryException(
            "Could not locate repository root containing Cohort.slnx. "
                + "Set COHORT_REPO_ROOT or run from inside the repository."
        );
    }

    public static IReadOnlyList<OracleRow> DiscoverRows(string repoRoot)
    {
        var cohortDir = Path.Combine(repoRoot, "Cohort");
        var rulingsPath = Path.Combine(repoRoot, "docs", "rulings.json");
        var capabilitiesPath = Path.Combine(repoRoot, "docs", "capabilities.json");
        var publicApiPath = Path.Combine(repoRoot, "docs", "public-api.json");

        if (!Directory.Exists(cohortDir))
        {
            throw new DiscoveryException($"Required directory not found: '{cohortDir}'.");
        }

        if (!File.Exists(rulingsPath))
        {
            throw new DiscoveryException($"Required file not found: '{rulingsPath}'.");
        }

        if (!File.Exists(capabilitiesPath))
        {
            throw new DiscoveryException($"Required file not found: '{capabilitiesPath}'.");
        }

        if (!File.Exists(publicApiPath))
        {
            throw new DiscoveryException($"Required file not found: '{publicApiPath}'.");
        }

        var (slices, capabilityRows) = ParseCapabilities(capabilitiesPath);
        var sliceMap = ParsePublicApiSlices(publicApiPath, slices);
        var rulingRows = ParseRulings(rulingsPath, slices);
        var apiRows = ParseCohortApi(repoRoot, cohortDir, sliceMap);

        var allRows = new List<OracleRow>(apiRows.Count + rulingRows.Count + capabilityRows.Count);
        allRows.AddRange(apiRows);
        allRows.AddRange(rulingRows);
        allRows.AddRange(capabilityRows);

        ValidateRows(allRows, slices);

        allRows.Sort(
            static (left, right) =>
            {
                var sliceCompare = string.CompareOrdinal(left.Slice, right.Slice);
                return sliceCompare != 0 ? sliceCompare : string.CompareOrdinal(left.Id, right.Id);
            }
        );

        return allRows;
    }

    private static string? WalkUpForSolution(string startPath)
    {
        var current = Path.GetFullPath(startPath);
        if (File.Exists(current))
        {
            current = Path.GetDirectoryName(current);
        }

        while (!string.IsNullOrEmpty(current))
        {
            if (File.Exists(Path.Combine(current, "Cohort.slnx")))
            {
                return current;
            }

            var parent = Directory.GetParent(current);
            current = parent?.FullName;
        }

        return null;
    }

    private static (HashSet<string> Slices, List<OracleRow> Rows) ParseCapabilities(string path)
    {
        using var document = ParseJsonDocument(path);
        var root = document.RootElement;
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new DiscoveryException($"Expected JSON object in '{path}'.");
        }

        if (
            !root.TryGetProperty("slices", out var slicesElement)
            || slicesElement.ValueKind != JsonValueKind.Array
        )
        {
            throw new DiscoveryException($"Missing or invalid 'slices' array in '{path}'.");
        }

        var slices = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in slicesElement.EnumerateArray())
        {
            var sliceId = ReadRequiredString(item, "id", path, "slices");
            if (!slices.Add(sliceId))
            {
                throw new DiscoveryException($"Duplicate slice '{sliceId}' in '{path}'.");
            }
        }

        if (slices.Count == 0)
        {
            throw new DiscoveryException($"No slices defined in '{path}'.");
        }

        var rows = new List<OracleRow>();
        foreach (var (arrayName, prefix) in _capabilityArrays)
        {
            if (
                !root.TryGetProperty(arrayName, out var arrayElement)
                || arrayElement.ValueKind != JsonValueKind.Array
            )
            {
                throw new DiscoveryException(
                    $"Missing or invalid '{arrayName}' array in '{path}'."
                );
            }

            foreach (var item in arrayElement.EnumerateArray())
            {
                var entryId = ReadRequiredString(item, "id", path, arrayName);
                var slice = ReadRequiredString(item, "slice", path, $"{arrayName}.{entryId}");
                EnsureKnownSlice(slice, slices, $"docs/capabilities.json#{arrayName}.{entryId}");

                var rowId = prefix + ToSnakeCase(entryId);
                rows.Add(
                    new OracleRow(rowId, slice, $"docs/capabilities.json#{arrayName}.{entryId}")
                );
            }
        }

        return (slices, rows);
    }

    private static List<OracleRow> ParseRulings(string path, HashSet<string> slices)
    {
        using var document = ParseJsonDocument(path);
        var root = document.RootElement;
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new DiscoveryException($"Expected JSON object in '{path}'.");
        }

        if (
            !root.TryGetProperty("rulings", out var rulingsElement)
            || rulingsElement.ValueKind != JsonValueKind.Array
        )
        {
            throw new DiscoveryException($"Missing or invalid 'rulings' array in '{path}'.");
        }

        var rows = new List<OracleRow>();
        foreach (var item in rulingsElement.EnumerateArray())
        {
            var entryId = ReadRequiredString(item, "id", path, "rulings");
            var slice = ReadRequiredString(item, "slice", path, $"rulings.{entryId}");
            EnsureKnownSlice(slice, slices, $"docs/rulings.json#{entryId}");

            var trimmed = entryId.StartsWith("ruling-", StringComparison.Ordinal)
                ? entryId["ruling-".Length..]
                : entryId;
            var rowId = "ruling_" + ToSnakeCase(trimmed);
            rows.Add(new OracleRow(rowId, slice, $"docs/rulings.json#{entryId}"));
        }

        return rows;
    }

    private static Dictionary<string, string> ParsePublicApiSlices(
        string path,
        HashSet<string> slices
    )
    {
        using var document = ParseJsonDocument(path);
        var root = document.RootElement;
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new DiscoveryException($"Expected JSON object in '{path}'.");
        }

        if (
            !root.TryGetProperty("schemaVersion", out var versionElement)
            || versionElement.ValueKind != JsonValueKind.Number
            || !versionElement.TryGetInt32(out var schemaVersion)
            || schemaVersion != 1
        )
        {
            throw new DiscoveryException(
                $"Missing or unsupported 'schemaVersion' in '{path}' (expected 1)."
            );
        }

        if (
            !root.TryGetProperty("symbols", out var symbolsElement)
            || symbolsElement.ValueKind != JsonValueKind.Array
        )
        {
            throw new DiscoveryException($"Missing or invalid 'symbols' array in '{path}'.");
        }

        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var item in symbolsElement.EnumerateArray())
        {
            var symbol = ReadRequiredString(item, "symbol", path, "symbols");
            var slice = ReadRequiredString(item, "slice", path, $"symbols.{symbol}");
            EnsureKnownSlice(slice, slices, $"docs/public-api.json ({symbol})");

            if (!map.TryAdd(symbol, slice))
            {
                throw new DiscoveryException($"Duplicate entry '{symbol}' in '{path}'.");
            }
        }

        if (map.Count == 0)
        {
            throw new DiscoveryException($"No public API slice mappings parsed from '{path}'.");
        }

        return map;
    }

    private static List<OracleRow> ParseCohortApi(
        string repoRoot,
        string cohortDir,
        Dictionary<string, string> sliceMap
    )
    {
        var csFiles = Directory
            .EnumerateFiles(cohortDir, "*.cs", SearchOption.AllDirectories)
            .Where(filePath => !IsBuildOutputPath(cohortDir, filePath))
            .OrderBy(static filePath => filePath, StringComparer.Ordinal)
            .ToList();

        if (csFiles.Count == 0)
        {
            throw new DiscoveryException($"No C# source files found under '{cohortDir}'.");
        }

        var rows = new List<OracleRow>();
        var matchedKeys = new HashSet<string>(StringComparer.Ordinal);

        foreach (var filePath in csFiles)
        {
            var relativePath = Path.GetRelativePath(repoRoot, filePath).Replace('\\', '/');
            var sourceText = File.ReadAllText(filePath);
            var tree = CSharpSyntaxTree.ParseText(sourceText, path: relativePath);
            var root = tree.GetCompilationUnitRoot();

            var topLevelPublicTypes = EnumerateTopLevelTypes(root)
                .Where(static typeDecl =>
                    HasModifier(typeDecl.Modifiers, SyntaxKind.PublicKeyword)
                );

            foreach (var typeDecl in topLevelPublicTypes)
            {
                var typeName = typeDecl.Identifier.ValueText;
                ValidateTypeMapping(typeDecl, typeName, relativePath, sliceMap, matchedKeys);
                EmitRowsForType(typeDecl, typeName, relativePath, sliceMap, matchedKeys, rows);
            }
        }

        var staleSymbols = sliceMap
            .Keys.Where(key => !matchedKeys.Contains(key))
            .OrderBy(static key => key, StringComparer.Ordinal)
            .ToList();
        if (staleSymbols.Count > 0)
        {
            throw new DiscoveryException(
                $"Stale symbol(s) in docs/public-api.json not found in Cohort/: "
                    + $"{string.Join(", ", staleSymbols)}."
            );
        }

        return rows;
    }

    private static void ValidateTypeMapping(
        BaseTypeDeclarationSyntax typeDecl,
        string typeName,
        string relativePath,
        Dictionary<string, string> sliceMap,
        HashSet<string> matchedKeys
    )
    {
        if (sliceMap.ContainsKey(typeName))
        {
            matchedKeys.Add(typeName);
            return;
        }

        if (
            typeDecl is ClassDeclarationSyntax classDecl
            && HasModifier(classDecl.Modifiers, SyntaxKind.StaticKeyword)
        )
        {
            var publicMembers = CollectDistinctPublicMemberNames(classDecl, staticOnly: false);
            if (
                publicMembers.Count > 0
                && publicMembers.All(member => sliceMap.ContainsKey($"{typeName}.{member}"))
            )
            {
                foreach (var member in publicMembers)
                {
                    matchedKeys.Add($"{typeName}.{member}");
                }

                return;
            }

            var unmapped = publicMembers
                .Where(member => !sliceMap.ContainsKey($"{typeName}.{member}"))
                .ToList();
            if (unmapped.Count > 0)
            {
                throw new DiscoveryException(
                    $"Unmapped public member(s) on '{typeName}' in '{relativePath}': "
                        + $"{string.Join(", ", unmapped)}. Add them to docs/public-api.json."
                );
            }
        }

        throw new DiscoveryException(
            $"Public type '{typeName}' in '{relativePath}' is not mapped in docs/public-api.json."
        );
    }

    private static void EmitRowsForType(
        BaseTypeDeclarationSyntax typeDecl,
        string typeName,
        string relativePath,
        Dictionary<string, string> sliceMap,
        HashSet<string> matchedKeys,
        List<OracleRow> rows
    )
    {
        if (typeDecl is EnumDeclarationSyntax enumDecl)
        {
            var enumSnake = ToSnakeCase(typeName);
            foreach (var member in enumDecl.Members)
            {
                var memberName = member.Identifier.ValueText;
                var slice = ResolveSlice(typeName, memberName, relativePath, sliceMap, matchedKeys);
                rows.Add(
                    new OracleRow(
                        $"api_enum_{enumSnake}_{ToSnakeCase(memberName)}",
                        slice,
                        relativePath
                    )
                );
            }

            return;
        }

        if (typeDecl is InterfaceDeclarationSyntax interfaceDecl)
        {
            var trimmedName =
                typeName.Length > 1 && typeName[0] == 'I' && char.IsUpper(typeName[1])
                    ? typeName[1..]
                    : typeName;
            var portSnake = ToSnakeCase(trimmedName);

            foreach (var memberName in CollectDistinctInterfaceMemberNames(interfaceDecl))
            {
                var slice = ResolveSlice(typeName, memberName, relativePath, sliceMap, matchedKeys);
                rows.Add(
                    new OracleRow(
                        $"api_port_{portSnake}_{ToSnakeCase(memberName)}",
                        slice,
                        relativePath
                    )
                );
            }

            return;
        }

        if (typeDecl is ClassDeclarationSyntax classDecl)
        {
            if (typeName.EndsWith("Attribute", StringComparison.Ordinal))
            {
                var trimmedName = typeName[..^"Attribute".Length];
                var slice = ResolveSlice(typeName, null, relativePath, sliceMap, matchedKeys);
                rows.Add(
                    new OracleRow($"api_attr_{ToSnakeCase(trimmedName)}", slice, relativePath)
                );
                return;
            }

            if (typeName.Equals("CohortOptionsBuilder", StringComparison.Ordinal))
            {
                foreach (
                    var memberName in CollectDistinctPublicMemberNames(classDecl, staticOnly: false)
                )
                {
                    var slice = ResolveSlice(
                        typeName,
                        memberName,
                        relativePath,
                        sliceMap,
                        matchedKeys
                    );
                    rows.Add(
                        new OracleRow($"api_opt_{ToSnakeCase(memberName)}", slice, relativePath)
                    );
                }

                return;
            }

            if (HasModifier(classDecl.Modifiers, SyntaxKind.StaticKeyword))
            {
                var typeSnake = ToSnakeCase(typeName);
                foreach (
                    var memberName in CollectDistinctPublicMemberNames(classDecl, staticOnly: false)
                )
                {
                    var slice = ResolveSlice(
                        typeName,
                        memberName,
                        relativePath,
                        sliceMap,
                        matchedKeys
                    );
                    rows.Add(
                        new OracleRow(
                            $"api_ext_{typeSnake}_{ToSnakeCase(memberName)}",
                            slice,
                            relativePath
                        )
                    );
                }

                return;
            }

            if (typeName.EndsWith("Exception", StringComparison.Ordinal))
            {
                var slice = ResolveSlice(typeName, null, relativePath, sliceMap, matchedKeys);
                rows.Add(new OracleRow($"api_type_{ToSnakeCase(typeName)}", slice, relativePath));
                return;
            }
        }

        if (typeDecl is TypeDeclarationSyntax compositeDecl)
        {
            var typeSnake = ToSnakeCase(typeName);
            var staticMembers = CollectDistinctPublicMemberNames(compositeDecl, staticOnly: true);
            if (staticMembers.Count > 0)
            {
                foreach (var memberName in staticMembers)
                {
                    var slice = ResolveSlice(
                        typeName,
                        memberName,
                        relativePath,
                        sliceMap,
                        matchedKeys
                    );
                    rows.Add(
                        new OracleRow(
                            $"api_type_{typeSnake}_{ToSnakeCase(memberName)}",
                            slice,
                            relativePath
                        )
                    );
                }
            }

            if (HasModifier(compositeDecl.Modifiers, SyntaxKind.AbstractKeyword))
            {
                var nestedCases = compositeDecl
                    .Members.OfType<BaseTypeDeclarationSyntax>()
                    .Where(static nested => HasModifier(nested.Modifiers, SyntaxKind.PublicKeyword))
                    .Select(static nested => nested.Identifier.ValueText)
                    .Distinct(StringComparer.Ordinal)
                    .ToList();

                foreach (var caseName in nestedCases)
                {
                    var slice = ResolveSlice(
                        typeName,
                        caseName,
                        relativePath,
                        sliceMap,
                        matchedKeys
                    );
                    rows.Add(
                        new OracleRow(
                            $"api_type_{typeSnake}_{ToSnakeCase(caseName)}",
                            slice,
                            relativePath
                        )
                    );
                }
            }
        }
    }

    private static List<string> CollectDistinctInterfaceMemberNames(
        InterfaceDeclarationSyntax interfaceDecl
    )
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var names = new List<string>();

        foreach (var member in interfaceDecl.Members)
        {
            string? name = member switch
            {
                MethodDeclarationSyntax method => method.Identifier.ValueText,
                PropertyDeclarationSyntax property => property.Identifier.ValueText,
                _ => null,
            };

            if (name is not null && seen.Add(name))
            {
                names.Add(name);
            }
        }

        return names;
    }

    private static List<string> CollectDistinctPublicMemberNames(
        TypeDeclarationSyntax typeDecl,
        bool staticOnly
    )
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var names = new List<string>();

        foreach (var member in typeDecl.Members)
        {
            if (!HasModifier(member.Modifiers, SyntaxKind.PublicKeyword))
            {
                continue;
            }

            if (
                staticOnly
                && !HasModifier(member.Modifiers, SyntaxKind.StaticKeyword)
                && !HasModifier(member.Modifiers, SyntaxKind.ConstKeyword)
            )
            {
                continue;
            }

            switch (member)
            {
                case MethodDeclarationSyntax method:
                    if (seen.Add(method.Identifier.ValueText))
                    {
                        names.Add(method.Identifier.ValueText);
                    }

                    break;

                case PropertyDeclarationSyntax property:
                    if (seen.Add(property.Identifier.ValueText))
                    {
                        names.Add(property.Identifier.ValueText);
                    }

                    break;

                case FieldDeclarationSyntax field
                    when HasModifier(field.Modifiers, SyntaxKind.ConstKeyword)
                        || (
                            HasModifier(field.Modifiers, SyntaxKind.StaticKeyword)
                            && HasModifier(field.Modifiers, SyntaxKind.ReadOnlyKeyword)
                        ):
                    foreach (var variable in field.Declaration.Variables)
                    {
                        if (seen.Add(variable.Identifier.ValueText))
                        {
                            names.Add(variable.Identifier.ValueText);
                        }
                    }

                    break;
            }
        }

        return names;
    }

    private static IEnumerable<BaseTypeDeclarationSyntax> EnumerateTopLevelTypes(
        CompilationUnitSyntax root
    )
    {
        foreach (var member in root.Members)
        {
            switch (member)
            {
                case BaseTypeDeclarationSyntax typeDecl:
                    yield return typeDecl;
                    break;

                case BaseNamespaceDeclarationSyntax namespaceDecl:
                    foreach (var nested in EnumerateNamespaceTypes(namespaceDecl))
                    {
                        yield return nested;
                    }

                    break;
            }
        }
    }

    private static IEnumerable<BaseTypeDeclarationSyntax> EnumerateNamespaceTypes(
        BaseNamespaceDeclarationSyntax namespaceDecl
    )
    {
        foreach (var member in namespaceDecl.Members)
        {
            switch (member)
            {
                case BaseTypeDeclarationSyntax typeDecl:
                    yield return typeDecl;
                    break;

                case BaseNamespaceDeclarationSyntax childNamespace:
                    foreach (var nested in EnumerateNamespaceTypes(childNamespace))
                    {
                        yield return nested;
                    }

                    break;
            }
        }
    }

    private static string ResolveSlice(
        string typeName,
        string? memberName,
        string relativePath,
        Dictionary<string, string> sliceMap,
        HashSet<string> matchedKeys
    )
    {
        if (
            memberName is not null
            && sliceMap.TryGetValue($"{typeName}.{memberName}", out var memberSlice)
        )
        {
            matchedKeys.Add($"{typeName}.{memberName}");
            return memberSlice;
        }

        if (sliceMap.TryGetValue(typeName, out var typeSlice))
        {
            matchedKeys.Add(typeName);
            return typeSlice;
        }

        var target = memberName is not null ? $"{typeName}.{memberName}" : typeName;
        throw new DiscoveryException(
            $"No owning slice found in docs/public-api.json for '{target}' ({relativePath})."
        );
    }

    private static void ValidateRows(List<OracleRow> rows, HashSet<string> canonicalSlices)
    {
        var seenIds = new HashSet<string>(StringComparer.Ordinal);
        var normalizedOwners = new Dictionary<string, string>(StringComparer.Ordinal);
        var sliceCounts = canonicalSlices.ToDictionary(
            static slice => slice,
            static _ => 0,
            StringComparer.Ordinal
        );

        foreach (var row in rows)
        {
            if (string.IsNullOrWhiteSpace(row.Id) || !IsValidRowId(row.Id))
            {
                throw new DiscoveryException(
                    $"Invalid row ID '{row.Id}' from '{row.Where}'. Must match ^[a-z0-9_]+$."
                );
            }

            if (!sliceCounts.TryGetValue(row.Slice, out var currentCount))
            {
                throw new DiscoveryException(
                    $"Row '{row.Id}' references unknown slice '{row.Slice}' ({row.Where})."
                );
            }

            sliceCounts[row.Slice] = currentCount + 1;

            if (!seenIds.Add(row.Id))
            {
                throw new DiscoveryException($"Duplicate row ID '{row.Id}' ({row.Where}).");
            }

            var normalized = NormalizeLedgerId(row.Id);
            if (!normalizedOwners.TryAdd(normalized, row.Id))
            {
                throw new DiscoveryException(
                    $"Normalized ID collision between '{normalizedOwners[normalized]}' and '{row.Id}' "
                        + $"(normalized '{normalized}')."
                );
            }
        }

        var emptySlices = sliceCounts
            .Where(static kvp => kvp.Value == 0)
            .Select(static kvp => kvp.Key)
            .OrderBy(static slice => slice, StringComparer.Ordinal)
            .ToList();

        if (emptySlices.Count > 0)
        {
            throw new DiscoveryException(
                $"Canonical slice(s) produced zero rows: {string.Join(", ", emptySlices)}."
            );
        }
    }

    private static JsonDocument ParseJsonDocument(string path)
    {
        var text = File.ReadAllText(path);
        return JsonDocument.Parse(text);
    }

    private static string ReadRequiredString(
        JsonElement element,
        string propertyName,
        string filePath,
        string context
    )
    {
        if (
            element.ValueKind != JsonValueKind.Object
            || !element.TryGetProperty(propertyName, out var valueElement)
            || valueElement.ValueKind != JsonValueKind.String
        )
        {
            throw new DiscoveryException(
                $"Missing or non-string '{propertyName}' in '{filePath}' ({context})."
            );
        }

        var value = valueElement.GetString();
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new DiscoveryException($"Empty '{propertyName}' in '{filePath}' ({context}).");
        }

        return value;
    }

    private static void EnsureKnownSlice(string slice, HashSet<string> slices, string source)
    {
        if (!slices.Contains(slice))
        {
            throw new DiscoveryException($"Unknown slice '{slice}' referenced by {source}.");
        }
    }

    private static bool IsBuildOutputPath(string rootDir, string filePath)
    {
        var relative = Path.GetRelativePath(rootDir, filePath);
        var segments = relative.Split(
            [Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar],
            StringSplitOptions.RemoveEmptyEntries
        );

        foreach (var segment in segments)
        {
            if (
                segment.Equals("bin", StringComparison.OrdinalIgnoreCase)
                || segment.Equals("obj", StringComparison.OrdinalIgnoreCase)
            )
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasModifier(SyntaxTokenList modifiers, SyntaxKind kind)
    {
        foreach (var modifier in modifiers)
        {
            if (modifier.IsKind(kind))
            {
                return true;
            }
        }

        return false;
    }

    private static string ToSnakeCase(string input)
    {
        var builder = new StringBuilder(input.Length + 8);

        for (var i = 0; i < input.Length; i++)
        {
            var ch = input[i];
            if (ch == '-')
            {
                builder.Append('_');
                continue;
            }

            if (char.IsUpper(ch))
            {
                if (i > 0)
                {
                    var prev = input[i - 1];
                    var nextIsLower = i + 1 < input.Length && char.IsLower(input[i + 1]);
                    if (
                        char.IsLower(prev)
                        || char.IsDigit(prev)
                        || (char.IsUpper(prev) && nextIsLower)
                    )
                    {
                        builder.Append('_');
                    }
                }

                builder.Append(char.ToLowerInvariant(ch));
            }
            else
            {
                builder.Append(char.ToLowerInvariant(ch));
            }
        }

        return builder.ToString();
    }

    private static bool IsValidRowId(string id)
    {
        foreach (var ch in id)
        {
            var isLowerAscii = ch is >= 'a' and <= 'z';
            var isDigit = ch is >= '0' and <= '9';
            if (!isLowerAscii && !isDigit && ch != '_')
            {
                return false;
            }
        }

        return id.Length > 0;
    }

    private static string NormalizeLedgerId(string id)
    {
        var builder = new StringBuilder(id.Length);
        foreach (var ch in id)
        {
            if (char.IsAsciiLetterOrDigit(ch))
            {
                builder.Append(char.ToLowerInvariant(ch));
            }
        }

        return builder.ToString();
    }
}
