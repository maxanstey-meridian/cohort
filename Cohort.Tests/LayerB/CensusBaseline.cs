using System.Text.Json;

namespace Cohort.Tests.LayerB;

public sealed record CensusBaseline(int SchemaVersion, IReadOnlyList<string> PassingCases)
{
    public const int ExpectedSchemaVersion = 1;

    public static CensusBaseline Load(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        if (!File.Exists(path))
        {
            throw new FileNotFoundException($"Census baseline file not found at '{path}'.", path);
        }

        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var root = document.RootElement;

        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new InvalidDataException($"Census baseline at '{path}' must be a JSON object.");
        }

        if (
            !root.TryGetProperty("schemaVersion", out var schemaVersionElement)
            || schemaVersionElement.ValueKind != JsonValueKind.Number
            || !schemaVersionElement.TryGetInt32(out var schemaVersion)
        )
        {
            throw new InvalidDataException(
                $"Census baseline at '{path}' is missing integer property 'schemaVersion'."
            );
        }

        if (schemaVersion != ExpectedSchemaVersion)
        {
            throw new InvalidDataException(
                $"Census baseline at '{path}' has unsupported schemaVersion {schemaVersion}; expected {ExpectedSchemaVersion}."
            );
        }

        if (
            !root.TryGetProperty("passingCases", out var passingCasesElement)
            || passingCasesElement.ValueKind != JsonValueKind.Array
        )
        {
            throw new InvalidDataException(
                $"Census baseline at '{path}' is missing array property 'passingCases'."
            );
        }

        var passingCases = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);

        foreach (var entry in passingCasesElement.EnumerateArray())
        {
            if (entry.ValueKind != JsonValueKind.String)
            {
                throw new InvalidDataException(
                    $"Census baseline at '{path}' contains a non-string entry in 'passingCases'."
                );
            }

            var caseId = entry.GetString();
            if (string.IsNullOrWhiteSpace(caseId))
            {
                throw new InvalidDataException(
                    $"Census baseline at '{path}' contains a blank entry in 'passingCases'."
                );
            }

            if (!seen.Add(caseId))
            {
                throw new InvalidDataException(
                    $"Census baseline at '{path}' contains duplicate passing case ID '{caseId}'."
                );
            }

            passingCases.Add(caseId);
        }

        return new CensusBaseline(schemaVersion, passingCases);
    }
}
