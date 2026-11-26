using System.Text.Json;

namespace Cohort.Tests.LayerB;

public sealed record CensusBaseline(int SchemaVersion, IReadOnlyList<string> PassingCases)
{
    public const int ExpectedSchemaVersion = 1;

    private static readonly JsonSerializerOptions _jsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static CensusBaseline Load(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        if (!File.Exists(path))
        {
            throw new FileNotFoundException($"Census baseline file not found at '{path}'.", path);
        }

        var baseline = JsonSerializer.Deserialize<CensusBaseline>(
            File.ReadAllText(path),
            _jsonOptions
        );

        if (baseline is null)
        {
            throw new InvalidDataException($"Census baseline at '{path}' must be a JSON object.");
        }

        baseline.Validate(path);
        return baseline;
    }

    public void Validate(string? source = null)
    {
        if (SchemaVersion != ExpectedSchemaVersion)
        {
            throw CreateValidationException(
                source,
                $"has unsupported schemaVersion {SchemaVersion}; expected {ExpectedSchemaVersion}."
            );
        }

        if (PassingCases is null)
        {
            throw CreateValidationException(source, "is missing array property 'passingCases'.");
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var caseId in PassingCases)
        {
            if (string.IsNullOrWhiteSpace(caseId))
            {
                throw CreateValidationException(
                    source,
                    "contains a blank entry in 'passingCases'."
                );
            }

            if (!seen.Add(caseId))
            {
                throw CreateValidationException(
                    source,
                    $"contains duplicate passing case ID '{caseId}'."
                );
            }
        }
    }

    private static Exception CreateValidationException(string? source, string message) =>
        source is not null
            ? new InvalidDataException($"Census baseline at '{source}' {message}")
            : new ArgumentException($"Census baseline {message}");
}
