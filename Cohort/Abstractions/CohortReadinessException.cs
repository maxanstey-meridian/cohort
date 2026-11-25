namespace Cohort.Application;

/// <summary>Thrown when Cohort startup readiness checks detect configuration errors.</summary>
public sealed class CohortReadinessException : Exception
{
    /// <summary>Initializes a new <see cref="CohortReadinessException" />.</summary>
    public CohortReadinessException(IEnumerable<string> errors)
        : this(MaterializeErrors(errors)) { }

    private CohortReadinessException(string[] errors)
        : base(FormatMessage(errors))
    {
        Errors = errors;
    }

    /// <summary>Gets the readiness errors reported by Cohort.</summary>
    public IReadOnlyList<string> Errors { get; }

    private static string[] MaterializeErrors(IEnumerable<string> errors)
    {
        ArgumentNullException.ThrowIfNull(errors);
        return errors.ToArray();
    }

    private static string FormatMessage(string[] errors) =>
        errors.Length == 0
            ? "Cohort readiness check failed."
            : $"Cohort readiness check failed: {string.Join("; ", errors)}";
}
