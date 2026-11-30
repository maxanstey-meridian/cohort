namespace Cohort.Domain;

/// <summary>Represents a calendar-based retention duration in years, months, and days.</summary>
/// <param name="Years">The number of calendar years.</param>
/// <param name="Months">The number of calendar months.</param>
/// <param name="Days">The number of calendar days.</param>
public sealed record RetentionPeriod(int Years, int Months, int Days)
{
    private readonly int _years = ValidateNonNegative(Years, nameof(Years));
    private readonly int _months = ValidateNonNegative(Months, nameof(Months));
    private readonly int _days = ValidateNonNegative(Days, nameof(Days));

    /// <summary>Gets the number of calendar years.</summary>
    public int Years
    {
        get => _years;
        init => _years = ValidateNonNegative(value, nameof(Years));
    }

    /// <summary>Gets the number of calendar months.</summary>
    public int Months
    {
        get => _months;
        init => _months = ValidateNonNegative(value, nameof(Months));
    }

    /// <summary>Gets the number of calendar days.</summary>
    public int Days
    {
        get => _days;
        init => _days = ValidateNonNegative(value, nameof(Days));
    }

    /// <summary>Gets a zero-length retention period.</summary>
    public static RetentionPeriod Zero { get; } = new(0, 0, 0);

    /// <summary>Creates a retention period spanning the specified number of days.</summary>
    public static RetentionPeriod FromDays(int days) => new(0, 0, days);

    /// <summary>Creates a retention period spanning the specified number of months.</summary>
    public static RetentionPeriod FromMonths(int months) => new(0, months, 0);

    /// <summary>Creates a retention period spanning the specified number of years.</summary>
    public static RetentionPeriod FromYears(int years) => new(years, 0, 0);

    private static int ValidateNonNegative(int value, string paramName)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value, paramName);
        return value;
    }
}
