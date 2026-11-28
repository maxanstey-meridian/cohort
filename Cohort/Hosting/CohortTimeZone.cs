using System.Diagnostics.CodeAnalysis;

namespace Cohort.Hosting;

internal static class CohortTimeZone
{
    internal static bool TryResolve(
        string? timeZoneId,
        [NotNullWhen(true)] out TimeZoneInfo? timeZone
    )
    {
        if (string.IsNullOrWhiteSpace(timeZoneId))
        {
            timeZone = null;
            return false;
        }

        try
        {
            timeZone = TimeZoneInfo.FindSystemTimeZoneById(timeZoneId);
            return true;
        }
        catch (Exception ex) when (ex is TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            timeZone = null;
            return false;
        }
    }

    internal static TimeZoneInfo Resolve(string timeZoneId)
    {
        if (TryResolve(timeZoneId, out var timeZone))
        {
            return timeZone;
        }

        throw new InvalidOperationException(
            $"CohortOptions.TimeZone '{timeZoneId}' is not a valid time zone identifier."
        );
    }
}
