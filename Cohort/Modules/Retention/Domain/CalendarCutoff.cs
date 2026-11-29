using Cohort.Domain;

namespace Cohort.Modules.Retention.Domain;

/// <summary>
/// Single domain authority for inclusive calendar cutoff calculations in
/// <see cref="Cohort.Hosting.CohortOptions.TimeZone"/>: subtracts years, months (clamped to
/// month-end), then days, resolving DST gaps and ambiguous fall-back hours consistently.
/// </summary>
internal static class CalendarCutoff
{
    internal static DateTimeOffset Compute(
        DateTimeOffset asOf,
        RetentionPeriod period,
        TimeZoneInfo timeZone
    )
    {
        ArgumentNullException.ThrowIfNull(period);
        ArgumentNullException.ThrowIfNull(timeZone);

        var local = TimeZoneInfo.ConvertTime(asOf, timeZone).DateTime;
        var targetLocal = local
            .AddYears(-period.Years)
            .AddMonths(-period.Months)
            .AddDays(-period.Days);

        return ResolveToUtc(targetLocal, timeZone);
    }

    internal static DateTimeOffset ComputeEffectiveCutoff(
        DateTimeOffset asOf,
        RetentionPeriod period,
        RetentionPeriod? legalMin,
        TimeZoneInfo timeZone
    )
    {
        var periodCutoff = Compute(asOf, period, timeZone);
        if (legalMin is null)
        {
            return periodCutoff;
        }

        var legalMinCutoff = Compute(asOf, legalMin, timeZone);
        return legalMinCutoff < periodCutoff ? legalMinCutoff : periodCutoff;
    }

    internal static DateOnly ComputeDate(
        DateTimeOffset asOf,
        RetentionPeriod period,
        TimeZoneInfo timeZone
    )
    {
        var cutoff = Compute(asOf, period, timeZone);
        var localCutoff = TimeZoneInfo.ConvertTime(cutoff, timeZone);
        return DateOnly.FromDateTime(localCutoff.DateTime);
    }

    internal static DateOnly ComputeEffectiveCutoffDate(
        DateTimeOffset asOf,
        RetentionPeriod period,
        RetentionPeriod? legalMin,
        TimeZoneInfo timeZone
    )
    {
        var effectiveCutoff = ComputeEffectiveCutoff(asOf, period, legalMin, timeZone);
        var localCutoff = TimeZoneInfo.ConvertTime(effectiveCutoff, timeZone);
        return DateOnly.FromDateTime(localCutoff.DateTime);
    }

    private static DateTimeOffset ResolveToUtc(DateTime targetLocal, TimeZoneInfo timeZone)
    {
        if (timeZone.IsInvalidTime(targetLocal))
        {
            var offsetBefore = timeZone.GetUtcOffset(targetLocal.AddDays(-1));
            var offsetAfter = timeZone.GetUtcOffset(targetLocal.AddDays(1));
            var delta = offsetAfter - offsetBefore;
            var step = delta > TimeSpan.Zero ? delta : TimeSpan.FromMinutes(1);

            var resolved = targetLocal;
            while (timeZone.IsInvalidTime(resolved))
            {
                resolved = resolved.Add(step);
            }

            var resolvedOffset = timeZone.GetUtcOffset(resolved);
            return new DateTimeOffset(resolved, resolvedOffset).ToUniversalTime();
        }

        if (timeZone.IsAmbiguousTime(targetLocal))
        {
            // Choose the minimum UTC offset (standard time, later UTC instant) so rows are never
            // retired an hour early across an autumn fall-back transition.
            var offsets = timeZone.GetAmbiguousTimeOffsets(targetLocal);
            var standardOffset = offsets[0];
            for (var i = 1; i < offsets.Length; i++)
            {
                if (offsets[i] < standardOffset)
                {
                    standardOffset = offsets[i];
                }
            }

            return new DateTimeOffset(targetLocal, standardOffset).ToUniversalTime();
        }

        var offset = timeZone.GetUtcOffset(targetLocal);
        return new DateTimeOffset(targetLocal, offset).ToUniversalTime();
    }
}
