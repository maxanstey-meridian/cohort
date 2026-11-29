using Cohort.Domain;
using Cohort.Modules.Retention.Domain;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

public sealed class CalendarCutoffTests
{
    private static readonly TimeZoneInfo _london = TimeZoneInfo.FindSystemTimeZoneById(
        "Europe/London"
    );

    private static readonly TimeZoneInfo _newYork = TimeZoneInfo.FindSystemTimeZoneById(
        "America/New_York"
    );

    [Fact]
    public void Compute_MonthEndClamping_NonLeapYear_ClampsToFeb28()
    {
        var asOf = new DateTimeOffset(2025, 3, 31, 0, 0, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), TimeZoneInfo.Utc);

        cutoff.Should().Be(new DateTimeOffset(2025, 2, 28, 0, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_MonthEndClamping_LeapYear_ClampsToFeb29()
    {
        var asOf = new DateTimeOffset(2024, 3, 31, 0, 0, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), TimeZoneInfo.Utc);

        cutoff.Should().Be(new DateTimeOffset(2024, 2, 29, 0, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_YearsMonthsAndDays_SubtractsInYearsThenMonthsThenDaysOrder()
    {
        var asOf = new DateTimeOffset(2025, 3, 31, 12, 0, 0, TimeSpan.Zero);
        // 2025-03-31 - 1y = 2024-03-31; - 1m = 2024-02-29 (leap year); - 2d = 2024-02-27.
        var period = new RetentionPeriod(Years: 1, Months: 1, Days: 2);

        var cutoff = CalendarCutoff.Compute(asOf, period, TimeZoneInfo.Utc);

        cutoff.Should().Be(new DateTimeOffset(2024, 2, 27, 12, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_ZeroPeriod_ReturnsAsOfInUtc()
    {
        var asOf = new DateTimeOffset(2026, 1, 10, 14, 30, 0, TimeSpan.FromHours(2));

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.Zero, TimeZoneInfo.Utc);

        cutoff.Should().Be(new DateTimeOffset(2026, 1, 10, 12, 30, 0, TimeSpan.Zero));
        cutoff.Offset.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public void Compute_EuropeLondonBstToGmtBoundary_UsesLocalCalendarDay()
    {
        // 2025-03-31T23:30:00Z is 2025-04-01T00:30:00+01:00 (BST) in Europe/London.
        // Subtracting 1 month in Europe/London lands on 2025-03-01T00:30:00Z (GMT).
        var asOf = new DateTimeOffset(2025, 3, 31, 23, 30, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), _london);

        cutoff.Should().Be(new DateTimeOffset(2025, 3, 1, 0, 30, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_SpringForwardInvalidLocalTime_AdvancesByDstDelta()
    {
        // In Europe/London, 2025-03-30 01:00..02:00 does not exist (01:00 GMT -> 02:00 BST).
        // 2025-04-30T00:30:00Z is 2025-04-30T01:30:00+01:00 (BST).
        // Subtracting 1 month yields invalid local 2025-03-30 01:30:00, advanced +1h to
        // 02:30:00+01:00 (01:30:00Z).
        var asOf = new DateTimeOffset(2025, 4, 30, 0, 30, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), _london);

        cutoff.Should().Be(new DateTimeOffset(2025, 3, 30, 1, 30, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_AutumnFallBackAmbiguousLocalTime_ChoosesStandardTimeOffset()
    {
        // In Europe/London, 2025-10-26 01:30:00 occurs twice: +01:00 (00:30Z) and +00:00 (01:30Z).
        // 2025-11-26T01:30:00Z is 2025-11-26T01:30:00+00:00 (GMT).
        // Subtracting 1 month yields ambiguous 2025-10-26 01:30:00; standard offset (+00:00)
        // resolves to 01:30:00Z.
        var asOf = new DateTimeOffset(2025, 11, 26, 1, 30, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), _london);

        cutoff.Should().Be(new DateTimeOffset(2025, 10, 26, 1, 30, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_SpringForwardInvalidLocalTime_AmericaNewYork_AdvancesByDstDelta()
    {
        // In America/New_York, 2026-03-08 02:00..03:00 does not exist (-05:00 EST -> -04:00 EDT).
        // Both offsets are non-zero, so offsetAfter - offsetBefore (+01:00) differs from
        // offsetAfter + offsetBefore (-09:00).
        // 2026-04-08T06:30:00Z is 2026-04-08T02:30:00-04:00 (EDT).
        // Subtracting 1 month yields invalid local 2026-03-08 02:30:00, advanced +1h to
        // 03:30:00-04:00 (2026-03-08T07:30:00Z).
        var asOf = new DateTimeOffset(2026, 4, 8, 6, 30, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), _newYork);

        cutoff.Should().Be(new DateTimeOffset(2026, 3, 8, 7, 30, 0, TimeSpan.Zero));
    }

    [Fact]
    public void Compute_AutumnFallBackAmbiguousLocalTime_AmericaNewYork_ChoosesStandardTimeOffset()
    {
        // In America/New_York, 2026-11-01 01:30:00 occurs twice: -04:00 (05:30Z) and
        // -05:00 (06:30Z).
        // 2026-12-01T06:30:00Z is 2026-12-01T01:30:00-05:00 (EST).
        // Subtracting 1 month yields ambiguous 2026-11-01 01:30:00; standard offset (-05:00)
        // resolves to 2026-11-01T06:30:00Z.
        var asOf = new DateTimeOffset(2026, 12, 1, 6, 30, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.Compute(asOf, RetentionPeriod.FromMonths(1), _newYork);

        cutoff.Should().Be(new DateTimeOffset(2026, 11, 1, 6, 30, 0, TimeSpan.Zero));
    }

    [Fact]
    public void ComputeEffectiveCutoff_WhenLegalMinLongerThanPeriod_ReturnsEarlierLegalMinCutoff()
    {
        var asOf = new DateTimeOffset(2026, 1, 20, 0, 0, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.ComputeEffectiveCutoff(
            asOf,
            RetentionPeriod.FromDays(10),
            RetentionPeriod.FromDays(30),
            TimeZoneInfo.Utc
        );

        cutoff.Should().Be(new DateTimeOffset(2025, 12, 21, 0, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public void ComputeEffectiveCutoff_WhenPeriodLongerThanLegalMin_ReturnsPeriodCutoff()
    {
        var asOf = new DateTimeOffset(2026, 1, 20, 0, 0, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.ComputeEffectiveCutoff(
            asOf,
            RetentionPeriod.FromDays(60),
            RetentionPeriod.FromDays(30),
            TimeZoneInfo.Utc
        );

        cutoff.Should().Be(new DateTimeOffset(2025, 11, 21, 0, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public void ComputeEffectiveCutoff_WhenLegalMinIsNull_ReturnsPeriodCutoff()
    {
        var asOf = new DateTimeOffset(2026, 1, 20, 0, 0, 0, TimeSpan.Zero);

        var cutoff = CalendarCutoff.ComputeEffectiveCutoff(
            asOf,
            RetentionPeriod.FromDays(10),
            legalMin: null,
            TimeZoneInfo.Utc
        );

        cutoff.Should().Be(new DateTimeOffset(2026, 1, 10, 0, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public void ComputeEffectiveCutoffDate_ConvertsEffectiveCutoffIntoTimeZoneDate()
    {
        // 2025-07-01T23:30:00Z is 2025-07-02T00:30:00+01:00 in Europe/London.
        // Subtracting 10 days gives 2025-06-22T00:30:00+01:00 (2025-06-21T23:30:00Z).
        // Local date in Europe/London is 2025-06-22 (not UTC date 2025-06-21).
        var asOf = new DateTimeOffset(2025, 7, 1, 23, 30, 0, TimeSpan.Zero);

        var cutoffDate = CalendarCutoff.ComputeEffectiveCutoffDate(
            asOf,
            RetentionPeriod.FromDays(10),
            legalMin: null,
            _london
        );

        cutoffDate.Should().Be(new DateOnly(2025, 6, 22));
    }

    [Fact]
    public void Compute_NullArguments_ThrowArgumentNullException()
    {
        var asOf = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        var actNullPeriod = () => CalendarCutoff.Compute(asOf, null!, TimeZoneInfo.Utc);
        var actNullTimeZone = () =>
            CalendarCutoff.Compute(asOf, RetentionPeriod.FromDays(1), null!);

        actNullPeriod.Should().Throw<ArgumentNullException>();
        actNullTimeZone.Should().Throw<ArgumentNullException>();
    }
}
