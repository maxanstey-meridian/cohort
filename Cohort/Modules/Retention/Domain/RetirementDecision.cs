using Cohort.Domain;

namespace Cohort.Modules.Retention.Domain;

internal enum RetirementOutcome
{
    Retire,
    NotDue,
    WithinLegalMin,
    NullAnchor,
    Held,
}

/// <summary>
/// Pure domain decider for row retirement eligibility (<c>RET-001</c>). Intentionally has no
/// production caller because sweeps evaluate eligibility directly in PostgreSQL SQL; kept in
/// Domain so parity tests pin the SQL predicates against one authoritative C# reference.
/// </summary>
internal static class RetirementDecision
{
    internal static RetirementOutcome Evaluate(
        DateTimeOffset? anchor,
        DateTimeOffset asOf,
        RetentionRule rule,
        bool isHeld,
        TimeZoneInfo timeZone
    )
    {
        ArgumentNullException.ThrowIfNull(rule);
        ArgumentNullException.ThrowIfNull(timeZone);

        if (anchor is null)
        {
            return RetirementOutcome.NullAnchor;
        }

        var periodCutoff = CalendarCutoff.Compute(asOf, rule.Period, timeZone);
        if (anchor.Value > periodCutoff)
        {
            return RetirementOutcome.NotDue;
        }

        if (rule.LegalMin is not null)
        {
            var legalMinCutoff = CalendarCutoff.Compute(asOf, rule.LegalMin, timeZone);
            if (anchor.Value > legalMinCutoff)
            {
                return RetirementOutcome.WithinLegalMin;
            }
        }

        return isHeld ? RetirementOutcome.Held : RetirementOutcome.Retire;
    }

    internal static RetirementOutcome EvaluateDate(
        DateOnly? anchor,
        DateTimeOffset asOf,
        RetentionRule rule,
        bool isHeld,
        TimeZoneInfo timeZone
    )
    {
        ArgumentNullException.ThrowIfNull(rule);
        ArgumentNullException.ThrowIfNull(timeZone);

        if (anchor is null)
        {
            return RetirementOutcome.NullAnchor;
        }

        var periodCutoff = CalendarCutoff.ComputeDate(asOf, rule.Period, timeZone);
        if (anchor.Value > periodCutoff)
        {
            return RetirementOutcome.NotDue;
        }

        if (rule.LegalMin is not null)
        {
            var legalMinCutoff = CalendarCutoff.ComputeDate(asOf, rule.LegalMin, timeZone);
            if (anchor.Value > legalMinCutoff)
            {
                return RetirementOutcome.WithinLegalMin;
            }
        }

        return isHeld ? RetirementOutcome.Held : RetirementOutcome.Retire;
    }
}
