using Cohort.Domain;
using Cohort.Modules.Retention.Domain;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

public sealed class RetirementDecisionTests
{
    private static readonly DateTimeOffset _asOf = new(2026, 1, 20, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeZoneInfo _london = TimeZoneInfo.FindSystemTimeZoneById(
        "Europe/London"
    );

    [Fact]
    public void Evaluate_NullAnchor_ReturnsNullAnchorEvenWhenHeld()
    {
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        var outcome = RetirementDecision.Evaluate(
            anchor: null,
            _asOf,
            rule,
            isHeld: true,
            TimeZoneInfo.Utc
        );

        outcome.Should().Be(RetirementOutcome.NullAnchor);
    }

    [Fact]
    public void Evaluate_InclusiveBoundary_RetiresOnCutoffAndKeepsAfterCutoff()
    {
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);
        var exactCutoff = new DateTimeOffset(2026, 1, 10, 0, 0, 0, TimeSpan.Zero);
        var oneTickAfter = exactCutoff.AddTicks(1);

        RetirementDecision
            .Evaluate(exactCutoff, _asOf, rule, isHeld: false, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.Retire);
        RetirementDecision
            .Evaluate(oneTickAfter, _asOf, rule, isHeld: false, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.NotDue);
    }

    [Fact]
    public void Evaluate_LegalMinProtection_ProtectsRowsWithinLegalMinEvenWhenHeld()
    {
        var rule = new RetentionRule(
            Period: RetentionPeriod.FromDays(10),
            Strategy: RetentionStrategy.Purge,
            LegalMin: RetentionPeriod.FromDays(30)
        );
        // Cutoff is 2026-01-10 for period and 2025-12-21 for LegalMin.
        var afterPeriod = new DateTimeOffset(2026, 1, 15, 0, 0, 0, TimeSpan.Zero);
        var betweenPeriodAndLegalMin = new DateTimeOffset(2026, 1, 5, 0, 0, 0, TimeSpan.Zero);
        var onLegalMinBoundary = new DateTimeOffset(2025, 12, 21, 0, 0, 0, TimeSpan.Zero);

        RetirementDecision
            .Evaluate(afterPeriod, _asOf, rule, isHeld: true, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.NotDue);
        RetirementDecision
            .Evaluate(betweenPeriodAndLegalMin, _asOf, rule, isHeld: true, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.WithinLegalMin);
        RetirementDecision
            .Evaluate(onLegalMinBoundary, _asOf, rule, isHeld: false, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.Retire);
    }

    [Fact]
    public void Evaluate_HeldDueRow_ReturnsHeld()
    {
        var rule = new RetentionRule(
            Period: RetentionPeriod.FromDays(10),
            Strategy: RetentionStrategy.Purge,
            LegalMin: RetentionPeriod.FromDays(30)
        );
        var pastBothCutoffs = new DateTimeOffset(2025, 12, 1, 0, 0, 0, TimeSpan.Zero);

        var outcome = RetirementDecision.Evaluate(
            pastBothCutoffs,
            _asOf,
            rule,
            isHeld: true,
            TimeZoneInfo.Utc
        );

        outcome.Should().Be(RetirementOutcome.Held);
    }

    [Fact]
    public void Evaluate_ZeroPeriod_RetiresAtAndBeforeAsOf()
    {
        var rule = new RetentionRule(RetentionPeriod.Zero, RetentionStrategy.Purge);

        RetirementDecision
            .Evaluate(_asOf, _asOf, rule, isHeld: false, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.Retire);
        RetirementDecision
            .Evaluate(_asOf.AddSeconds(1), _asOf, rule, isHeld: false, TimeZoneInfo.Utc)
            .Should()
            .Be(RetirementOutcome.NotDue);
    }

    [Fact]
    public void EvaluateDate_AppliesFullPrecedenceInTargetTimeZone()
    {
        // 2025-07-01T23:30:00Z is 2025-07-02T00:30:00+01:00 in Europe/London.
        // Period cutoff date: 2025-06-22. LegalMin cutoff date: 2025-06-02.
        var asOf = new DateTimeOffset(2025, 7, 1, 23, 30, 0, TimeSpan.Zero);
        var rule = new RetentionRule(
            Period: RetentionPeriod.FromDays(10),
            Strategy: RetentionStrategy.Purge,
            LegalMin: RetentionPeriod.FromDays(30)
        );

        RetirementDecision
            .EvaluateDate(anchor: null, asOf, rule, isHeld: true, _london)
            .Should()
            .Be(RetirementOutcome.NullAnchor);
        RetirementDecision
            .EvaluateDate(new DateOnly(2025, 6, 23), asOf, rule, isHeld: true, _london)
            .Should()
            .Be(RetirementOutcome.NotDue);
        RetirementDecision
            .EvaluateDate(new DateOnly(2025, 6, 22), asOf, rule, isHeld: true, _london)
            .Should()
            .Be(RetirementOutcome.WithinLegalMin);
        RetirementDecision
            .EvaluateDate(new DateOnly(2025, 6, 2), asOf, rule, isHeld: true, _london)
            .Should()
            .Be(RetirementOutcome.Held);
        RetirementDecision
            .EvaluateDate(new DateOnly(2025, 6, 2), asOf, rule, isHeld: false, _london)
            .Should()
            .Be(RetirementOutcome.Retire);
    }

    [Fact]
    public void Evaluate_NullArguments_ThrowArgumentNullException()
    {
        var rule = new RetentionRule(RetentionPeriod.FromDays(10), RetentionStrategy.Purge);

        var actNullRule = () =>
            RetirementDecision.Evaluate(_asOf, _asOf, null!, isHeld: false, TimeZoneInfo.Utc);
        var actNullTimeZone = () =>
            RetirementDecision.Evaluate(_asOf, _asOf, rule, isHeld: false, null!);
        var actDateNullRule = () =>
            RetirementDecision.EvaluateDate(
                new DateOnly(2026, 1, 1),
                _asOf,
                null!,
                isHeld: false,
                TimeZoneInfo.Utc
            );
        var actDateNullTimeZone = () =>
            RetirementDecision.EvaluateDate(
                new DateOnly(2026, 1, 1),
                _asOf,
                rule,
                isHeld: false,
                null!
            );

        actNullRule.Should().Throw<ArgumentNullException>();
        actNullTimeZone.Should().Throw<ArgumentNullException>();
        actDateNullRule.Should().Throw<ArgumentNullException>();
        actDateNullTimeZone.Should().Throw<ArgumentNullException>();
    }
}
