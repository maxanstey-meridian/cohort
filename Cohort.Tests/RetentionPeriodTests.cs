using Cohort.Domain;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests;

public sealed class RetentionPeriodTests
{
    [Theory]
    [InlineData(-1, 0, 0, "Years")]
    [InlineData(0, -1, 0, "Months")]
    [InlineData(0, 0, -1, "Days")]
    [InlineData(int.MinValue, 0, 0, "Years")]
    public void Constructor_NegativeComponent_ThrowsArgumentOutOfRangeException(
        int years,
        int months,
        int days,
        string expectedParamName
    )
    {
        var act = () => new RetentionPeriod(years, months, days);

        act.Should().Throw<ArgumentOutOfRangeException>().WithParameterName(expectedParamName);
    }

    [Fact]
    public void FactoryHelpers_NegativeComponent_ThrowArgumentOutOfRangeException()
    {
        var actYears = () => RetentionPeriod.FromYears(-1);
        var actMonths = () => RetentionPeriod.FromMonths(-2);
        var actDays = () => RetentionPeriod.FromDays(-5);

        actYears.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("Years");
        actMonths.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("Months");
        actDays.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("Days");
    }

    [Fact]
    public void WithExpression_NegativeComponent_ThrowsArgumentOutOfRangeException()
    {
        var actYears = () => RetentionPeriod.Zero with { Years = -1 };
        var actMonths = () => RetentionPeriod.Zero with { Months = -1 };
        var actDays = () => RetentionPeriod.Zero with { Days = -1 };

        actYears.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("Years");
        actMonths.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("Months");
        actDays.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("Days");
    }

    [Fact]
    public void ValidZeroAndPositivePeriods_ConstructAndPreserveEquality()
    {
        var zero = RetentionPeriod.Zero;
        var constructed = new RetentionPeriod(2, 6, 15);
        var mutated = RetentionPeriod.FromYears(2) with { Months = 6, Days = 15 };
        var (years, months, days) = constructed;

        zero.Should().Be(new RetentionPeriod(0, 0, 0));
        RetentionPeriod.FromYears(2).Should().Be(new RetentionPeriod(2, 0, 0));
        RetentionPeriod.FromMonths(6).Should().Be(new RetentionPeriod(0, 6, 0));
        RetentionPeriod.FromDays(15).Should().Be(new RetentionPeriod(0, 0, 15));
        constructed.Should().Be(mutated);
        (years, months, days).Should().Be((2, 6, 15));
    }
}
