using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Contracts;
using FluentAssertions;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using NpgsqlTypes;
using Xunit;

namespace Cohort.Tests.Infrastructure;

public sealed class PostgresParameterBinderCutoffTests
{
    private readonly record struct MyDateOnly(DateOnly Value);

    private readonly record struct MyDateTime(DateTime Value);

    private readonly record struct MyDateTimeOffset(DateTimeOffset Value);

    [Fact]
    public void CreateCutoffParameter_with_ValueConverter_to_DateOnly_binds_effectiveCutoffDate_and_Date()
    {
        var converter = new ValueConverter<MyDateOnly, DateOnly>(
            d => d.Value,
            v => new MyDateOnly(v)
        );
        var column = new ColumnMetadata("created_on", typeof(MyDateOnly), "date", converter);

        var cutoffUtc = new DateTimeOffset(2026, 3, 15, 23, 30, 0, TimeSpan.Zero);
        var cutoffDate = new DateOnly(2026, 3, 16);

        var parameter = PostgresParameterBinder.CreateCutoffParameter(
            column,
            cutoffUtc,
            cutoffDate
        );

        parameter.ParameterName.Should().Be("cutoff");
        parameter.NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        parameter.Value.Should().BeOfType<DateOnly>().Which.Should().Be(cutoffDate);
    }

    [Fact]
    public void CreateCutoffParameter_with_ValueConverter_to_nullable_DateOnly_binds_effectiveCutoffDate_and_Date()
    {
        var converter = new ValueConverter<MyDateOnly?, DateOnly?>(
            d => d.HasValue ? d.Value.Value : null,
            v => v.HasValue ? new MyDateOnly(v.Value) : null
        );
        var column = new ColumnMetadata("created_on", typeof(MyDateOnly?), "date", converter);

        var cutoffUtc = new DateTimeOffset(2026, 6, 1, 22, 0, 0, TimeSpan.Zero);
        var cutoffDate = new DateOnly(2026, 6, 2);

        var parameter = PostgresParameterBinder.CreateCutoffParameter(
            column,
            cutoffUtc,
            cutoffDate,
            "legalCutoff"
        );

        parameter.ParameterName.Should().Be("legalCutoff");
        parameter.NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        parameter.Value.Should().BeOfType<DateOnly>().Which.Should().Be(cutoffDate);
    }

    [Fact]
    public void CreateCutoffParameter_with_ValueConverter_to_DateTime_respects_store_timezone_kind()
    {
        var converter = new ValueConverter<MyDateTime, DateTime>(
            d => d.Value,
            v => new MyDateTime(v)
        );
        var cutoffUtc = new DateTimeOffset(2026, 3, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var cutoffDate = new DateOnly(2026, 3, 15);

        var timestampNoTzCol = new ColumnMetadata(
            "created_at",
            typeof(MyDateTime),
            "timestamp without time zone",
            converter
        );
        var tsParam = PostgresParameterBinder.CreateCutoffParameter(
            timestampNoTzCol,
            cutoffUtc,
            cutoffDate
        );
        tsParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        var tsValue = tsParam.Value.Should().BeOfType<DateTime>().Subject;
        tsValue.Kind.Should().Be(DateTimeKind.Unspecified);
        tsValue.Should().Be(new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Unspecified));

        var timestampTzCol = new ColumnMetadata(
            "created_at",
            typeof(MyDateTime),
            "timestamp with time zone",
            converter
        );
        var tstzParam = PostgresParameterBinder.CreateCutoffParameter(
            timestampTzCol,
            cutoffUtc,
            cutoffDate
        );
        tstzParam.NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);
        var tstzValue = tstzParam.Value.Should().BeOfType<DateTime>().Subject;
        tstzValue.Kind.Should().Be(DateTimeKind.Utc);
        tstzValue.Should().Be(new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Utc));
    }

    [Fact]
    public void CreateCutoffParameter_with_ValueConverter_to_DateTimeOffset_binds_TimestampTz_and_Utc()
    {
        var converter = new ValueConverter<MyDateTimeOffset, DateTimeOffset>(
            d => d.Value,
            v => new MyDateTimeOffset(v)
        );
        var cutoffUtc = new DateTimeOffset(2026, 3, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var cutoffDate = new DateOnly(2026, 3, 15);

        var tstzCol = new ColumnMetadata(
            "created_at",
            typeof(MyDateTimeOffset),
            "timestamp with time zone",
            converter
        );
        var tstzParam = PostgresParameterBinder.CreateCutoffParameter(
            tstzCol,
            cutoffUtc,
            cutoffDate
        );

        tstzParam.NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);
        tstzParam
            .Value.Should()
            .BeOfType<DateTimeOffset>()
            .Which.Should()
            .Be(new DateTimeOffset(2026, 3, 15, 12, 30, 0, TimeSpan.Zero));
    }

    [Fact]
    public void CreateCutoffParameter_with_same_type_ValueConverter_does_not_double_convert_provider_cutoff()
    {
        var strictUtcConverter = new ValueConverter<DateTime, DateTime>(
            v => ConvertStrictUtc(v),
            v => DateTime.SpecifyKind(v, DateTimeKind.Utc)
        );
        var cutoffUtc = new DateTimeOffset(2026, 3, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var cutoffDate = new DateOnly(2026, 3, 15);

        var timestampNoTzCol = new ColumnMetadata(
            "created_at",
            typeof(DateTime),
            "timestamp without time zone",
            strictUtcConverter
        );
        var tsParam = PostgresParameterBinder.CreateCutoffParameter(
            timestampNoTzCol,
            cutoffUtc,
            cutoffDate
        );

        tsParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        var tsValue = tsParam.Value.Should().BeOfType<DateTime>().Subject;
        tsValue.Kind.Should().Be(DateTimeKind.Unspecified);
        tsValue.Should().Be(new DateTime(2026, 3, 15, 12, 30, 0, DateTimeKind.Unspecified));

        var shiftingDateConverter = new ValueConverter<DateOnly, DateOnly>(
            d => d.AddDays(7),
            v => v.AddDays(-7)
        );
        var dateCol = new ColumnMetadata(
            "created_on",
            typeof(DateOnly),
            "date",
            shiftingDateConverter
        );
        var dateParam = PostgresParameterBinder.CreateCutoffParameter(
            dateCol,
            cutoffUtc,
            cutoffDate
        );

        dateParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        dateParam.Value.Should().BeOfType<DateOnly>().Which.Should().Be(cutoffDate);
    }

    private static DateTime ConvertStrictUtc(DateTime value) =>
        value.Kind == DateTimeKind.Unspecified
            ? throw new InvalidOperationException(
                "ConvertToProvider must not be invoked on an Unspecified provider cutoff."
            )
            : value.ToUniversalTime();
}
