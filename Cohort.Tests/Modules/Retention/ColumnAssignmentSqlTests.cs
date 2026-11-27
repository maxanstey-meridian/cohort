using System.Globalization;
using Cohort.Domain;
using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Infrastructure;
using FluentAssertions;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using NpgsqlTypes;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

public sealed class ColumnAssignmentSqlTests
{
    [Fact]
    public void BuildSetClause_TranslatesNonNullSetValues_IncludingValueConverter()
    {
        var deletedAt = new DateTimeOffset(2026, 4, 15, 10, 30, 0, TimeSpan.Zero);
        var boolToIntConverter = new ValueConverter<bool, int>(v => v ? 1 : 0, v => v != 0);

        var nameCol = new ColumnMetadata("display_name", typeof(string), "text", null);
        var deletedAtCol = new ColumnMetadata(
            "deleted_at",
            typeof(DateTimeOffset?),
            "timestamp with time zone",
            null
        );
        var isDeletedCol = new ColumnMetadata("is_deleted", typeof(bool), "boolean", null);
        var flagIntCol = new ColumnMetadata(
            "deleted_flag",
            typeof(bool),
            "integer",
            boolToIntConverter
        );

        var built = ColumnAssignmentSql.BuildSetClause(
            [
                (nameCol, new ColumnAssignment.Set("DisplayName", "redacted")),
                (deletedAtCol, new ColumnAssignment.Set("DeletedAt", deletedAt)),
                (isDeletedCol, new ColumnAssignment.Set("IsDeleted", true)),
                (flagIntCol, new ColumnAssignment.Set("DeletedFlag", true)),
            ],
            parameterPrefix: "sd"
        );

        built
            .SetSql.Should()
            .Be(
                "\"display_name\" = @sd_0, \"deleted_at\" = @sd_1, \"is_deleted\" = @sd_2, \"deleted_flag\" = @sd_3"
            );
        built.Parameters.Should().HaveCount(4);

        built.Parameters[0].ParameterName.Should().Be("sd_0");
        built.Parameters[0].NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        built.Parameters[0].Value.Should().Be("redacted");

        built.Parameters[1].ParameterName.Should().Be("sd_1");
        built.Parameters[1].NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);
        built.Parameters[1].Value.Should().Be(deletedAt);

        built.Parameters[2].ParameterName.Should().Be("sd_2");
        built.Parameters[2].NpgsqlDbType.Should().Be(NpgsqlDbType.Boolean);
        built.Parameters[2].Value.Should().Be(true);

        built.Parameters[3].ParameterName.Should().Be("sd_3");
        built.Parameters[3].NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);
        built.Parameters[3].Value.Should().Be(1);
    }

    [Fact]
    public void BuildSetClause_TranslatesNullSetToLiteralNullWithZeroParameters()
    {
        var emailCol = new ColumnMetadata("email", typeof(string), "text", null);

        var built = ColumnAssignmentSql.BuildSetClause([
            (emailCol, new ColumnAssignment.Set("Email", null)),
        ]);

        built.SetSql.Should().Be("\"email\" = NULL");
        built.Parameters.Should().BeEmpty();
    }

    [Fact]
    public void BuildSetClause_TranslatesIncrementAcrossNumericTypesAndDeltas()
    {
        var intCol = new ColumnMetadata("version", typeof(int), "integer", null);
        var longCol = new ColumnMetadata("revision", typeof(long), "bigint", null);
        var shortCol = new ColumnMetadata("small_rev", typeof(short), "smallint", null);
        var decimalCol = new ColumnMetadata("score", typeof(decimal), "numeric", null);
        var floatCol = new ColumnMetadata("weight", typeof(float), "real", null);
        var doubleCol = new ColumnMetadata("ratio", typeof(double), "double precision", null);

        var built = ColumnAssignmentSql.BuildSetClause([
            (intCol, new ColumnAssignment.Increment("Version")),
            (longCol, new ColumnAssignment.Increment("Revision", 5)),
            (shortCol, new ColumnAssignment.Increment("SmallRev", -2)),
            (decimalCol, new ColumnAssignment.Increment("Score", 3)),
            (floatCol, new ColumnAssignment.Increment("Weight", -1)),
            (doubleCol, new ColumnAssignment.Increment("Ratio", 4)),
        ]);

        built
            .SetSql.Should()
            .Be(
                "\"version\" = \"version\" + @ca_0, \"revision\" = \"revision\" + @ca_1, "
                    + "\"small_rev\" = \"small_rev\" + @ca_2, \"score\" = \"score\" + @ca_3, "
                    + "\"weight\" = \"weight\" + @ca_4, \"ratio\" = \"ratio\" + @ca_5"
            );
        built.Parameters.Should().HaveCount(6);

        built.Parameters[0].NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);
        built.Parameters[0].Value.Should().Be(1);

        built.Parameters[1].NpgsqlDbType.Should().Be(NpgsqlDbType.Bigint);
        built.Parameters[1].Value.Should().Be(5L);

        built.Parameters[2].NpgsqlDbType.Should().Be(NpgsqlDbType.Smallint);
        built.Parameters[2].Value.Should().Be((short)-2);

        built.Parameters[3].NpgsqlDbType.Should().Be(NpgsqlDbType.Numeric);
        built.Parameters[3].Value.Should().Be(3m);

        built.Parameters[4].NpgsqlDbType.Should().Be(NpgsqlDbType.Real);
        built.Parameters[4].Value.Should().Be(-1f);

        built.Parameters[5].NpgsqlDbType.Should().Be(NpgsqlDbType.Double);
        built.Parameters[5].Value.Should().Be(4d);
    }

    [Fact]
    public void BuildSetClause_DeduplicatesDuplicateColumnsWithLastWriterWinsPreservingFinalOrder()
    {
        var colA = new ColumnMetadata("col_a", typeof(string), "text", null);
        var colB = new ColumnMetadata("col_b", typeof(int), "integer", null);
        var colC = new ColumnMetadata("col_c", typeof(string), "text", null);

        var built = ColumnAssignmentSql.BuildSetClause([
            (colA, new ColumnAssignment.Set("A", "first")),
            (colB, new ColumnAssignment.Increment("B", 1)),
            (colC, new ColumnAssignment.Set("C", "initial")),
            (colA, new ColumnAssignment.Set("A", "final")),
            (colC, new ColumnAssignment.Set("C", null)),
        ]);

        built
            .SetSql.Should()
            .Be("\"col_b\" = \"col_b\" + @ca_0, \"col_a\" = @ca_1, \"col_c\" = NULL");
        built.Parameters.Should().HaveCount(2);
        built.Parameters[0].ParameterName.Should().Be("ca_0");
        built.Parameters[0].Value.Should().Be(1);
        built.Parameters[1].ParameterName.Should().Be("ca_1");
        built.Parameters[1].Value.Should().Be("final");
    }

    [Fact]
    public void BuildNotSoftDeletedPredicate_HandlesNativeBoolAndNullableBool()
    {
        var nativeBool = new ColumnMetadata("is_deleted", typeof(bool), "boolean", null);
        var nullableBool = new ColumnMetadata("is_archived", typeof(bool?), "boolean", null);

        var pred1 = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(nativeBool);
        pred1.Sql.Should().Be("\"is_deleted\" IS NOT TRUE");
        pred1.Parameter.Should().BeNull();

        var pred2 = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(nullableBool, tableAlias: "t");
        pred2.Sql.Should().Be("t.\"is_archived\" IS NOT TRUE");
        pred2.Parameter.Should().BeNull();
    }

    [Fact]
    public void BuildNotSoftDeletedPredicate_HandlesBoolWithIntegerAndTextValueConverters()
    {
        var intConverter = new ValueConverter<bool, int>(v => v ? 1 : 0, v => v != 0);
        var textConverter = new ValueConverter<bool, string>(v => v ? "Y" : "N", v => v == "Y");

        var intBoolCol = new ColumnMetadata("deleted_int", typeof(bool), "integer", intConverter);
        var textBoolCol = new ColumnMetadata("deleted_flag", typeof(bool?), "text", textConverter);

        var intPred = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(intBoolCol, tableAlias: "t");
        intPred.Sql.Should().Be("t.\"deleted_int\" IS DISTINCT FROM @sdMarkerTrue");
        intPred.Parameter.Should().NotBeNull();
        intPred.Parameter!.ParameterName.Should().Be("sdMarkerTrue");
        intPred.Parameter.NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);
        intPred.Parameter.Value.Should().Be(1);

        var textPred = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(
            textBoolCol,
            parameterName: "customFlag"
        );
        textPred.Sql.Should().Be("\"deleted_flag\" IS DISTINCT FROM @customFlag");
        textPred.Parameter.Should().NotBeNull();
        textPred.Parameter!.ParameterName.Should().Be("customFlag");
        textPred.Parameter.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        textPred.Parameter.Value.Should().Be("Y");
    }

    [Fact]
    public void BuildNotSoftDeletedPredicate_HandlesTimestampMarkers()
    {
        var dtoCol = new ColumnMetadata(
            "deleted_at",
            typeof(DateTimeOffset?),
            "timestamp with time zone",
            null
        );
        var dtCol = new ColumnMetadata(
            "deleted_utc",
            typeof(DateTime?),
            "timestamp without time zone",
            null
        );

        var dtoPred = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(dtoCol);
        dtoPred.Sql.Should().Be("\"deleted_at\" IS NULL");
        dtoPred.Parameter.Should().BeNull();

        var dtPred = ColumnAssignmentSql.BuildNotSoftDeletedPredicate(dtCol, tableAlias: "a");
        dtPred.Sql.Should().Be("a.\"deleted_utc\" IS NULL");
        dtPred.Parameter.Should().BeNull();
    }

    [Fact]
    public void CreateNullableTypedParameter_BindsNullAsUntypedDbNullAndNonNullViaBinder()
    {
        var textCol = new ColumnMetadata("notes", typeof(string), "text", null);
        var uuidCol = new ColumnMetadata("ref_id", typeof(Guid?), "uuid", null);
        var jsonbCol = new ColumnMetadata("payload", typeof(string), "jsonb", null);
        var dateCol = new ColumnMetadata("deleted_on", typeof(DateOnly?), "date", null);
        var plusTwo = TimeZoneInfo.CreateCustomTimeZone(
            "TestPlus2",
            TimeSpan.FromHours(2),
            "Test+02",
            "Test+02"
        );
        var lateUtc = new DateTimeOffset(2026, 4, 15, 23, 30, 0, TimeSpan.Zero);

        var nullText = ColumnAssignmentSql.CreateNullableTypedParameter(textCol, "p0", null);
        nullText.ParameterName.Should().Be("p0");
        nullText.NpgsqlDbType.Should().Be(NpgsqlDbType.Unknown);
        nullText.DataTypeName.Should().BeNullOrEmpty();
        nullText.Value.Should().Be(DBNull.Value);

        var nullUuid = ColumnAssignmentSql.CreateNullableTypedParameter(uuidCol, "p1", null);
        nullUuid.NpgsqlDbType.Should().Be(NpgsqlDbType.Unknown);
        nullUuid.DataTypeName.Should().BeNullOrEmpty();
        nullUuid.Value.Should().Be(DBNull.Value);

        var nullJsonb = ColumnAssignmentSql.CreateNullableTypedParameter(jsonbCol, "p2", null);
        nullJsonb.NpgsqlDbType.Should().Be(NpgsqlDbType.Unknown);
        nullJsonb.DataTypeName.Should().BeNullOrEmpty();
        nullJsonb.Value.Should().Be(DBNull.Value);

        var nonNullText = ColumnAssignmentSql.CreateNullableTypedParameter(textCol, "p3", "hello");
        nonNullText.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        nonNullText.Value.Should().Be("hello");

        var nonNullDate = ColumnAssignmentSql.CreateNullableTypedParameter(
            dateCol,
            "p4",
            lateUtc,
            plusTwo
        );
        nonNullDate.NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        nonNullDate.Value.Should().Be(new DateOnly(2026, 4, 16));
    }

    [Theory]
    [InlineData("uuid[]", typeof(Guid[]))]
    [InlineData("integer[]", typeof(int[]))]
    [InlineData("integer[][]", typeof(int[,]))]
    [InlineData("text[]", typeof(string[]))]
    [InlineData("varchar(50)[]", typeof(string[]))]
    [InlineData("jsonb[]", typeof(string[]))]
    [InlineData("boolean[]", typeof(bool[]))]
    [InlineData("timestamp(6) with time zone", typeof(DateTimeOffset?))]
    [InlineData("timestamp(3) without time zone", typeof(DateTime?))]
    [InlineData("time(6) with time zone", typeof(DateTimeOffset?))]
    [InlineData("time(3) without time zone", typeof(TimeOnly?))]
    [InlineData("timestamp(6) with time zone[]", typeof(DateTimeOffset[]))]
    [InlineData("custom_tag_enum[]", typeof(string[]))]
    public void CreateNullableTypedParameter_BindsAllNullStoreTypesAsUntypedDbNull(
        string storeType,
        Type clrType
    )
    {
        var column = new ColumnMetadata("col", clrType, storeType, null);

        var parameter = ColumnAssignmentSql.CreateNullableTypedParameter(column, "p0", null);

        parameter.ParameterName.Should().Be("p0");
        parameter.NpgsqlDbType.Should().Be(NpgsqlDbType.Unknown);
        parameter.DataTypeName.Should().BeNullOrEmpty();
        parameter.Value.Should().Be(DBNull.Value);
    }

    [Fact]
    public void BuildSetClause_CoercesDateTimeOffsetToDateOnlyAndDateTimeWithTimeZoneAndKind()
    {
        var plusTwo = TimeZoneInfo.CreateCustomTimeZone(
            "TestPlus2",
            TimeSpan.FromHours(2),
            "Test+02",
            "Test+02"
        );
        var instant = new DateTimeOffset(2026, 4, 15, 23, 30, 0, TimeSpan.Zero);

        var dateCol = new ColumnMetadata("deleted_on", typeof(DateOnly?), "date", null);
        var tsCol = new ColumnMetadata(
            "deleted_local",
            typeof(DateTime?),
            "timestamp without time zone",
            null
        );
        var tstzCol = new ColumnMetadata(
            "deleted_utc",
            typeof(DateTime?),
            "timestamp with time zone",
            null
        );

        var builtWithTz = ColumnAssignmentSql.BuildSetClause(
            [
                (dateCol, new ColumnAssignment.Set("DeletedOn", instant)),
                (tsCol, new ColumnAssignment.Set("DeletedLocal", instant)),
                (tstzCol, new ColumnAssignment.Set("DeletedUtc", instant)),
            ],
            parameterPrefix: "sd",
            timeZone: plusTwo
        );

        builtWithTz.Parameters.Should().HaveCount(3);

        builtWithTz.Parameters[0].NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        builtWithTz.Parameters[0].Value.Should().Be(new DateOnly(2026, 4, 16));

        builtWithTz.Parameters[1].NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        var tsValue = builtWithTz.Parameters[1].Value.Should().BeOfType<DateTime>().Subject;
        tsValue.Kind.Should().Be(DateTimeKind.Unspecified);
        tsValue.Should().Be(new DateTime(2026, 4, 15, 23, 30, 0, DateTimeKind.Unspecified));

        builtWithTz.Parameters[2].NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);
        var tstzValue = builtWithTz.Parameters[2].Value.Should().BeOfType<DateTime>().Subject;
        tstzValue.Kind.Should().Be(DateTimeKind.Utc);
        tstzValue.Should().Be(new DateTime(2026, 4, 15, 23, 30, 0, DateTimeKind.Utc));

        var offsetInstant = new DateTimeOffset(2026, 4, 16, 1, 30, 0, TimeSpan.FromHours(2));
        var builtWithoutTz = ColumnAssignmentSql.BuildSetClause(
            [(dateCol, new ColumnAssignment.Set("DeletedOn", offsetInstant))],
            parameterPrefix: "sd"
        );
        builtWithoutTz.Parameters[0].NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        builtWithoutTz.Parameters[0].Value.Should().Be(new DateOnly(2026, 4, 16));
    }

    [Fact]
    public void BuildSetClause_CoercesDateTimeOffsetForValueConverterBackedTemporalColumns()
    {
        var plusTwo = TimeZoneInfo.CreateCustomTimeZone(
            "TestPlus2",
            TimeSpan.FromHours(2),
            "Test+02",
            "Test+02"
        );
        var instant = new DateTimeOffset(2026, 4, 15, 23, 30, 0, TimeSpan.Zero);

        var observedDateTimeKinds = new List<DateTimeKind>();
        var dateTimeToText = new ValueConverter<DateTime, string>(
            v => CaptureDateTimeKind(v, observedDateTimeKinds),
            s => DateTime.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)
        );
        var dateOnlyToText = new ValueConverter<DateOnly, string>(
            v => v.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            s => DateOnly.ParseExact(s, "yyyy-MM-dd", CultureInfo.InvariantCulture)
        );

        var dtUtcCol = new ColumnMetadata("dt_utc", typeof(DateTime?), "text", dateTimeToText);
        var dtNoTzCol = new ColumnMetadata(
            "dt_notz",
            typeof(DateTime?),
            "timestamp without time zone",
            dateTimeToText
        );
        var dateOnlyCol = new ColumnMetadata("d_text", typeof(DateOnly?), "text", dateOnlyToText);

        var built = ColumnAssignmentSql.BuildSetClause(
            [
                (dtUtcCol, new ColumnAssignment.Set("DtUtc", instant)),
                (dtNoTzCol, new ColumnAssignment.Set("DtNoTz", instant)),
                (dateOnlyCol, new ColumnAssignment.Set("DText", instant)),
            ],
            parameterPrefix: "vc",
            timeZone: plusTwo
        );

        built.Parameters.Should().HaveCount(3);
        observedDateTimeKinds.Should().Equal(DateTimeKind.Utc, DateTimeKind.Unspecified);
        built.Parameters[0].NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        built.Parameters[0].Value.Should().Be("2026-04-15T23:30:00.0000000Z");
        built.Parameters[1].NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        built.Parameters[1].Value.Should().Be("2026-04-15T23:30:00.0000000");
        built.Parameters[2].NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        built.Parameters[2].Value.Should().Be("2026-04-16");
    }

    [Fact]
    public void BuildSetClause_PreservesOriginalNonUtcOffsetForDateTimeOffsetValueConverter()
    {
        var nonUtc = new DateTimeOffset(2026, 4, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var observedInConverter = new List<DateTimeOffset>();
        var dtoToText = new ValueConverter<DateTimeOffset, string>(
            v => CaptureDateTimeOffset(v, observedInConverter),
            s => DateTimeOffset.Parse(s, CultureInfo.InvariantCulture)
        );

        var col = new ColumnMetadata("anonymised_at", typeof(DateTimeOffset?), "text", dtoToText);

        var built = ColumnAssignmentSql.BuildSetClause([
            (col, new ColumnAssignment.Set("AnonymisedAt", nonUtc)),
        ]);

        observedInConverter.Should().ContainSingle().Which.Should().Be(nonUtc);
        observedInConverter[0].Offset.Should().Be(TimeSpan.FromHours(2));
        built.Parameters.Should().ContainSingle();
        built.Parameters[0].Value.Should().Be("2026-04-15T14:30:00.0000000+02:00");
    }

    private static string CaptureDateTimeKind(DateTime value, List<DateTimeKind> observed)
    {
        observed.Add(value.Kind);
        return value.ToString("O", CultureInfo.InvariantCulture);
    }

    private static string CaptureDateTimeOffset(DateTimeOffset value, List<DateTimeOffset> observed)
    {
        observed.Add(value);
        return value.ToString("O", CultureInfo.InvariantCulture);
    }

    [Fact]
    public void BuildSetClause_CoercesDateTimeOffsetViaProviderClrTypeForWrapperValueConverters()
    {
        var plusTwo = TimeZoneInfo.CreateCustomTimeZone(
            "TestPlus2",
            TimeSpan.FromHours(2),
            "Test+02",
            "Test+02"
        );
        var instant = new DateTimeOffset(2026, 4, 15, 23, 30, 0, TimeSpan.Zero);

        var dateKeyConverter = new ValueConverter<DateKey, DateOnly>(
            v => v.Value,
            d => new DateKey(d)
        );
        var stampWrapperConverter = new ValueConverter<StampWrapper, DateTime>(
            v => v.Value,
            dt => new StampWrapper(dt)
        );

        var dateKeyCol = new ColumnMetadata(
            "deleted_on",
            typeof(DateKey?),
            "date",
            dateKeyConverter
        );
        var stampNoTzCol = new ColumnMetadata(
            "deleted_local",
            typeof(StampWrapper?),
            "timestamp without time zone",
            stampWrapperConverter
        );
        var stampTzCol = new ColumnMetadata(
            "deleted_utc",
            typeof(StampWrapper?),
            "timestamp with time zone",
            stampWrapperConverter
        );

        var built = ColumnAssignmentSql.BuildSetClause(
            [
                (dateKeyCol, new ColumnAssignment.Set("DeletedOn", instant)),
                (stampNoTzCol, new ColumnAssignment.Set("DeletedLocal", instant)),
                (stampTzCol, new ColumnAssignment.Set("DeletedUtc", instant)),
            ],
            parameterPrefix: "wvc",
            timeZone: plusTwo
        );

        built.Parameters.Should().HaveCount(3);

        built.Parameters[0].NpgsqlDbType.Should().Be(NpgsqlDbType.Date);
        built.Parameters[0].Value.Should().Be(new DateOnly(2026, 4, 16));

        built.Parameters[1].NpgsqlDbType.Should().Be(NpgsqlDbType.Timestamp);
        var noTz = built.Parameters[1].Value.Should().BeOfType<DateTime>().Subject;
        noTz.Kind.Should().Be(DateTimeKind.Unspecified);
        noTz.Should().Be(new DateTime(2026, 4, 15, 23, 30, 0, DateTimeKind.Unspecified));

        built.Parameters[2].NpgsqlDbType.Should().Be(NpgsqlDbType.TimestampTz);
        var utc = built.Parameters[2].Value.Should().BeOfType<DateTime>().Subject;
        utc.Kind.Should().Be(DateTimeKind.Utc);
        utc.Should().Be(new DateTime(2026, 4, 15, 23, 30, 0, DateTimeKind.Utc));
    }

    private readonly record struct DateKey(DateOnly Value);

    private readonly record struct StampWrapper(DateTime Value);

    [Fact]
    public void CreateProviderParameter_SetsDataTypeNameForTypedPostgresArraysAndPreservesBytea()
    {
        var jsonbArrayCol = new ColumnMetadata("docs", typeof(string[]), "jsonb[]", null);
        var citextArrayCol = new ColumnMetadata("emails", typeof(string[]), "citext[]", null);
        var varcharArrayCol = new ColumnMetadata("tags", typeof(string[]), "varchar(50)[]", null);
        var charVaryingArrayCol = new ColumnMetadata(
            "labels",
            typeof(string[]),
            "character varying(50)[]",
            null
        );
        var tstzArrayCol = new ColumnMetadata(
            "stamps",
            typeof(DateTimeOffset[]),
            "timestamp(6) with time zone[]",
            null
        );
        var numericArrayCol = new ColumnMetadata(
            "amounts",
            typeof(decimal[]),
            "numeric(18, 2)[]",
            null
        );
        var enumArrayCol = new ColumnMetadata(
            "enum_tags",
            typeof(string[]),
            "custom_tag_enum[]",
            null
        );
        var untypedArrayCol = new ColumnMetadata("raw_tags", typeof(string[]), string.Empty, null);
        var byteaCol = new ColumnMetadata("raw_blob", typeof(byte[]), "bytea", null);

        var jsonbValues = new[] { "{\"a\":1}" };
        var citextValues = new[] { "Alice@Example.com" };
        var stampValues = new[] { new DateTimeOffset(2026, 4, 15, 10, 0, 0, TimeSpan.Zero) };
        var numericValues = new[] { 12.34m };
        var rawBytes = new byte[] { 1, 2, 3 };

        var jsonbParam = PostgresParameterBinder.CreateTypedParameter(
            jsonbArrayCol,
            "p0",
            jsonbValues
        );
        jsonbParam.DataTypeName.Should().Be("jsonb[]");
        jsonbParam.Value.Should().BeSameAs(jsonbValues);

        var citextParam = PostgresParameterBinder.CreateTypedParameter(
            citextArrayCol,
            "p1",
            citextValues
        );
        citextParam.DataTypeName.Should().Be("citext[]");
        citextParam.Value.Should().BeSameAs(citextValues);

        var varcharParam = PostgresParameterBinder.CreateTypedParameter(
            varcharArrayCol,
            "p2",
            citextValues
        );
        varcharParam.DataTypeName.Should().Be("varchar[]");
        varcharParam.Value.Should().BeSameAs(citextValues);

        var charVaryingParam = PostgresParameterBinder.CreateTypedParameter(
            charVaryingArrayCol,
            "p3",
            citextValues
        );
        charVaryingParam.DataTypeName.Should().Be("character varying[]");
        charVaryingParam.Value.Should().BeSameAs(citextValues);

        var tstzParam = PostgresParameterBinder.CreateTypedParameter(
            tstzArrayCol,
            "p4",
            stampValues
        );
        tstzParam.DataTypeName.Should().Be("timestamp with time zone[]");
        tstzParam.Value.Should().BeSameAs(stampValues);

        var numericParam = PostgresParameterBinder.CreateTypedParameter(
            numericArrayCol,
            "p5",
            numericValues
        );
        numericParam.DataTypeName.Should().Be("numeric[]");
        numericParam.Value.Should().BeSameAs(numericValues);

        var enumParam = PostgresParameterBinder.CreateTypedParameter(
            enumArrayCol,
            "p6",
            citextValues
        );
        enumParam.DataTypeName.Should().Be("custom_tag_enum[]");
        enumParam.Value.Should().BeSameAs(citextValues);

        var untypedParam = PostgresParameterBinder.CreateTypedParameter(
            untypedArrayCol,
            "p7",
            citextValues
        );
        untypedParam.DataTypeName.Should().BeNullOrEmpty();
        untypedParam.Value.Should().BeSameAs(citextValues);

        var byteaParam = PostgresParameterBinder.CreateTypedParameter(byteaCol, "p8", rawBytes);
        byteaParam.NpgsqlDbType.Should().Be(NpgsqlDbType.Bytea);
        byteaParam.Value.Should().BeSameAs(rawBytes);
    }

    [Fact]
    public void TryCoerceTemporalValue_CoversAllSupportedTemporalConversionsAndRejectsUnsupported()
    {
        var plusTwo = TimeZoneInfo.CreateCustomTimeZone(
            "TestPlus2",
            TimeSpan.FromHours(2),
            "Test+02",
            "Test+02"
        );
        var dto = new DateTimeOffset(2026, 4, 15, 23, 30, 0, TimeSpan.Zero);

        PostgresParameterBinder
            .TryCoerceTemporalValue(dto, typeof(DateOnly?), plusTwo, out var coercedDate)
            .Should()
            .BeTrue();
        coercedDate.Should().Be(new DateOnly(2026, 4, 16));

        PostgresParameterBinder
            .TryCoerceTemporalValue(dto, typeof(DateTime), null, out var coercedDt)
            .Should()
            .BeTrue();
        coercedDt.Should().Be(dto.UtcDateTime);

        var localDt = new DateTime(2026, 4, 15, 10, 0, 0, DateTimeKind.Local);
        PostgresParameterBinder
            .TryCoerceTemporalValue(localDt, typeof(DateTimeOffset), null, out var fromLocal)
            .Should()
            .BeTrue();
        fromLocal.Should().Be(new DateTimeOffset(localDt).ToUniversalTime());

        var unspecDt = new DateTime(2026, 4, 15, 10, 0, 0, DateTimeKind.Unspecified);
        PostgresParameterBinder
            .TryCoerceTemporalValue(unspecDt, typeof(DateTimeOffset), null, out var fromUnspec)
            .Should()
            .BeTrue();
        fromUnspec.Should().Be(new DateTimeOffset(2026, 4, 15, 10, 0, 0, TimeSpan.Zero));

        var date = new DateOnly(2026, 4, 15);
        PostgresParameterBinder
            .TryCoerceTemporalValue(date, typeof(DateTime), null, out var fromDate)
            .Should()
            .BeTrue();
        var fromDateDt = fromDate.Should().BeOfType<DateTime>().Subject;
        fromDateDt.Should().Be(new DateTime(2026, 4, 15, 0, 0, 0, DateTimeKind.Unspecified));
        fromDateDt.Kind.Should().Be(DateTimeKind.Unspecified);

        PostgresParameterBinder
            .TryCoerceTemporalValue(unspecDt, typeof(DateOnly), null, out var dtToDate)
            .Should()
            .BeTrue();
        dtToDate.Should().Be(new DateOnly(2026, 4, 15));

        var time = new TimeOnly(14, 30, 15);
        PostgresParameterBinder
            .TryCoerceTemporalValue(time, typeof(TimeSpan), null, out var timeToSpan)
            .Should()
            .BeTrue();
        timeToSpan.Should().Be(new TimeSpan(14, 30, 15));

        var span = new TimeSpan(9, 45, 0);
        PostgresParameterBinder
            .TryCoerceTemporalValue(span, typeof(TimeOnly), null, out var spanToTime)
            .Should()
            .BeTrue();
        spanToTime.Should().Be(new TimeOnly(9, 45, 0));

        PostgresParameterBinder
            .TryCoerceTemporalValue("not-temporal", typeof(int), null, out var unchanged)
            .Should()
            .BeFalse();
        unchanged.Should().Be("not-temporal");
    }
}
