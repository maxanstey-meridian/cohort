using Cohort.Domain;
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
    public void CreateNullableTypedParameter_BindsNullWithInferredDbTypeAndNonNullViaBinder()
    {
        var textCol = new ColumnMetadata("notes", typeof(string), "text", null);
        var uuidCol = new ColumnMetadata("ref_id", typeof(Guid?), "uuid", null);
        var jsonbCol = new ColumnMetadata("payload", typeof(string), "jsonb", null);
        var fallbackCol = new ColumnMetadata("count", typeof(long?), string.Empty, null);

        var nullText = ColumnAssignmentSql.CreateNullableTypedParameter(textCol, "p0", null);
        nullText.ParameterName.Should().Be("p0");
        nullText.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        nullText.Value.Should().Be(DBNull.Value);

        var nullUuid = ColumnAssignmentSql.CreateNullableTypedParameter(uuidCol, "p1", null);
        nullUuid.NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        nullUuid.Value.Should().Be(DBNull.Value);

        var nullJsonb = ColumnAssignmentSql.CreateNullableTypedParameter(jsonbCol, "p2", null);
        nullJsonb.NpgsqlDbType.Should().Be(NpgsqlDbType.Jsonb);
        nullJsonb.Value.Should().Be(DBNull.Value);

        var nullFallback = ColumnAssignmentSql.CreateNullableTypedParameter(
            fallbackCol,
            "p3",
            null
        );
        nullFallback.NpgsqlDbType.Should().Be(NpgsqlDbType.Bigint);
        nullFallback.Value.Should().Be(DBNull.Value);

        var nonNullText = ColumnAssignmentSql.CreateNullableTypedParameter(textCol, "p4", "hello");
        nonNullText.NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        nonNullText.Value.Should().Be("hello");
    }

    [Theory]
    [InlineData("uuid[]", typeof(Guid[]), NpgsqlDbType.Array | NpgsqlDbType.Uuid)]
    [InlineData("integer[]", typeof(int[]), NpgsqlDbType.Array | NpgsqlDbType.Integer)]
    [InlineData("integer[][]", typeof(int[,]), NpgsqlDbType.Array | NpgsqlDbType.Integer)]
    [InlineData("text[]", typeof(string[]), NpgsqlDbType.Array | NpgsqlDbType.Text)]
    [InlineData("varchar(50)[]", typeof(string[]), NpgsqlDbType.Array | NpgsqlDbType.Varchar)]
    [InlineData("jsonb[]", typeof(string[]), NpgsqlDbType.Array | NpgsqlDbType.Jsonb)]
    [InlineData("boolean[]", typeof(bool[]), NpgsqlDbType.Array | NpgsqlDbType.Boolean)]
    [InlineData("timestamp(6) with time zone", typeof(DateTimeOffset?), NpgsqlDbType.TimestampTz)]
    [InlineData("timestamp(3) without time zone", typeof(DateTime?), NpgsqlDbType.Timestamp)]
    [InlineData("time(6) with time zone", typeof(DateTimeOffset?), NpgsqlDbType.TimeTz)]
    [InlineData("time(3) without time zone", typeof(TimeOnly?), NpgsqlDbType.Time)]
    [InlineData(
        "timestamp(6) with time zone[]",
        typeof(DateTimeOffset[]),
        NpgsqlDbType.Array | NpgsqlDbType.TimestampTz
    )]
    public void CreateNullableTypedParameter_HandlesArrayAndPrecisionQualifiedTemporalStoreTypes(
        string storeType,
        Type clrType,
        NpgsqlDbType expectedDbType
    )
    {
        var column = new ColumnMetadata("col", clrType, storeType, null);

        var parameter = ColumnAssignmentSql.CreateNullableTypedParameter(column, "p0", null);

        parameter.ParameterName.Should().Be("p0");
        parameter.NpgsqlDbType.Should().Be(expectedDbType);
        parameter.Value.Should().Be(DBNull.Value);
    }

    [Fact]
    public void CreateNullableTypedParameter_LeavesUnknownArrayStoreTypeUntypedForNull()
    {
        var column = new ColumnMetadata("custom_tags", typeof(string[]), "custom_tag_enum[]", null);

        var parameter = ColumnAssignmentSql.CreateNullableTypedParameter(column, "p0", null);

        parameter.ParameterName.Should().Be("p0");
        parameter.NpgsqlDbType.Should().Be(NpgsqlDbType.Unknown);
        parameter.Value.Should().Be(DBNull.Value);
    }
}
