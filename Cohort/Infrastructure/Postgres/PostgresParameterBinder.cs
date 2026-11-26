using Cohort.Modules.Registry.Contracts;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Infrastructure.Postgres;

internal static class PostgresParameterBinder
{
    internal static object ConvertColumnValue(ColumnMetadata column, object value)
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentNullException.ThrowIfNull(value);

        if (column.ValueConverter is not { } converter)
        {
            return value;
        }

        if (
            !converter.ModelClrType.IsInstanceOfType(value)
            && converter.ProviderClrType.IsInstanceOfType(value)
        )
        {
            return value;
        }

        return converter.ConvertToProvider(value) ?? value;
    }

    internal static NpgsqlParameter CreateTypedParameter(
        ColumnMetadata column,
        string parameterName,
        object value
    )
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);
        ArgumentNullException.ThrowIfNull(value);

        var providerValue = ConvertColumnValue(column, value);
        return CreateProviderParameter(column, parameterName, providerValue);
    }

    internal static NpgsqlParameter CreateProviderParameter(
        ColumnMetadata column,
        string parameterName,
        object providerValue
    )
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);
        ArgumentNullException.ThrowIfNull(providerValue);

        var storeType = column.StoreType;

        switch (providerValue)
        {
            case Guid guidValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Uuid) { Value = guidValue };

            case DateOnly dateOnlyValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Date)
                {
                    Value = dateOnlyValue,
                };

            case DateTime dateTimeValue:
                if (IsTimestampWithoutTimeZone(storeType))
                {
                    return new NpgsqlParameter(parameterName, NpgsqlDbType.Timestamp)
                    {
                        Value = DateTime.SpecifyKind(dateTimeValue, DateTimeKind.Unspecified),
                    };
                }

                var utcDateTime =
                    dateTimeValue.Kind == DateTimeKind.Local
                        ? dateTimeValue.ToUniversalTime()
                        : DateTime.SpecifyKind(dateTimeValue, DateTimeKind.Utc);
                return new NpgsqlParameter(parameterName, NpgsqlDbType.TimestampTz)
                {
                    Value = utcDateTime,
                };

            case DateTimeOffset dateTimeOffsetValue:
                if (IsTimestampWithoutTimeZone(storeType))
                {
                    return new NpgsqlParameter(parameterName, NpgsqlDbType.Timestamp)
                    {
                        Value = DateTime.SpecifyKind(
                            dateTimeOffsetValue.UtcDateTime,
                            DateTimeKind.Unspecified
                        ),
                    };
                }

                return new NpgsqlParameter(parameterName, NpgsqlDbType.TimestampTz)
                {
                    Value = dateTimeOffsetValue.ToUniversalTime(),
                };

            case short shortValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Smallint)
                {
                    Value = shortValue,
                };

            case int intValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Integer)
                {
                    Value = intValue,
                };

            case long longValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Bigint)
                {
                    Value = longValue,
                };

            case decimal decimalValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Numeric)
                {
                    Value = decimalValue,
                };

            case float floatValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Real) { Value = floatValue };

            case double doubleValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Double)
                {
                    Value = doubleValue,
                };

            case bool boolValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Boolean)
                {
                    Value = boolValue,
                };

            case byte[] bytesValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Bytea)
                {
                    Value = bytesValue,
                };

            case string stringValue:
                return CreateStringParameter(parameterName, stringValue, storeType);

            case char charValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Char) { Value = charValue };

            case TimeOnly timeOnlyValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Time)
                {
                    Value = timeOnlyValue,
                };

            case TimeSpan timeSpanValue:
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Interval)
                {
                    Value = timeSpanValue,
                };

            default:
                return new NpgsqlParameter(parameterName, providerValue);
        }
    }

    internal static NpgsqlParameter CreateCutoffParameter(
        ColumnMetadata anchorColumn,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        string parameterName = "cutoff"
    )
    {
        ArgumentNullException.ThrowIfNull(anchorColumn);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);

        var underlyingClrType = Nullable.GetUnderlyingType(anchorColumn.ClrType)
            ?? anchorColumn.ClrType;
        var isTimestampWithoutTimeZone = IsTimestampWithoutTimeZone(anchorColumn.StoreType);

        object modelValue;
        if (underlyingClrType == typeof(DateOnly))
        {
            modelValue = effectiveCutoffDate;
        }
        else if (underlyingClrType == typeof(DateTime))
        {
            modelValue = isTimestampWithoutTimeZone
                ? DateTime.SpecifyKind(effectiveCutoffUtc.UtcDateTime, DateTimeKind.Unspecified)
                : effectiveCutoffUtc.UtcDateTime;
        }
        else
        {
            modelValue = effectiveCutoffUtc;
        }

        return CreateTypedParameter(anchorColumn, parameterName, modelValue);
    }

    internal static NpgsqlParameter CreateTenantParameter(
        ColumnMetadata tenantColumn,
        Guid tenantId,
        string parameterName = "tenantId"
    )
    {
        ArgumentNullException.ThrowIfNull(tenantColumn);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);

        return CreateTypedParameter(tenantColumn, parameterName, tenantId);
    }

    internal static bool IsTimestampWithoutTimeZone(string storeType)
    {
        if (string.IsNullOrWhiteSpace(storeType))
        {
            return false;
        }

        if (
            storeType.Contains("timestamptz", StringComparison.OrdinalIgnoreCase)
            || storeType.Contains("with time zone", StringComparison.OrdinalIgnoreCase)
        )
        {
            return false;
        }

        return storeType.Contains("timestamp", StringComparison.OrdinalIgnoreCase);
    }

    private static NpgsqlParameter CreateStringParameter(
        string parameterName,
        string value,
        string storeType
    )
    {
        if (!string.IsNullOrWhiteSpace(storeType))
        {
            if (storeType.Contains("jsonb", StringComparison.OrdinalIgnoreCase))
            {
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Jsonb) { Value = value };
            }

            if (storeType.Contains("json", StringComparison.OrdinalIgnoreCase))
            {
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Json) { Value = value };
            }

            if (
                storeType.Contains("uuid", StringComparison.OrdinalIgnoreCase)
                && Guid.TryParse(value, out var parsedGuid)
            )
            {
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Uuid) { Value = parsedGuid };
            }

            if (storeType.Contains("citext", StringComparison.OrdinalIgnoreCase))
            {
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Citext) { Value = value };
            }

            if (
                storeType.StartsWith("varchar", StringComparison.OrdinalIgnoreCase)
                || storeType.StartsWith("character varying", StringComparison.OrdinalIgnoreCase)
            )
            {
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Varchar) { Value = value };
            }

            if (
                storeType.StartsWith("char", StringComparison.OrdinalIgnoreCase)
                || storeType.StartsWith("character", StringComparison.OrdinalIgnoreCase)
            )
            {
                return new NpgsqlParameter(parameterName, NpgsqlDbType.Char) { Value = value };
            }
        }

        return new NpgsqlParameter(parameterName, NpgsqlDbType.Text) { Value = value };
    }
}
