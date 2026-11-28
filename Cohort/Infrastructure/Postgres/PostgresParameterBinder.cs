using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Infrastructure.Postgres;

internal static class PostgresParameterBinder
{
    internal static bool TryCoerceTemporalValue(
        object rawValue,
        Type targetType,
        TimeZoneInfo? timeZone,
        out object coercedValue
    )
    {
        ArgumentNullException.ThrowIfNull(rawValue);
        ArgumentNullException.ThrowIfNull(targetType);

        var underlyingTargetType = Nullable.GetUnderlyingType(targetType) ?? targetType;

        switch (rawValue)
        {
            case DateTimeOffset dto when underlyingTargetType == typeof(DateOnly):
                var zoned = timeZone is not null ? TimeZoneInfo.ConvertTime(dto, timeZone) : dto;
                coercedValue = DateOnly.FromDateTime(zoned.DateTime);
                return true;

            case DateTimeOffset dto when underlyingTargetType == typeof(DateTime):
                coercedValue = dto.UtcDateTime;
                return true;

            case DateTime dt when underlyingTargetType == typeof(DateTimeOffset):
                coercedValue =
                    dt.Kind == DateTimeKind.Local
                        ? new DateTimeOffset(dt).ToUniversalTime()
                        : new DateTimeOffset(
                            DateTime.SpecifyKind(dt, DateTimeKind.Utc),
                            TimeSpan.Zero
                        );
                return true;

            case DateOnly d when underlyingTargetType == typeof(DateTime):
                coercedValue = d.ToDateTime(TimeOnly.MinValue, DateTimeKind.Unspecified);
                return true;

            case DateTime dt when underlyingTargetType == typeof(DateOnly):
                coercedValue = DateOnly.FromDateTime(dt);
                return true;

            case TimeOnly t when underlyingTargetType == typeof(TimeSpan):
                coercedValue = t.ToTimeSpan();
                return true;

            case TimeSpan ts when underlyingTargetType == typeof(TimeOnly):
                coercedValue = TimeOnly.FromTimeSpan(ts);
                return true;

            default:
                coercedValue = rawValue;
                return false;
        }
    }

    internal static object ConvertColumnValue(
        ColumnMetadata column,
        object value,
        TimeZoneInfo? timeZone = null
    )
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentNullException.ThrowIfNull(value);

        if (column.ValueConverter is not { } converter)
        {
            var underlyingClrType = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
            if (
                !underlyingClrType.IsInstanceOfType(value)
                && TryCoerceTemporalValue(value, underlyingClrType, timeZone, out var coerced)
            )
            {
                return AdjustTemporalKind(coerced, column.StoreType);
            }

            return value;
        }

        if (converter.ModelClrType.IsInstanceOfType(value))
        {
            return converter.ConvertToProvider(value) ?? value;
        }

        if (converter.ProviderClrType.IsInstanceOfType(value))
        {
            return value;
        }

        var underlyingModelType = Nullable.GetUnderlyingType(converter.ModelClrType)
            ?? converter.ModelClrType;
        if (TryCoerceTemporalValue(value, underlyingModelType, timeZone, out var coercedModel))
        {
            var adjustedModel = AdjustTemporalKind(coercedModel, column.StoreType);
            return converter.ConvertToProvider(adjustedModel) ?? adjustedModel;
        }

        var underlyingProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
            ?? converter.ProviderClrType;
        if (
            TryCoerceTemporalValue(value, underlyingProviderType, timeZone, out var coercedProvider)
        )
        {
            return AdjustTemporalKind(coercedProvider, column.StoreType);
        }

        return converter.ConvertToProvider(value) ?? value;
    }

    internal static NpgsqlParameter CreateTypedParameter(
        ColumnMetadata column,
        string parameterName,
        object value,
        TimeZoneInfo? timeZone = null
    )
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);
        ArgumentNullException.ThrowIfNull(value);

        var providerValue = ConvertColumnValue(column, value, timeZone);
        return CreateProviderParameter(column, parameterName, providerValue);
    }

    internal static bool TryCreateErasureSubjectParameter(
        ColumnMetadata column,
        string parameterName,
        object subjectValue,
        TimeZoneInfo? timeZone,
        [NotNullWhen(true)] out NpgsqlParameter? parameter
    )
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);
        ArgumentNullException.ThrowIfNull(subjectValue);

        var converter = column.ValueConverter;
        var providerClrType = converter?.ProviderClrType ?? column.ClrType;
        var providerType = Nullable.GetUnderlyingType(providerClrType) ?? providerClrType;
        var underlyingModelType = converter is not null
            ? Nullable.GetUnderlyingType(converter.ModelClrType) ?? converter.ModelClrType
            : null;

        if (
            converter is not null
            && underlyingModelType is not null
            && underlyingModelType.IsInstanceOfType(subjectValue)
        )
        {
            var converted = converter.ConvertToProvider(subjectValue);
            if (converted is null)
            {
                parameter = null;
                return false;
            }

            parameter = CreateProviderParameter(column, parameterName, converted);
            return true;
        }

        if (providerType.IsInstanceOfType(subjectValue))
        {
            parameter = CreateProviderParameter(column, parameterName, subjectValue);
            return true;
        }

        if (providerType == typeof(string) && subjectValue is Guid guidValue)
        {
            var formatted = guidValue.ToString("D");
            if (converter is not null && underlyingModelType == typeof(string))
            {
                var converted = converter.ConvertToProvider(formatted);
                if (converted is null)
                {
                    parameter = null;
                    return false;
                }

                parameter = CreateProviderParameter(column, parameterName, converted);
                return true;
            }

            parameter = CreateProviderParameter(column, parameterName, formatted);
            return true;
        }

        if (providerType == typeof(Guid) && subjectValue is string strValue)
        {
            if (!Guid.TryParse(strValue, out var parsedGuid))
            {
                parameter = null;
                return false;
            }

            parameter = CreateProviderParameter(column, parameterName, parsedGuid);
            return true;
        }

        if (
            converter is not null
            && underlyingModelType is not null
            && TryCoerceTemporalValue(
                subjectValue,
                underlyingModelType,
                timeZone,
                out var coercedModel
            )
        )
        {
            var adjustedModel = AdjustTemporalKind(coercedModel, column.StoreType);
            var converted = converter.ConvertToProvider(adjustedModel);
            if (converted is null)
            {
                parameter = null;
                return false;
            }

            parameter = CreateProviderParameter(column, parameterName, converted);
            return true;
        }

        if (TryCoerceTemporalValue(subjectValue, providerType, timeZone, out var coercedProvider))
        {
            var adjustedProvider = AdjustTemporalKind(coercedProvider, column.StoreType);
            parameter = CreateProviderParameter(column, parameterName, adjustedProvider);
            return true;
        }

        if (
            converter is not null
            && underlyingModelType is not null
            && TryCoerceIntegerValue(subjectValue, underlyingModelType, out var coercedModelInt)
        )
        {
            var converted = converter.ConvertToProvider(coercedModelInt);
            if (converted is null)
            {
                parameter = null;
                return false;
            }

            parameter = CreateProviderParameter(column, parameterName, converted);
            return true;
        }

        if (TryCoerceIntegerValue(subjectValue, providerType, out var coercedProviderInt))
        {
            parameter = CreateProviderParameter(column, parameterName, coercedProviderInt);
            return true;
        }

        parameter = null;
        return false;
    }

    private static bool TryCoerceIntegerValue(
        object rawValue,
        Type targetType,
        [NotNullWhen(true)] out object? coercedValue
    )
    {
        if (targetType == typeof(short))
        {
            switch (rawValue)
            {
                case int i when i is >= short.MinValue and <= short.MaxValue:
                    coercedValue = (short)i;
                    return true;
                case long l when l is >= short.MinValue and <= short.MaxValue:
                    coercedValue = (short)l;
                    return true;
                case string s
                    when short.TryParse(
                        s,
                        NumberStyles.Integer,
                        CultureInfo.InvariantCulture,
                        out var parsed
                    ):
                    coercedValue = parsed;
                    return true;
            }
        }
        else if (targetType == typeof(int))
        {
            switch (rawValue)
            {
                case short s:
                    coercedValue = (int)s;
                    return true;
                case long l when l is >= int.MinValue and <= int.MaxValue:
                    coercedValue = (int)l;
                    return true;
                case string s
                    when int.TryParse(
                        s,
                        NumberStyles.Integer,
                        CultureInfo.InvariantCulture,
                        out var parsed
                    ):
                    coercedValue = parsed;
                    return true;
            }
        }
        else if (targetType == typeof(long))
        {
            switch (rawValue)
            {
                case short s:
                    coercedValue = (long)s;
                    return true;
                case int i:
                    coercedValue = (long)i;
                    return true;
                case string s
                    when long.TryParse(
                        s,
                        NumberStyles.Integer,
                        CultureInfo.InvariantCulture,
                        out var parsed
                    ):
                    coercedValue = parsed;
                    return true;
            }
        }

        coercedValue = null;
        return false;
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

            case Array when !string.IsNullOrWhiteSpace(storeType):
                return new NpgsqlParameter(parameterName, providerValue)
                {
                    DataTypeName = NormalizeArrayDataTypeName(storeType),
                };

            default:
                return new NpgsqlParameter(parameterName, providerValue);
        }
    }

    private static string NormalizeArrayDataTypeName(string storeType)
    {
        var trimmed = storeType.Trim();
        var openParen = trimmed.IndexOf('(');
        if (openParen < 0)
        {
            return trimmed;
        }

        var closeParen = trimmed.IndexOf(')', openParen + 1);
        if (closeParen < 0)
        {
            return trimmed;
        }

        var prefix = trimmed.AsSpan(0, openParen).TrimEnd();
        var suffix = trimmed.AsSpan(closeParen + 1);
        return string.Concat(prefix, suffix);
    }

    private static object AdjustTemporalKind(object coercedValue, string storeType)
    {
        if (coercedValue is not DateTime coercedDateTime)
        {
            return coercedValue;
        }

        if (IsTimestampWithoutTimeZone(storeType))
        {
            return DateTime.SpecifyKind(coercedDateTime, DateTimeKind.Unspecified);
        }

        if (IsTimestampWithTimeZone(storeType))
        {
            return coercedDateTime.Kind == DateTimeKind.Local
                ? coercedDateTime.ToUniversalTime()
                : DateTime.SpecifyKind(coercedDateTime, DateTimeKind.Utc);
        }

        return coercedDateTime;
    }

    internal static object? ConvertProviderValueToModel(ColumnMetadata column, object? rawValue)
    {
        ArgumentNullException.ThrowIfNull(column);
        return ConvertProviderValueToModel(
            column.ClrType,
            column.StoreType,
            column.ValueConverter,
            rawValue
        );
    }

    internal static object? ConvertProviderValueToModel(
        Type clrType,
        string storeType,
        ValueConverter? converter,
        object? rawValue
    )
    {
        ArgumentNullException.ThrowIfNull(clrType);

        if (rawValue is null || rawValue is DBNull)
        {
            return null;
        }

        if (converter is not null)
        {
            if (converter.ProviderClrType.IsInstanceOfType(rawValue))
            {
                return converter.ConvertFromProvider(AdjustTemporalKind(rawValue, storeType));
            }

            var targetProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
                ?? converter.ProviderClrType;
            if (
                rawValue is DateTime
                && targetProviderType == typeof(DateTimeOffset)
                && TryCoerceTemporalValue(
                    rawValue,
                    targetProviderType,
                    timeZone: null,
                    out var coercedDateTimeOffset
                )
            )
            {
                return converter.ConvertFromProvider(
                    AdjustTemporalKind(coercedDateTimeOffset, storeType)
                );
            }

            if (converter.ModelClrType.IsInstanceOfType(rawValue))
            {
                return AdjustTemporalKind(rawValue, storeType);
            }

            object coercedProviderValue;
            if (
                TryCoerceTemporalValue(
                    rawValue,
                    targetProviderType,
                    timeZone: null,
                    out var temporalProviderValue
                )
            )
            {
                coercedProviderValue = AdjustTemporalKind(temporalProviderValue, storeType);
            }
            else if (targetProviderType.IsEnum)
            {
                coercedProviderValue = Enum.ToObject(targetProviderType, rawValue);
            }
            else if (
                targetProviderType == typeof(Guid)
                && rawValue is string providerGuidText
                && Guid.TryParse(providerGuidText, out var parsedProviderGuid)
            )
            {
                coercedProviderValue = parsedProviderGuid;
            }
            else
            {
                coercedProviderValue = Convert.ChangeType(
                    rawValue,
                    targetProviderType,
                    CultureInfo.InvariantCulture
                );
            }

            return converter.ConvertFromProvider(coercedProviderValue);
        }

        var underlyingType = Nullable.GetUnderlyingType(clrType) ?? clrType;
        if (underlyingType.IsInstanceOfType(rawValue))
        {
            return AdjustTemporalKind(rawValue, storeType);
        }

        if (underlyingType.IsEnum)
        {
            return Enum.ToObject(underlyingType, rawValue);
        }

        if (TryCoerceTemporalValue(rawValue, underlyingType, timeZone: null, out var temporalValue))
        {
            return AdjustTemporalKind(temporalValue, storeType);
        }

        if (
            underlyingType == typeof(Guid)
            && rawValue is string guidText
            && Guid.TryParse(guidText, out var parsedGuid)
        )
        {
            return parsedGuid;
        }

        return Convert.ChangeType(rawValue, underlyingType, CultureInfo.InvariantCulture);
    }

    internal static Guid? TryConvertProviderTenantId(ColumnMetadata tenantColumn, object? rawValue)
    {
        ArgumentNullException.ThrowIfNull(tenantColumn);

        if (rawValue is null || rawValue is DBNull)
        {
            return null;
        }

        if (tenantColumn.ValueConverter is { } converter)
        {
            var underlyingModelType = Nullable.GetUnderlyingType(converter.ModelClrType)
                ?? converter.ModelClrType;
            var underlyingProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
                ?? converter.ProviderClrType;
            if (
                underlyingModelType != typeof(Guid)
                && underlyingProviderType == typeof(Guid)
                && rawValue is Guid providerGuid
            )
            {
                return providerGuid;
            }
        }

        var modelValue = ConvertProviderValueToModel(tenantColumn, rawValue);
        return modelValue switch
        {
            null => null,
            Guid guid => guid,
            string s when Guid.TryParse(s, out var parsed) => parsed,
            _ => throw new InvalidOperationException(
                $"Tenant column '{tenantColumn.ColumnName}' value '{modelValue}' of type '{modelValue.GetType().Name}' could not be converted to Guid."
            ),
        };
    }

    internal static bool IsTimestampWithTimeZone(string storeType) =>
        !string.IsNullOrWhiteSpace(storeType)
        && (
            storeType.Contains("timestamptz", StringComparison.OrdinalIgnoreCase)
            || storeType.Contains("with time zone", StringComparison.OrdinalIgnoreCase)
        );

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
