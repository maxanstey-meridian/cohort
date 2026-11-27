using System.Globalization;
using Cohort.Domain;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed record BuiltSetClause(string SetSql, IReadOnlyList<NpgsqlParameter> Parameters);

internal sealed record SqlPredicateClause(string Sql, NpgsqlParameter? Parameter);

internal static class ColumnAssignmentSql
{
    internal static BuiltSetClause BuildSetClause(
        IReadOnlyList<(ColumnMetadata Column, ColumnAssignment Assignment)> assignments,
        string parameterPrefix = "ca"
    )
    {
        ArgumentNullException.ThrowIfNull(assignments);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterPrefix);

        var lastIndexByColumn = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < assignments.Count; i++)
        {
            ArgumentNullException.ThrowIfNull(assignments[i].Column);
            ArgumentNullException.ThrowIfNull(assignments[i].Assignment);
            lastIndexByColumn[assignments[i].Column.ColumnName] = i;
        }

        var clauses = new List<string>(lastIndexByColumn.Count);
        var parameters = new List<NpgsqlParameter>(lastIndexByColumn.Count);
        var paramIndex = 0;

        for (var i = 0; i < assignments.Count; i++)
        {
            var (column, assignment) = assignments[i];
            if (lastIndexByColumn[column.ColumnName] != i)
            {
                continue;
            }

            var quotedCol = CohortHoldGuardSql.QuoteIdentifier(column.ColumnName);

            switch (assignment)
            {
                case ColumnAssignment.Set set:
                    if (set.Value is null)
                    {
                        clauses.Add($"{quotedCol} = NULL");
                    }
                    else
                    {
                        var paramName = string.Create(
                            CultureInfo.InvariantCulture,
                            $"{parameterPrefix}_{paramIndex++}"
                        );
                        parameters.Add(
                            PostgresParameterBinder.CreateTypedParameter(
                                column,
                                paramName,
                                set.Value
                            )
                        );
                        clauses.Add($"{quotedCol} = @{paramName}");
                    }
                    break;

                case ColumnAssignment.Increment increment:
                    {
                        var paramName = string.Create(
                            CultureInfo.InvariantCulture,
                            $"{parameterPrefix}_{paramIndex++}"
                        );
                        parameters.Add(
                            CreateIncrementParameter(column, paramName, increment.Delta)
                        );
                        clauses.Add($"{quotedCol} = {quotedCol} + @{paramName}");
                    }
                    break;

                default:
                    throw new NotSupportedException(
                        $"Unsupported column assignment type '{assignment.GetType().FullName}'."
                    );
            }
        }

        return new BuiltSetClause(string.Join(", ", clauses), parameters);
    }

    internal static SqlPredicateClause BuildNotSoftDeletedPredicate(
        ColumnMetadata markerColumn,
        string? tableAlias = null,
        string parameterName = "sdMarkerTrue"
    )
    {
        ArgumentNullException.ThrowIfNull(markerColumn);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);

        var quotedCol = CohortHoldGuardSql.QuoteIdentifier(markerColumn.ColumnName);
        var colRef = string.IsNullOrWhiteSpace(tableAlias)
            ? quotedCol
            : $"{tableAlias}.{quotedCol}";

        var underlyingClrType = Nullable.GetUnderlyingType(markerColumn.ClrType)
            ?? markerColumn.ClrType;
        var rawProviderType = markerColumn.ValueConverter?.ProviderClrType ?? markerColumn.ClrType;
        var underlyingProviderType = Nullable.GetUnderlyingType(rawProviderType) ?? rawProviderType;

        if (underlyingClrType == typeof(bool) && underlyingProviderType == typeof(bool))
        {
            return new SqlPredicateClause($"{colRef} IS NOT TRUE", Parameter: null);
        }

        if (underlyingClrType == typeof(bool))
        {
            var convertedTrue = PostgresParameterBinder.ConvertColumnValue(markerColumn, true);
            return new SqlPredicateClause(
                $"{colRef} IS DISTINCT FROM @{parameterName}",
                PostgresParameterBinder.CreateProviderParameter(
                    markerColumn,
                    parameterName,
                    convertedTrue
                )
            );
        }

        return new SqlPredicateClause($"{colRef} IS NULL", Parameter: null);
    }

    internal static NpgsqlParameter CreateNullableTypedParameter(
        ColumnMetadata column,
        string parameterName,
        object? value
    )
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentException.ThrowIfNullOrWhiteSpace(parameterName);

        if (value is not null)
        {
            return PostgresParameterBinder.CreateTypedParameter(column, parameterName, value);
        }

        var dbType = InferNpgsqlDbType(column);
        return dbType is { } resolved
            ? new NpgsqlParameter(parameterName, resolved) { Value = DBNull.Value }
            : new NpgsqlParameter(parameterName, DBNull.Value);
    }

    private static NpgsqlParameter CreateIncrementParameter(
        ColumnMetadata column,
        string parameterName,
        int delta
    )
    {
        var rawProviderType = column.ValueConverter?.ProviderClrType ?? column.ClrType;
        var underlyingType = Nullable.GetUnderlyingType(rawProviderType) ?? rawProviderType;

        if (underlyingType == typeof(short))
        {
            return new NpgsqlParameter(parameterName, NpgsqlDbType.Smallint)
            {
                Value = checked((short)delta),
            };
        }

        if (underlyingType == typeof(int))
        {
            return new NpgsqlParameter(parameterName, NpgsqlDbType.Integer) { Value = delta };
        }

        if (underlyingType == typeof(long))
        {
            return new NpgsqlParameter(parameterName, NpgsqlDbType.Bigint) { Value = (long)delta };
        }

        if (underlyingType == typeof(decimal))
        {
            return new NpgsqlParameter(parameterName, NpgsqlDbType.Numeric)
            {
                Value = (decimal)delta,
            };
        }

        if (underlyingType == typeof(float))
        {
            return new NpgsqlParameter(parameterName, NpgsqlDbType.Real) { Value = (float)delta };
        }

        if (underlyingType == typeof(double))
        {
            return new NpgsqlParameter(parameterName, NpgsqlDbType.Double)
            {
                Value = (double)delta,
            };
        }

        return new NpgsqlParameter(parameterName, NpgsqlDbType.Integer) { Value = delta };
    }

    private static NpgsqlDbType? InferNpgsqlDbType(ColumnMetadata column)
    {
        var storeType = column.StoreType;
        if (!string.IsNullOrWhiteSpace(storeType))
        {
            var trimmed = storeType.Trim();
            var isArray = false;
            while (trimmed.EndsWith("[]", StringComparison.Ordinal))
            {
                isArray = true;
                trimmed = trimmed[..^2].TrimEnd();
            }

            var inferred = InferScalarStoreType(trimmed);
            if (isArray)
            {
                return inferred is { } elementType ? NpgsqlDbType.Array | elementType : null;
            }

            if (inferred is { } scalarType)
            {
                return scalarType;
            }
        }

        var rawProviderType = column.ValueConverter?.ProviderClrType ?? column.ClrType;
        var underlyingType = Nullable.GetUnderlyingType(rawProviderType) ?? rawProviderType;

        if (underlyingType == typeof(Guid))
        {
            return NpgsqlDbType.Uuid;
        }

        if (underlyingType == typeof(DateOnly))
        {
            return NpgsqlDbType.Date;
        }

        if (underlyingType == typeof(DateTimeOffset))
        {
            return NpgsqlDbType.TimestampTz;
        }

        if (underlyingType == typeof(DateTime))
        {
            return PostgresParameterBinder.IsTimestampWithoutTimeZone(storeType)
                ? NpgsqlDbType.Timestamp
                : NpgsqlDbType.TimestampTz;
        }

        if (underlyingType == typeof(short))
        {
            return NpgsqlDbType.Smallint;
        }

        if (underlyingType == typeof(int))
        {
            return NpgsqlDbType.Integer;
        }

        if (underlyingType == typeof(long))
        {
            return NpgsqlDbType.Bigint;
        }

        if (underlyingType == typeof(decimal))
        {
            return NpgsqlDbType.Numeric;
        }

        if (underlyingType == typeof(float))
        {
            return NpgsqlDbType.Real;
        }

        if (underlyingType == typeof(double))
        {
            return NpgsqlDbType.Double;
        }

        if (underlyingType == typeof(bool))
        {
            return NpgsqlDbType.Boolean;
        }

        if (underlyingType == typeof(byte[]))
        {
            return NpgsqlDbType.Bytea;
        }

        if (underlyingType == typeof(string))
        {
            return NpgsqlDbType.Text;
        }

        if (underlyingType == typeof(char))
        {
            return NpgsqlDbType.Char;
        }

        if (underlyingType == typeof(TimeOnly))
        {
            return NpgsqlDbType.Time;
        }

        if (underlyingType == typeof(TimeSpan))
        {
            return NpgsqlDbType.Interval;
        }

        return null;
    }

    private static NpgsqlDbType? InferScalarStoreType(string storeType)
    {
        if (storeType.Contains("uuid", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Uuid;
        }

        if (storeType.Contains("jsonb", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Jsonb;
        }

        if (storeType.Contains("json", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Json;
        }

        if (storeType.Contains("citext", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Citext;
        }

        if (storeType.Contains("timestamptz", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.TimestampTz;
        }

        if (storeType.Contains("timestamp", StringComparison.OrdinalIgnoreCase))
        {
            return storeType.Contains("with time zone", StringComparison.OrdinalIgnoreCase)
                ? NpgsqlDbType.TimestampTz
                : NpgsqlDbType.Timestamp;
        }

        if (storeType.Equals("date", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Date;
        }

        if (storeType.Contains("timetz", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.TimeTz;
        }

        if (storeType.StartsWith("time", StringComparison.OrdinalIgnoreCase))
        {
            return storeType.Contains("with time zone", StringComparison.OrdinalIgnoreCase)
                ? NpgsqlDbType.TimeTz
                : NpgsqlDbType.Time;
        }

        if (storeType.Contains("interval", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Interval;
        }

        if (storeType.Contains("bool", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Boolean;
        }

        if (
            storeType.Contains("smallint", StringComparison.OrdinalIgnoreCase)
            || storeType.Equals("int2", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Smallint;
        }

        if (
            storeType.Contains("bigint", StringComparison.OrdinalIgnoreCase)
            || storeType.Equals("int8", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Bigint;
        }

        if (
            storeType.Contains("integer", StringComparison.OrdinalIgnoreCase)
            || storeType.Equals("int4", StringComparison.OrdinalIgnoreCase)
            || storeType.Equals("int", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Integer;
        }

        if (
            storeType.Contains("numeric", StringComparison.OrdinalIgnoreCase)
            || storeType.Contains("decimal", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Numeric;
        }

        if (
            storeType.Contains("real", StringComparison.OrdinalIgnoreCase)
            || storeType.Equals("float4", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Real;
        }

        if (
            storeType.Contains("double", StringComparison.OrdinalIgnoreCase)
            || storeType.Equals("float8", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Double;
        }

        if (storeType.Contains("bytea", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Bytea;
        }

        if (
            storeType.StartsWith("varchar", StringComparison.OrdinalIgnoreCase)
            || storeType.StartsWith("character varying", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Varchar;
        }

        if (
            storeType.StartsWith("char", StringComparison.OrdinalIgnoreCase)
            || storeType.StartsWith("character", StringComparison.OrdinalIgnoreCase)
        )
        {
            return NpgsqlDbType.Char;
        }

        if (storeType.Equals("text", StringComparison.OrdinalIgnoreCase))
        {
            return NpgsqlDbType.Text;
        }

        return null;
    }
}
