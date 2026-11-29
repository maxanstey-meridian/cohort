using System.Collections;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Infrastructure.Postgres;
using Cohort.Migrations;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Npgsql;
using NpgsqlTypes;

namespace Cohort.Modules.Retention.Infrastructure;

internal sealed class TypedRetentionStepExecutor<TEntity, TStep>(TStep step)
    : IRetentionStepExecutor
    where TStep : class, IRetentionStep<TEntity>
{
    public Type EntityType => typeof(TEntity);

    public Task ExecuteAsync(
        object entity,
        RetirementStepContext context,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(entity);
        ArgumentNullException.ThrowIfNull(context);

        return step.ExecuteAsync((TEntity)entity, context, cancellationToken);
    }
}

internal sealed record LoadedRetentionEntity(string RecordKey, object Entity);

/// <summary>
/// Loads pre-mutation EF Core entities for confirmed retiring rows and invokes registered
/// <see cref="IRetentionStep{TEntity}"/> instances inside the batch transaction. Pre-mutation
/// loading is required so steps on purged or anonymised rows still see original column values
/// (such as blob keys for outbox messages), and composite-key batches over 100 rows are pre-sorted
/// in PostgreSQL via <c>unnest</c> under each column's actual catalog collation.
/// </summary>
internal sealed class RetentionStepBatchExecutor
{
    private const int CompositePkChunkSize = 100;

    private static readonly MethodInfo _loadEntitiesKeyedTypedMethod =
        typeof(RetentionStepBatchExecutor).GetMethod(
            nameof(LoadEntitiesKeyedTypedAsync),
            BindingFlags.Static | BindingFlags.NonPublic
        )!;

    private static readonly MethodInfo _createKeyListBoxMethod =
        typeof(RetentionStepBatchExecutor).GetMethod(
            nameof(CreateKeyListBox),
            BindingFlags.Static | BindingFlags.NonPublic
        )!;

    private static readonly MethodInfo _createKeyValueBoxMethod =
        typeof(RetentionStepBatchExecutor).GetMethod(
            nameof(CreateKeyValueBox),
            BindingFlags.Static | BindingFlags.NonPublic
        )!;

    private static readonly MethodInfo _efPropertyMethod = typeof(EF).GetMethod(
        nameof(EF.Property),
        BindingFlags.Static | BindingFlags.Public
    )!;

    private static readonly MethodInfo _enumerableContainsMethod = typeof(Enumerable)
        .GetMethods(BindingFlags.Static | BindingFlags.Public)
        .Single(m => m.Name == nameof(Enumerable.Contains) && m.GetParameters().Length == 2);

    private static readonly MethodInfo _queryableOrderByMethod = typeof(Queryable)
        .GetMethods(BindingFlags.Static | BindingFlags.Public)
        .Single(m => m.Name == nameof(Queryable.OrderBy) && m.GetParameters().Length == 2);

    private static readonly MethodInfo _queryableThenByMethod = typeof(Queryable)
        .GetMethods(BindingFlags.Static | BindingFlags.Public)
        .Single(m => m.Name == nameof(Queryable.ThenBy) && m.GetParameters().Length == 2);

    private static readonly ConcurrentDictionary<
        Type,
        Func<
            DbContext,
            PostgresUnitOfWork,
            IReadOnlyList<(string RecordKey, object[] PkValues)>,
            CancellationToken,
            Task<IReadOnlyList<LoadedRetentionEntity>>
        >
    > _typedLoaderCache = new();

    private readonly Dictionary<Type, IReadOnlyList<IRetentionStepExecutor>> _executorsByEntityType;

    public RetentionStepBatchExecutor(IEnumerable<IRetentionStepExecutor> executors)
    {
        ArgumentNullException.ThrowIfNull(executors);

        var grouped = new Dictionary<Type, List<IRetentionStepExecutor>>();
        foreach (var executor in executors)
        {
            ArgumentNullException.ThrowIfNull(executor);
            if (!grouped.TryGetValue(executor.EntityType, out var list))
            {
                list = [];
                grouped[executor.EntityType] = list;
            }

            list.Add(executor);
        }

        _executorsByEntityType = grouped.ToDictionary(
            kvp => kvp.Key,
            kvp => (IReadOnlyList<IRetentionStepExecutor>)kvp.Value
        );
    }

    public bool HasSteps(Type entityType)
    {
        ArgumentNullException.ThrowIfNull(entityType);
        return _executorsByEntityType.TryGetValue(entityType, out var list) && list.Count > 0;
    }

    public async Task<IReadOnlyList<LoadedRetentionEntity>> LoadEntitiesKeyedAsync(
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        Type queryEntityType,
        IReadOnlyList<(string RecordKey, object[] PkValues)> retiringRows,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(unitOfWork);
        ArgumentNullException.ThrowIfNull(queryEntityType);
        ArgumentNullException.ThrowIfNull(retiringRows);

        if (retiringRows.Count == 0)
        {
            return [];
        }

        var loader = _typedLoaderCache.GetOrAdd(queryEntityType, static type =>
        {
            var closedMethod = _loadEntitiesKeyedTypedMethod.MakeGenericMethod(type);
            return closedMethod.CreateDelegate<
                Func<
                    DbContext,
                    PostgresUnitOfWork,
                    IReadOnlyList<(string RecordKey, object[] PkValues)>,
                    CancellationToken,
                    Task<IReadOnlyList<LoadedRetentionEntity>>
                >
            >();
        });

        await using var _ = await DbContextTransactionEnlistment
            .EnlistAsync(
                dbContext,
                unitOfWork,
                disableAutoTransactionForRawCallerTx: false,
                cancellationToken
            )
            .ConfigureAwait(false);

        return await loader(dbContext, unitOfWork, retiringRows, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task ExecuteStepsAsync(
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        Type entityType,
        IReadOnlyList<object> entities,
        RetirementStepContext stepContext,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(unitOfWork);
        ArgumentNullException.ThrowIfNull(entityType);
        ArgumentNullException.ThrowIfNull(entities);
        ArgumentNullException.ThrowIfNull(stepContext);

        if (
            entities.Count == 0
            || !_executorsByEntityType.TryGetValue(entityType, out var steps)
            || steps.Count == 0
        )
        {
            return;
        }

        await using var _ = await DbContextTransactionEnlistment
            .EnlistAsync(
                dbContext,
                unitOfWork,
                disableAutoTransactionForRawCallerTx: true,
                cancellationToken
            )
            .ConfigureAwait(false);

        foreach (var entity in entities)
        {
            foreach (var step in steps)
            {
                await step.ExecuteAsync(entity, stepContext, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
    }

    private static async Task<
        IReadOnlyList<LoadedRetentionEntity>
    > LoadEntitiesKeyedTypedAsync<TQueryEntity>(
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        IReadOnlyList<(string RecordKey, object[] PkValues)> retiringRows,
        CancellationToken cancellationToken
    )
        where TQueryEntity : class
    {
        var efEntityType = dbContext.Model.FindEntityType(typeof(TQueryEntity))
            ?? throw new InvalidOperationException(
                $"Entity type '{typeof(TQueryEntity).FullName}' is not mapped in DbContext '{dbContext.GetType().FullName}'."
            );

        var primaryKey = efEntityType.FindPrimaryKey()
            ?? throw new InvalidOperationException(
                $"Entity type '{typeof(TQueryEntity).FullName}' does not have a primary key."
            );

        var pkProperties = primaryKey.Properties;
        var deduplicatedRows = new List<object[]>(retiringRows.Count);
        var recordKeyByPk = new Dictionary<PkTupleKey, string>(retiringRows.Count);

        foreach (var (recordKey, rawRow) in retiringRows)
        {
            ArgumentNullException.ThrowIfNull(rawRow);
            if (rawRow.Length != pkProperties.Count)
            {
                throw new ArgumentException(
                    $"Expected {pkProperties.Count} primary key values for '{typeof(TQueryEntity).FullName}', but received {rawRow.Length}.",
                    nameof(retiringRows)
                );
            }

            var converted = new object[pkProperties.Count];
            for (var i = 0; i < pkProperties.Count; i++)
            {
                converted[i] = ConvertPkValue(pkProperties[i], rawRow[i]);
            }

            if (recordKeyByPk.TryAdd(new PkTupleKey(converted), recordKey))
            {
                deduplicatedRows.Add(converted);
            }
        }

        IQueryable<TQueryEntity> baseQuery = dbContext
            .Set<TQueryEntity>()
            .AsNoTracking()
            .IgnoreQueryFilters();

        var hasShadowPk = false;
        for (var i = 0; i < pkProperties.Count; i++)
        {
            if (pkProperties[i].IsShadowProperty())
            {
                hasShadowPk = true;
                break;
            }
        }

        IClrPropertyGetter[]? getters = null;
        if (!hasShadowPk)
        {
            getters = new IClrPropertyGetter[pkProperties.Count];
            for (var i = 0; i < pkProperties.Count; i++)
            {
                getters[i] = pkProperties[i].GetGetter();
            }
        }

        var result = new List<LoadedRetentionEntity>(deduplicatedRows.Count);

        if (pkProperties.Count == 1)
        {
            var predicate = BuildSinglePkPredicate<TQueryEntity>(pkProperties[0], deduplicatedRows);
            var query = ApplyPkOrdering(baseQuery.Where(predicate), pkProperties);
            await ExecuteChunkQueryAsync(
                    query,
                    pkProperties,
                    hasShadowPk,
                    getters,
                    recordKeyByPk,
                    result,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return result;
        }

        if (deduplicatedRows.Count > CompositePkChunkSize)
        {
            deduplicatedRows = await SortCompositePkRowsInPostgresAsync(
                    unitOfWork,
                    efEntityType,
                    pkProperties,
                    deduplicatedRows,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        for (var offset = 0; offset < deduplicatedRows.Count; offset += CompositePkChunkSize)
        {
            var count = Math.Min(CompositePkChunkSize, deduplicatedRows.Count - offset);
            var predicate = BuildCompositePkChunkPredicate<TQueryEntity>(
                pkProperties,
                deduplicatedRows,
                offset,
                count
            );
            var query = ApplyPkOrdering(baseQuery.Where(predicate), pkProperties);
            await ExecuteChunkQueryAsync(
                    query,
                    pkProperties,
                    hasShadowPk,
                    getters,
                    recordKeyByPk,
                    result,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        return result;
    }

    private static async Task ExecuteChunkQueryAsync<TQueryEntity>(
        IQueryable<TQueryEntity> query,
        IReadOnlyList<IProperty> pkProperties,
        bool hasShadowPk,
        IClrPropertyGetter[]? getters,
        Dictionary<PkTupleKey, string> recordKeyByPk,
        List<LoadedRetentionEntity> result,
        CancellationToken cancellationToken
    )
        where TQueryEntity : class
    {
        if (hasShadowPk)
        {
            var projected = await ProjectWithPkValuesAsync(query, pkProperties, cancellationToken)
                .ConfigureAwait(false);
            foreach (var row in projected)
            {
                if (
                    TryBuildLoadedKey(row.KeyValues, out var key)
                    && recordKeyByPk.TryGetValue(key, out var recordKey)
                )
                {
                    result.Add(new LoadedRetentionEntity(recordKey, row.Entity));
                }
            }

            return;
        }

        var loaded = await query.ToListAsync(cancellationToken).ConfigureAwait(false);
        foreach (var entity in loaded)
        {
            var values = new object?[pkProperties.Count];
            for (var i = 0; i < getters!.Length; i++)
            {
                values[i] = getters[i].GetClrValue(entity);
            }

            if (
                TryBuildLoadedKey(values, out var key)
                && recordKeyByPk.TryGetValue(key, out var recordKey)
            )
            {
                result.Add(new LoadedRetentionEntity(recordKey, entity));
            }
        }
    }

    private static Task<List<ProjectedEntity<TQueryEntity>>> ProjectWithPkValuesAsync<TQueryEntity>(
        IQueryable<TQueryEntity> query,
        IReadOnlyList<IProperty> pkProperties,
        CancellationToken cancellationToken
    )
        where TQueryEntity : class
    {
        var entityParam = Expression.Parameter(typeof(TQueryEntity), "e");
        var pkExprs = new Expression[pkProperties.Count];
        for (var i = 0; i < pkProperties.Count; i++)
        {
            var efProp = BuildEfPropertyCall(entityParam, pkProperties[i]);
            pkExprs[i] = Expression.Convert(efProp, typeof(object));
        }

        var arrayExpr = Expression.NewArrayInit(typeof(object), pkExprs);
        var ctor = typeof(ProjectedEntity<TQueryEntity>).GetConstructor([
            typeof(TQueryEntity),
            typeof(object?[]),
        ])!;
        var body = Expression.New(ctor, entityParam, arrayExpr);
        var selector = Expression.Lambda<Func<TQueryEntity, ProjectedEntity<TQueryEntity>>>(
            body,
            entityParam
        );

        return query.Select(selector).ToListAsync(cancellationToken);
    }

    private static bool TryBuildLoadedKey(object?[] values, out PkTupleKey key)
    {
        var nonNullValues = new object[values.Length];
        for (var i = 0; i < values.Length; i++)
        {
            if (values[i] is not { } value)
            {
                key = default;
                return false;
            }

            nonNullValues[i] = value;
        }

        key = new PkTupleKey(nonNullValues);
        return true;
    }

    private static Expression<Func<TQueryEntity, bool>> BuildSinglePkPredicate<TQueryEntity>(
        IProperty pkProperty,
        List<object[]> pkRows
    )
    {
        var entityParam = Expression.Parameter(typeof(TQueryEntity), "e");
        var keyType = pkProperty.ClrType;
        var box = _createKeyListBoxMethod.MakeGenericMethod(keyType).Invoke(null, [pkRows])!;
        var valuesExpr = Expression.Field(
            Expression.Constant(box),
            nameof(KeyListBox<object>.Values)
        );
        var efPropertyCall = BuildEfPropertyCall(entityParam, pkProperty);
        var containsMethod = _enumerableContainsMethod.MakeGenericMethod(keyType);
        var containsCall = Expression.Call(containsMethod, valuesExpr, efPropertyCall);

        return Expression.Lambda<Func<TQueryEntity, bool>>(containsCall, entityParam);
    }

    private static Expression<
        Func<TQueryEntity, bool>
    > BuildCompositePkChunkPredicate<TQueryEntity>(
        IReadOnlyList<IProperty> pkProperties,
        List<object[]> pkRows,
        int offset,
        int count
    )
    {
        var entityParam = Expression.Parameter(typeof(TQueryEntity), "e");
        var efPropertyCalls = new MethodCallExpression[pkProperties.Count];
        var boxFactories = new MethodInfo[pkProperties.Count];
        for (var colIndex = 0; colIndex < pkProperties.Count; colIndex++)
        {
            efPropertyCalls[colIndex] = BuildEfPropertyCall(entityParam, pkProperties[colIndex]);
            boxFactories[colIndex] = _createKeyValueBoxMethod.MakeGenericMethod(
                pkProperties[colIndex].ClrType
            );
        }

        var tuplePredicates = new Expression[count];
        for (var rowIndex = 0; rowIndex < count; rowIndex++)
        {
            var convertedRow = pkRows[offset + rowIndex];
            Expression? tupleExpr = null;
            for (var colIndex = 0; colIndex < pkProperties.Count; colIndex++)
            {
                var box = boxFactories[colIndex].Invoke(null, [convertedRow[colIndex]])!;
                var valueExpr = Expression.Field(
                    Expression.Constant(box),
                    nameof(KeyValueBox<object>.Value)
                );
                var eq = Expression.Equal(efPropertyCalls[colIndex], valueExpr);
                tupleExpr = tupleExpr is null ? eq : Expression.AndAlso(tupleExpr, eq);
            }

            tuplePredicates[rowIndex] = tupleExpr!;
        }

        var body = CombineOrElseBalanced(tuplePredicates, 0, count);
        return Expression.Lambda<Func<TQueryEntity, bool>>(body, entityParam);
    }

    private static Expression CombineOrElseBalanced(Expression[] expressions, int start, int length)
    {
        if (length == 1)
        {
            return expressions[start];
        }

        var mid = length / 2;
        var left = CombineOrElseBalanced(expressions, start, mid);
        var right = CombineOrElseBalanced(expressions, start + mid, length - mid);
        return Expression.OrElse(left, right);
    }

    private static async Task<List<object[]>> SortCompositePkRowsInPostgresAsync(
        PostgresUnitOfWork unitOfWork,
        IEntityType efEntityType,
        IReadOnlyList<IProperty> pkProperties,
        List<object[]> rows,
        CancellationToken cancellationToken
    )
    {
        if (rows.Count <= 1)
        {
            return rows;
        }

        var tableName = efEntityType.GetTableName();
        var schemaName = efEntityType.GetSchema();
        var storeObject = tableName is not null
            ? StoreObjectIdentifier.Table(tableName, schemaName)
            : (StoreObjectIdentifier?)null;

        var pkColumns = new ColumnMetadata[pkProperties.Count];
        var columnNames = new string[pkProperties.Count];
        for (var i = 0; i < pkProperties.Count; i++)
        {
            var prop = pkProperties[i];
            var colName = storeObject is { } so
                ? prop.GetColumnName(so) ?? prop.GetColumnName()
                : prop.GetColumnName();
            var storeType = storeObject is { } so2
                ? prop.GetColumnType(so2) ?? prop.GetColumnType()
                : prop.GetColumnType();
            var converter = prop.FindTypeMapping()?.Converter ?? prop.GetValueConverter();
            columnNames[i] = colName;
            pkColumns[i] = new ColumnMetadata(colName, prop.ClrType, storeType, converter);
        }

        var collationsByColumn = tableName is not null
            ? await LoadColumnCollationsAsync(
                    unitOfWork,
                    schemaName,
                    tableName,
                    columnNames,
                    cancellationToken
                )
                .ConfigureAwait(false)
            : new Dictionary<string, string>(StringComparer.Ordinal);

        await using var cmd = new NpgsqlCommand
        {
            Connection = unitOfWork.Connection,
            Transaction = unitOfWork.Transaction,
        };

        var unnestArgs = new string[pkProperties.Count];
        var colAliases = new string[pkProperties.Count + 1];
        var orderByTerms = new string[pkProperties.Count + 1];

        for (var colIndex = 0; colIndex < pkProperties.Count; colIndex++)
        {
            var paramName = $"c{colIndex}";
            var (parameter, sqlExpr) = CreateTypedArrayParameter(
                pkColumns[colIndex],
                paramName,
                rows,
                colIndex
            );
            cmd.Parameters.Add(parameter);
            unnestArgs[colIndex] = sqlExpr;
            colAliases[colIndex] = $"k{colIndex}";
            orderByTerms[colIndex] = collationsByColumn.TryGetValue(
                columnNames[colIndex],
                out var qualifiedCollation
            )
                ? $"u.k{colIndex} COLLATE {qualifiedCollation}"
                : $"u.k{colIndex}";
        }

        colAliases[pkProperties.Count] = "ord";
        orderByTerms[pkProperties.Count] = "u.ord";

        cmd.CommandText =
            $"SELECT (u.ord - 1)::int FROM unnest({string.Join(", ", unnestArgs)}) WITH ORDINALITY AS u({string.Join(", ", colAliases)}) ORDER BY {string.Join(", ", orderByTerms)}";

        var sorted = new List<object[]>(rows.Count);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            sorted.Add(rows[reader.GetInt32(0)]);
        }

        return sorted;
    }

    private static (NpgsqlParameter Parameter, string SqlExpression) CreateTypedArrayParameter(
        ColumnMetadata column,
        string parameterName,
        List<object[]> rows,
        int colIndex
    )
    {
        var firstProbe = PostgresParameterBinder.CreateTypedParameter(
            column,
            parameterName,
            rows[0][colIndex]
        );
        var firstValue = firstProbe.Value!;
        var elementType = firstValue.GetType();
        var values = Array.CreateInstance(elementType, rows.Count);
        values.SetValue(firstValue, 0);

        for (var rowIndex = 1; rowIndex < rows.Count; rowIndex++)
        {
            var probe = PostgresParameterBinder.CreateTypedParameter(
                column,
                parameterName,
                rows[rowIndex][colIndex]
            );
            values.SetValue(probe.Value!, rowIndex);
        }

        if (elementType == typeof(string))
        {
            var sqlCast = firstProbe.NpgsqlDbType switch
            {
                NpgsqlDbType.Citext => "::citext[]",
                NpgsqlDbType.Char => "::bpchar[]",
                NpgsqlDbType.Jsonb => "::jsonb[]",
                NpgsqlDbType.Json => "::json[]",
                _ => string.Empty,
            };
            var textArrayParam = new NpgsqlParameter(
                parameterName,
                NpgsqlDbType.Array | NpgsqlDbType.Text
            )
            {
                Value = values,
            };
            return (textArrayParam, $"@{parameterName}{sqlCast}");
        }

        var arrayParam =
            firstProbe.NpgsqlDbType != NpgsqlDbType.Unknown
                ? new NpgsqlParameter(parameterName, NpgsqlDbType.Array | firstProbe.NpgsqlDbType)
                {
                    Value = values,
                }
                : new NpgsqlParameter(parameterName, values);
        return (arrayParam, $"@{parameterName}");
    }

    private static async Task<Dictionary<string, string>> LoadColumnCollationsAsync(
        PostgresUnitOfWork unitOfWork,
        string? schemaName,
        string tableName,
        string[] columnNames,
        CancellationToken cancellationToken
    )
    {
        const string sql = """
            SELECT a.attname, n.nspname, c.collname
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
            JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace
            WHERE a.attrelid = CASE
                    WHEN @schema IS NULL THEN to_regclass(quote_ident(@table))
                    ELSE to_regclass(quote_ident(@schema) || '.' || quote_ident(@table))
                END
              AND a.attname = ANY(@columns)
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attcollation <> 0;
            """;

        await using var cmd = new NpgsqlCommand(sql, unitOfWork.Connection, unitOfWork.Transaction);
        cmd.Parameters.Add(
            new NpgsqlParameter("schema", NpgsqlDbType.Text)
            {
                Value = (object?)schemaName ?? DBNull.Value,
            }
        );
        cmd.Parameters.Add(new NpgsqlParameter("table", NpgsqlDbType.Text) { Value = tableName });
        cmd.Parameters.Add(
            new NpgsqlParameter("columns", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = columnNames,
            }
        );

        var collations = new Dictionary<string, string>(StringComparer.Ordinal);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken)
            .ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var colName = reader.GetString(0);
            var collSchema = reader.GetString(1);
            var collName = reader.GetString(2);
            if (
                string.Equals(collSchema, "pg_catalog", StringComparison.Ordinal)
                && string.Equals(collName, "default", StringComparison.Ordinal)
            )
            {
                continue;
            }

            collations[colName] =
                $"{CohortHoldGuardSql.QuoteIdentifier(collSchema)}.{CohortHoldGuardSql.QuoteIdentifier(collName)}";
        }

        return collations;
    }

    private static KeyListBox<T> CreateKeyListBox<T>(List<object[]> pkRows)
    {
        var values = new List<T>(pkRows.Count);
        for (var i = 0; i < pkRows.Count; i++)
        {
            values.Add((T)pkRows[i][0]);
        }

        return new KeyListBox<T>(values);
    }

    private static KeyValueBox<T> CreateKeyValueBox<T>(object value) => new((T)value);

    private static IQueryable<TQueryEntity> ApplyPkOrdering<TQueryEntity>(
        IQueryable<TQueryEntity> query,
        IReadOnlyList<IProperty> pkProperties
    )
    {
        var entityParam = Expression.Parameter(typeof(TQueryEntity), "e");
        IOrderedQueryable<TQueryEntity>? ordered = null;

        for (var i = 0; i < pkProperties.Count; i++)
        {
            var pkProperty = pkProperties[i];
            var efPropertyCall = BuildEfPropertyCall(entityParam, pkProperty);
            var keySelector = Expression.Lambda(efPropertyCall, entityParam);

            if (ordered is null)
            {
                var orderBy = _queryableOrderByMethod.MakeGenericMethod(
                    typeof(TQueryEntity),
                    pkProperty.ClrType
                );
                ordered =
                    (IOrderedQueryable<TQueryEntity>)orderBy.Invoke(null, [query, keySelector])!;
            }
            else
            {
                var thenBy = _queryableThenByMethod.MakeGenericMethod(
                    typeof(TQueryEntity),
                    pkProperty.ClrType
                );
                ordered =
                    (IOrderedQueryable<TQueryEntity>)thenBy.Invoke(null, [ordered, keySelector])!;
            }
        }

        return ordered ?? query;
    }

    private static MethodCallExpression BuildEfPropertyCall(
        ParameterExpression entityParam,
        IProperty property
    )
    {
        var closedEfProperty = _efPropertyMethod.MakeGenericMethod(property.ClrType);
        return Expression.Call(closedEfProperty, entityParam, Expression.Constant(property.Name));
    }

    internal static object ConvertPkValue(IProperty property, object rawValue)
    {
        ArgumentNullException.ThrowIfNull(property);
        ArgumentNullException.ThrowIfNull(rawValue);

        var entityType = property.DeclaringType as IEntityType;
        var tableName = entityType?.GetTableName();
        var storeObject = tableName is not null
            ? StoreObjectIdentifier.Table(tableName, entityType!.GetSchema())
            : (StoreObjectIdentifier?)null;
        var storeType = storeObject is { } so
            ? property.GetColumnType(so) ?? property.GetColumnType()
            : property.GetColumnType();
        var converter = property.FindTypeMapping()?.Converter ?? property.GetValueConverter();

        return PostgresParameterBinder.ConvertProviderValueToModel(
            property.ClrType,
            storeType,
            converter,
            rawValue
        )
            ?? throw new InvalidOperationException(
                $"ValueConverter for primary key property '{property.Name}' returned null."
            );
    }

    private sealed class KeyListBox<T>(List<T> values)
    {
        public readonly List<T> Values = values;
    }

    private sealed class KeyValueBox<T>(T value)
    {
        public readonly T Value = value;
    }

    private sealed record ProjectedEntity<TQueryEntity>(TQueryEntity Entity, object?[] KeyValues);

    private readonly struct PkTupleKey(object[] values) : IEquatable<PkTupleKey>
    {
        private readonly object[] _values = values;

        public bool Equals(PkTupleKey other) =>
            StructuralComparisons.StructuralEqualityComparer.Equals(_values, other._values);

        public override bool Equals(object? obj) => obj is PkTupleKey other && Equals(other);

        public override int GetHashCode() =>
            StructuralComparisons.StructuralEqualityComparer.GetHashCode(_values);
    }
}
