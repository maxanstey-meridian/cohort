using System.Collections;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;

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

internal sealed class RetentionStepBatchExecutor
{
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

    public async Task<IReadOnlyList<object>> LoadEntitiesAsync(
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        Type queryEntityType,
        IReadOnlyList<object[]> retiringPkRows,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(unitOfWork);
        ArgumentNullException.ThrowIfNull(queryEntityType);
        ArgumentNullException.ThrowIfNull(retiringPkRows);

        if (retiringPkRows.Count == 0)
        {
            return [];
        }

        var keyedRows = new (string RecordKey, object[] PkValues)[retiringPkRows.Count];
        for (var i = 0; i < retiringPkRows.Count; i++)
        {
            keyedRows[i] = (string.Empty, retiringPkRows[i]);
        }

        var loaded = await LoadEntitiesKeyedAsync(
                dbContext,
                unitOfWork,
                queryEntityType,
                keyedRows,
                cancellationToken
            )
            .ConfigureAwait(false);

        var result = new object[loaded.Count];
        for (var i = 0; i < loaded.Count; i++)
        {
            result[i] = loaded[i].Entity;
        }

        return result;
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
                    IReadOnlyList<(string RecordKey, object[] PkValues)>,
                    CancellationToken,
                    Task<IReadOnlyList<LoadedRetentionEntity>>
                >
            >();
        });

        var enlisted =
            dbContext.Database.CurrentTransaction is null && unitOfWork.Transaction is not null;
        if (enlisted)
        {
            await dbContext
                .Database.UseTransactionAsync(unitOfWork.Transaction, cancellationToken)
                .ConfigureAwait(false);
        }

        try
        {
            return await loader(dbContext, retiringRows, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (enlisted)
            {
                await dbContext
                    .Database.UseTransactionAsync(null, CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }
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

        var enlisted =
            dbContext.Database.CurrentTransaction is null && unitOfWork.Transaction is not null;
        var disableAutoTransaction =
            !enlisted
            && unitOfWork.HasCallerTransaction
            && dbContext.Database.CurrentTransaction is null
            && unitOfWork.Transaction is null;
        var previousAutoTransactionBehavior = dbContext.Database.AutoTransactionBehavior;

        if (enlisted)
        {
            await dbContext
                .Database.UseTransactionAsync(unitOfWork.Transaction, cancellationToken)
                .ConfigureAwait(false);
        }
        else if (disableAutoTransaction)
        {
            // When the caller opened a raw NpgsqlTransaction directly on the connection, EF Core's
            // default AutoTransactionBehavior.WhenNeeded tries to begin a nested transaction on
            // SaveChangesAsync and throws; disabling it lets commands run in the active transaction
            // and PostgresUnitOfWork savepoint.
            dbContext.Database.AutoTransactionBehavior = AutoTransactionBehavior.Never;
        }

        try
        {
            foreach (var entity in entities)
            {
                foreach (var step in steps)
                {
                    await step.ExecuteAsync(entity, stepContext, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
        }
        finally
        {
            if (disableAutoTransaction)
            {
                dbContext.Database.AutoTransactionBehavior = previousAutoTransactionBehavior;
            }

            if (enlisted)
            {
                await dbContext
                    .Database.UseTransactionAsync(null, CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }
    }

    private static async Task<
        IReadOnlyList<LoadedRetentionEntity>
    > LoadEntitiesKeyedTypedAsync<TQueryEntity>(
        DbContext dbContext,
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
        var convertedRows = new List<object[]>(retiringRows.Count);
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

            convertedRows.Add(converted);
            recordKeyByPk.TryAdd(new PkTupleKey(converted), recordKey);
        }

        IQueryable<TQueryEntity> query = dbContext
            .Set<TQueryEntity>()
            .AsNoTracking()
            .IgnoreQueryFilters();

        var predicate = BuildPkPredicate<TQueryEntity>(pkProperties, convertedRows);
        query = query.Where(predicate);
        query = ApplyPkOrdering(query, pkProperties);

        var hasShadowPk = false;
        for (var i = 0; i < pkProperties.Count; i++)
        {
            if (pkProperties[i].IsShadowProperty())
            {
                hasShadowPk = true;
                break;
            }
        }

        var result = new List<LoadedRetentionEntity>(retiringRows.Count);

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

            return result;
        }

        var loaded = await query.ToListAsync(cancellationToken).ConfigureAwait(false);
        var getters = new IClrPropertyGetter[pkProperties.Count];
        for (var i = 0; i < pkProperties.Count; i++)
        {
            getters[i] = pkProperties[i].GetGetter();
        }

        foreach (var entity in loaded)
        {
            var values = new object?[pkProperties.Count];
            for (var i = 0; i < getters.Length; i++)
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

        return result;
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

    private static Expression<Func<TQueryEntity, bool>> BuildPkPredicate<TQueryEntity>(
        IReadOnlyList<IProperty> pkProperties,
        List<object[]> pkRows
    )
    {
        var entityParam = Expression.Parameter(typeof(TQueryEntity), "e");
        Expression? combined = null;

        for (var colIndex = 0; colIndex < pkProperties.Count; colIndex++)
        {
            var pkProperty = pkProperties[colIndex];
            var keyType = pkProperty.ClrType;
            var box = _createKeyListBoxMethod
                .MakeGenericMethod(keyType)
                .Invoke(null, [pkRows, colIndex])!;
            var valuesExpr = Expression.Field(
                Expression.Constant(box),
                nameof(KeyListBox<object>.Values)
            );
            var efPropertyCall = BuildEfPropertyCall(entityParam, pkProperty);
            var containsMethod = _enumerableContainsMethod.MakeGenericMethod(keyType);
            var containsCall = Expression.Call(containsMethod, valuesExpr, efPropertyCall);

            combined = combined is null ? containsCall : Expression.AndAlso(combined, containsCall);
        }

        return Expression.Lambda<Func<TQueryEntity, bool>>(combined!, entityParam);
    }

    private static KeyListBox<T> CreateKeyListBox<T>(List<object[]> pkRows, int colIndex)
    {
        var seen = new HashSet<T>();
        var values = new List<T>(pkRows.Count);
        for (var i = 0; i < pkRows.Count; i++)
        {
            var value = (T)pkRows[i][colIndex];
            if (seen.Add(value))
            {
                values.Add(value);
            }
        }

        return new KeyListBox<T>(values);
    }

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

        if (property.GetValueConverter() is { } converter)
        {
            if (converter.ProviderClrType.IsInstanceOfType(rawValue))
            {
                return converter.ConvertFromProvider(rawValue)
                    ?? throw new InvalidOperationException(
                        $"ValueConverter for primary key property '{property.Name}' returned null."
                    );
            }

            if (converter.ModelClrType.IsInstanceOfType(rawValue))
            {
                return rawValue;
            }

            var targetProviderType = Nullable.GetUnderlyingType(converter.ProviderClrType)
                ?? converter.ProviderClrType;
            var coercedProviderValue = PostgresParameterBinder.TryCoerceTemporalValue(
                rawValue,
                targetProviderType,
                timeZone: null,
                out var temporalProviderValue
            )
                ? AdjustTemporalKindForProperty(temporalProviderValue, property)
                : Convert.ChangeType(rawValue, targetProviderType, CultureInfo.InvariantCulture);
            return converter.ConvertFromProvider(coercedProviderValue)
                ?? throw new InvalidOperationException(
                    $"ValueConverter for primary key property '{property.Name}' returned null."
                );
        }

        if (property.ClrType.IsInstanceOfType(rawValue))
        {
            return rawValue;
        }

        var underlyingType = Nullable.GetUnderlyingType(property.ClrType) ?? property.ClrType;
        if (underlyingType.IsEnum)
        {
            return Enum.ToObject(underlyingType, rawValue);
        }

        if (
            PostgresParameterBinder.TryCoerceTemporalValue(
                rawValue,
                underlyingType,
                timeZone: null,
                out var temporalValue
            )
        )
        {
            return AdjustTemporalKindForProperty(temporalValue, property);
        }

        return Convert.ChangeType(rawValue, underlyingType, CultureInfo.InvariantCulture);
    }

    private static object AdjustTemporalKindForProperty(object value, IProperty property)
    {
        if (
            value is DateTime dt
            && PostgresParameterBinder.IsTimestampWithoutTimeZone(property.GetColumnType())
        )
        {
            return DateTime.SpecifyKind(dt, DateTimeKind.Unspecified);
        }

        return value;
    }

    private sealed class KeyListBox<T>(List<T> values)
    {
        public readonly List<T> Values = values;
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
