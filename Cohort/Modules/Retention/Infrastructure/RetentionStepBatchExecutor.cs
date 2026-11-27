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

internal sealed class RetentionStepBatchExecutor
{
    private static readonly MethodInfo _loadEntitiesTypedMethod =
        typeof(RetentionStepBatchExecutor).GetMethod(
            nameof(LoadEntitiesTypedAsync),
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
        Func<DbContext, IReadOnlyList<object[]>, CancellationToken, Task<IReadOnlyList<object>>>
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

        var loader = _typedLoaderCache.GetOrAdd(queryEntityType, static type =>
        {
            var closedMethod = _loadEntitiesTypedMethod.MakeGenericMethod(type);
            return closedMethod.CreateDelegate<
                Func<
                    DbContext,
                    IReadOnlyList<object[]>,
                    CancellationToken,
                    Task<IReadOnlyList<object>>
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
            return await loader(dbContext, retiringPkRows, cancellationToken).ConfigureAwait(false);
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
        if (enlisted)
        {
            await dbContext
                .Database.UseTransactionAsync(unitOfWork.Transaction, cancellationToken)
                .ConfigureAwait(false);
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
            if (enlisted)
            {
                await dbContext
                    .Database.UseTransactionAsync(null, CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }
    }

    private static async Task<IReadOnlyList<object>> LoadEntitiesTypedAsync<TQueryEntity>(
        DbContext dbContext,
        IReadOnlyList<object[]> retiringPkRows,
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
        var convertedRows = new List<object[]>(retiringPkRows.Count);
        foreach (var rawRow in retiringPkRows)
        {
            if (rawRow.Length != pkProperties.Count)
            {
                throw new ArgumentException(
                    $"Expected {pkProperties.Count} primary key values for '{typeof(TQueryEntity).FullName}', but received {rawRow.Length}.",
                    nameof(retiringPkRows)
                );
            }

            var converted = new object[pkProperties.Count];
            for (var i = 0; i < pkProperties.Count; i++)
            {
                converted[i] = ConvertPkValue(pkProperties[i], rawRow[i]);
            }

            convertedRows.Add(converted);
        }

        IQueryable<TQueryEntity> query = dbContext
            .Set<TQueryEntity>()
            .AsNoTracking()
            .IgnoreQueryFilters();

        var predicate = BuildPkPredicate<TQueryEntity>(pkProperties, convertedRows);
        query = query.Where(predicate);
        query = ApplyPkOrdering(query, pkProperties);

        var loaded = await query.ToListAsync(cancellationToken).ConfigureAwait(false);
        var result = new object[loaded.Count];
        for (var i = 0; i < loaded.Count; i++)
        {
            result[i] = loaded[i];
        }

        return result;
    }

    private static Expression<Func<TQueryEntity, bool>> BuildPkPredicate<TQueryEntity>(
        IReadOnlyList<IProperty> pkProperties,
        List<object[]> pkRows
    )
    {
        var entityParam = Expression.Parameter(typeof(TQueryEntity), "e");

        if (pkProperties.Count == 1)
        {
            var pkProperty = pkProperties[0];
            var keyType = pkProperty.ClrType;
            var listType = typeof(List<>).MakeGenericType(keyType);
            var keyList = (IList)Activator.CreateInstance(listType, pkRows.Count)!;
            for (var i = 0; i < pkRows.Count; i++)
            {
                keyList.Add(pkRows[i][0]);
            }

            var efPropertyCall = BuildEfPropertyCall(entityParam, pkProperty);
            var containsMethod = _enumerableContainsMethod.MakeGenericMethod(keyType);
            var containsCall = Expression.Call(
                containsMethod,
                Expression.Constant(keyList, typeof(IEnumerable<>).MakeGenericType(keyType)),
                efPropertyCall
            );

            return Expression.Lambda<Func<TQueryEntity, bool>>(containsCall, entityParam);
        }

        Expression? combined = null;
        for (var rowIndex = 0; rowIndex < pkRows.Count; rowIndex++)
        {
            Expression? rowMatch = null;
            for (var colIndex = 0; colIndex < pkProperties.Count; colIndex++)
            {
                var pkProperty = pkProperties[colIndex];
                var efPropertyCall = BuildEfPropertyCall(entityParam, pkProperty);
                var valueExpr = Expression.Constant(pkRows[rowIndex][colIndex], pkProperty.ClrType);
                var eq = BuildEqualityExpression(efPropertyCall, valueExpr, pkProperty.ClrType);
                rowMatch = rowMatch is null ? eq : Expression.AndAlso(rowMatch, eq);
            }

            combined = combined is null ? rowMatch! : Expression.OrElse(combined, rowMatch!);
        }

        return Expression.Lambda<Func<TQueryEntity, bool>>(combined!, entityParam);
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

    private static Expression BuildEqualityExpression(
        Expression left,
        Expression right,
        Type clrType
    )
    {
        try
        {
            return Expression.Equal(left, right);
        }
        catch (InvalidOperationException)
        {
            var equalsMethod = clrType.GetMethod(nameof(object.Equals), [clrType])
                ?? typeof(object).GetMethod(nameof(object.Equals), [typeof(object)])!;
            var arg =
                equalsMethod.GetParameters()[0].ParameterType == clrType
                    ? right
                    : Expression.Convert(right, typeof(object));
            return Expression.Call(left, equalsMethod, arg);
        }
    }

    private static object ConvertPkValue(IProperty property, object rawValue)
    {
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
            var coercedProviderValue = Convert.ChangeType(
                rawValue,
                targetProviderType,
                CultureInfo.InvariantCulture
            );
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

        return Convert.ChangeType(rawValue, underlyingType, CultureInfo.InvariantCulture);
    }
}
