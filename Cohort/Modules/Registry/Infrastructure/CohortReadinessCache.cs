using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Microsoft.EntityFrameworkCore.Metadata;

namespace Cohort.Modules.Registry.Infrastructure;

internal readonly record struct ReadinessCacheKey(
    IModel Model,
    string DataSource,
    string Database,
    string CohortSchema,
    CohortOptions Options
);

/// <summary>
/// Process-wide singleton cache of validated <see cref="IRetentionRegistry"/> instances keyed by
/// EF Core model, Cohort options, and database identity so worker ticks and web request scopes do
/// not repeat catalog queries on every call. Bypassed for partitioned tables and uncommitted
/// caller transactions to keep trigger auto-installation safe.
/// </summary>
internal sealed class CohortReadinessCache
{
    private readonly ConcurrentDictionary<ReadinessCacheKey, IRetentionRegistry> _entries = new();

    internal bool TryGet(
        ReadinessCacheKey key,
        [NotNullWhen(true)] out IRetentionRegistry? registry
    ) => _entries.TryGetValue(key, out registry);

    internal void Set(ReadinessCacheKey key, IRetentionRegistry registry) =>
        _entries[key] = registry;
}
