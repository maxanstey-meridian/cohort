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
