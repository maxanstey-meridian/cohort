using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Cohort.Domain;
using Cohort.Hosting;
using Microsoft.EntityFrameworkCore.Metadata;

namespace Cohort.Modules.Registry.Infrastructure;

internal readonly record struct InventoryCacheKey(IModel Model, CohortOptions Options);

/// <summary>
/// Process-wide singleton cache of validated <see cref="RetentionInventorySnapshot" /> instances
/// keyed by compiled EF Core model and Cohort options.
/// </summary>
internal sealed class CohortInventoryCache
{
    private readonly ConcurrentDictionary<InventoryCacheKey, RetentionInventorySnapshot> _entries =
        new();

    internal bool TryGet(
        InventoryCacheKey key,
        [NotNullWhen(true)] out RetentionInventorySnapshot? snapshot
    ) => _entries.TryGetValue(key, out snapshot);

    internal void Set(InventoryCacheKey key, RetentionInventorySnapshot snapshot) =>
        _entries[key] = snapshot;
}
