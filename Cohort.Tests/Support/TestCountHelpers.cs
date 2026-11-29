using Cohort.Domain;
using FluentAssertions;

namespace Cohort.Tests.Support;

public static class TestCountHelpers
{
    public static EntitySweepCount CountFor(RetentionSweepResult result, Type entityType) =>
        CountFor(result.Counts, entityType, "sweep");

    public static EntitySweepCount CountFor(ErasureResult result, Type entityType) =>
        CountFor(result.Counts, entityType, "erasure");

    private static EntitySweepCount CountFor(
        IReadOnlyList<EntitySweepCount> counts,
        Type entityType,
        string kind
    )
    {
        var match = counts.FirstOrDefault(count => count.EntityType == entityType);
        match.Should().NotBeNull($"the {kind} result reports counts for {entityType.Name}");
        return match!;
    }
}
