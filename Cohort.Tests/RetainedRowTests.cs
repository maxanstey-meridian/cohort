using Cohort.Domain;
using FluentAssertions;
using Xunit;

namespace Cohort.Tests;

public sealed class RetainedRowTests
{
    private static readonly Guid _entityId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid _tenantId = Guid.Parse("22222222-2222-2222-2222-222222222222");

    [Fact]
    public void ForKey_WithByteArrayKeyValues_UsesValueEqualityAndDefensiveCopy()
    {
        byte[] firstBytes = [0x01, 0x02, 0xAB, 0xFF];
        byte[] secondBytes = [0x01, 0x02, 0xAB, 0xFF];
        byte[] differentBytes = [0x01, 0x02, 0xAB, 0xFE];

        var first = RetainedRow.ForKey(_entityId, _tenantId, firstBytes, "suffix");
        var second = RetainedRow.ForKey(_entityId, _tenantId, secondBytes, "suffix");
        var different = RetainedRow.ForKey(_entityId, _tenantId, differentBytes, "suffix");

        // Mutating the caller's byte[] after ForKey must not affect the stored key or equality.
        firstBytes[0] = 0x99;

        first.Should().Be(second);
        first.GetHashCode().Should().Be(second.GetHashCode());
        first.Should().NotBe(different);
    }
}
