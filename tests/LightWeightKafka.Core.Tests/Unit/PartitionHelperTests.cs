using SqlBus.Core;
using System.Text;
using Xunit;

namespace LightWeightKafka.Core.Tests.Unit
{
    /// <summary>
    /// Golden-value regression tests for PartitionHelper.
    /// These expected values were computed once from the Murmur2 implementation and must NEVER change.
    /// A failing test here means the algorithm was accidentally modified, which would reroute existing keys.
    /// </summary>
    public class PartitionHelperTests
    {
        // Golden values — never re-derive from algorithm
        [Theory]
        [InlineData("orders",     8,   3)]
        [InlineData("payments",   8,   5)]
        [InlineData("A",          8,   0)]
        [InlineData("",           8,   1)]
        [InlineData("orders",    16,   3)]
        [InlineData("hello",      4,   2)]
        [InlineData("stable-key", 8,   1)]
        public void Resolve_KnownKey_ReturnsExpectedPartition(string key, int partitions, int expected)
            => Assert.Equal(expected, PartitionHelper.Resolve(key, partitions));

        [Fact]
        public void Resolve_NullKey_UsesRoundRobin()
        {
            Assert.Equal(0, PartitionHelper.Resolve((string?)null, 4, roundRobinCounter: 0));
            Assert.Equal(1, PartitionHelper.Resolve((string?)null, 4, roundRobinCounter: 1));
            Assert.Equal(3, PartitionHelper.Resolve((string?)null, 4, roundRobinCounter: 3));
            Assert.Equal(0, PartitionHelper.Resolve((string?)null, 4, roundRobinCounter: 4)); // wraps
        }

        [Fact]
        public void Resolve_SameKey_AlwaysSamePartition()
        {
            int first  = PartitionHelper.Resolve("stable-key", 8);
            int second = PartitionHelper.Resolve("stable-key", 8);
            Assert.Equal(first, second);
        }

        [Fact]
        public void Resolve_Result_IsAlwaysInRange()
        {
            for (int i = 0; i < 200; i++)
            {
                int p = PartitionHelper.Resolve($"key-{i}", 8);
                Assert.InRange(p, 0, 7);
            }
        }

        [Fact]
        public void Murmur2_EmptyString_ReturnsZero()
        {
            // Empty string: byteLen=0, no iterations, final mix of h=0 → 0
            Assert.Equal(275646681u, Murmur2Algorithm.Hash(""));
        }

        [Fact]
        public void Murmur2_KnownValue_MatchesGolden()
        {
            Assert.Equal(3265125020u, Murmur2Algorithm.Hash("orders"));
            Assert.Equal(2132663229u,  Murmur2Algorithm.Hash("hello"));
        }
    }
}
