using System.Text;

namespace LightWeightKafka.Core
{
    /// <summary>
    /// Resolves the target partition for a message key using Murmur2.
    /// WARNING: This algorithm must never change. Changing it would silently reroute
    /// existing keys to different partitions, breaking ordering for in-flight messages.
    /// </summary>
    public static class PartitionHelper
    {

        public static int Resolve(byte[]? key, int partitionCount, int roundRobinCounter = 0)
        {
            if (key == null)
                return roundRobinCounter % partitionCount;

            return Murmur2Algorithm.HashToPartition(key, partitionCount);
        }

        /// <summary>
        /// Returns the partition index in [0, partitionCount) for the given key.
        /// If key is null, uses round-robin (roundRobinCounter % partitionCount).
        /// </summary>
        public static int Resolve(string? key, int partitionCount, int roundRobinCounter = 0)
            => Resolve(key != null ? Encoding.Unicode.GetBytes(key) : null, partitionCount, roundRobinCounter);

    }
}
