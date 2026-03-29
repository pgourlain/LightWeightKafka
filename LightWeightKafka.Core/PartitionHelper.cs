using System.Text;

namespace SqlBus.Core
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

            uint hash = Murmur2_32(key);
            return (int)(hash % (uint)partitionCount);
        }

        /// <summary>
        /// Returns the partition index in [0, partitionCount) for the given key.
        /// If key is null, uses round-robin (roundRobinCounter % partitionCount).
        /// </summary>
        public static int Resolve(string? key, int partitionCount, int roundRobinCounter = 0)
            => Resolve(key != null ? Encoding.Unicode.GetBytes(key) : null, partitionCount, roundRobinCounter);

        /// <summary>
        /// Murmur2 32-bit hash over a raw byte array.
        /// Seed = 0. Constants: m = 0x5bd1e995, r = 24.
        /// </summary>
        internal static uint Murmur2_32(byte[] data)
        {
            const uint m = 0x5bd1e995u;
            const int r = 24;

            uint h = (uint)data.Length; // seed=0, so h = seed ^ len = len

            int i = 0;
            // Process 4 bytes at a time
            while (i + 3 < data.Length)
            {
                uint k = (uint)data[i]
                       | ((uint)data[i + 1] << 8)
                       | ((uint)data[i + 2] << 16)
                       | ((uint)data[i + 3] << 24);

                k *= m;
                k ^= k >> r;
                k *= m;

                h *= m;
                h ^= k;

                i += 4;
            }

            // Handle remaining bytes
            switch (data.Length - i)
            {
                case 3:
                    h ^= (uint)data[i + 2] << 16;
                    goto case 2;
                case 2:
                    h ^= (uint)data[i + 1] << 8;
                    goto case 1;
                case 1:
                    h ^= data[i];
                    h *= m;
                    break;
            }

            // Final mix
            h ^= h >> 13;
            h *= m;
            h ^= h >> 15;

            return h;
        }

        /// <summary>
        /// Murmur2 32-bit hash over the UTF-16LE byte representation of the string.
        /// Seed = 0. Constants: m = 0x5bd1e995, r = 24.
        /// </summary>
        internal static uint Murmur2_32(string value)
            => Murmur2_32(Encoding.Unicode.GetBytes(value));
    }
}
