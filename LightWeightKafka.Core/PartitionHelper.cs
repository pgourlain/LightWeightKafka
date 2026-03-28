namespace SqlBus.Core
{
    /// <summary>
    /// Resolves the target partition for a message key using Murmur2.
    /// WARNING: This algorithm must never change. Changing it would silently reroute
    /// existing keys to different partitions, breaking ordering for in-flight messages.
    /// </summary>
    public static class PartitionHelper
    {
        /// <summary>
        /// Returns the partition index in [0, partitionCount) for the given key.
        /// If key is null, uses round-robin (roundRobinCounter % partitionCount).
        /// </summary>
        public static int Resolve(string? key, int partitionCount, int roundRobinCounter = 0)
        {
            if (key == null)
                return roundRobinCounter % partitionCount;

            uint hash = Murmur2_32(key);
            return (int)(hash % (uint)partitionCount);
        }

        /// <summary>
        /// Murmur2 32-bit hash over the UTF-16LE byte representation of the string.
        /// Seed = 0. Constants: m = 0x5bd1e995, r = 24.
        /// </summary>
        internal static uint Murmur2_32(string value)
        {
            const uint m = 0x5bd1e995u;
            const int r = 24;

            // Length in bytes (UTF-16LE: 2 bytes per char)
            int byteLen = value.Length * 2;
            uint h = (uint)byteLen; // seed=0, so h = seed ^ len = len

            int i = 0;
            // Process 4 bytes (2 chars) at a time
            while (i + 1 < value.Length)
            {
                // Read 4 bytes little-endian from two UTF-16LE chars
                char c0 = value[i];
                char c1 = value[i + 1];
                uint k = (uint)(c0 & 0xFF)
                       | ((uint)((c0 >> 8) & 0xFF) << 8)
                       | ((uint)(c1 & 0xFF) << 16)
                       | ((uint)((c1 >> 8) & 0xFF) << 24);

                k *= m;
                k ^= k >> r;
                k *= m;

                h *= m;
                h ^= k;

                i += 2;
            }

            // Handle remaining char (2 bytes)
            if (i < value.Length)
            {
                char c = value[i];
                h ^= (uint)((c >> 8) & 0xFF) << 8;
                h ^= (uint)(c & 0xFF);
                h *= m;
            }

            // Final mix
            h ^= h >> 13;
            h *= m;
            h ^= h >> 15;

            return h;
        }
    }
}
