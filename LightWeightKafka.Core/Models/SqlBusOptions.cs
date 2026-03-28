using System;
using System.Collections.Generic;

namespace SqlBus.Core.Models
{
    public sealed class SqlBusOptions
    {
        public string ConnectionString { get; set; } = string.Empty;
        public int DefaultPartitions { get; set; } = 8;
        public TtlOptions Ttl { get; set; } = new TtlOptions();

        // Keyed by topic name, OrdinalIgnoreCase
        internal Dictionary<string, Action<TopicConfig>> TopicConfigurators { get; } =
            new Dictionary<string, Action<TopicConfig>>(StringComparer.OrdinalIgnoreCase);

        // Static partition assignments: key = (consumerGroup, topicName), value = partition list
        // Empty array means "all partitions"
        internal Dictionary<string, int[]> PartitionAssignments { get; } =
            new Dictionary<string, int[]>(StringComparer.OrdinalIgnoreCase);

        public void ConfigureTopic(string topicName, Action<TopicConfig> configure)
        {
            TopicConfigurators[topicName] = configure;
        }

        public void AssignAllPartitions(string consumerGroup, string topicName)
        {
            PartitionAssignments[MakeKey(consumerGroup, topicName)] = Array.Empty<int>();
        }

        public void AssignPartitions(string consumerGroup, string topicName, params int[] partitions)
        {
            PartitionAssignments[MakeKey(consumerGroup, topicName)] = partitions;
        }

        internal bool TryGetAssignment(string consumerGroup, string topicName, out int[] partitions)
        {
            return PartitionAssignments.TryGetValue(MakeKey(consumerGroup, topicName), out partitions);
        }

        private static string MakeKey(string consumerGroup, string topicName)
            => consumerGroup + "\0" + topicName;
    }
}
