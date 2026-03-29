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
    }
}
