using System.Collections.Generic;
using System.Linq;
using SqlBus.Core.Abstractions;
using SqlBus.Core.Models;

namespace SqlBus.SqlServer
{
    internal sealed class StaticPartitionAssigner : IPartitionAssigner
    {
        private readonly SqlBusOptions _options;

        public StaticPartitionAssigner(SqlBusOptions options)
        {
            _options = options;
        }

        public IReadOnlyList<int> GetAssignedPartitions(string consumerGroup, string topicName, int totalPartitions)
        {
            if (_options.TryGetAssignment(consumerGroup, topicName, out var assigned))
            {
                // Empty array means AssignAllPartitions was called
                if (assigned.Length == 0)
                    return Enumerable.Range(0, totalPartitions).ToArray();
                return assigned;
            }
            // No explicit assignment → all partitions
            return Enumerable.Range(0, totalPartitions).ToArray();
        }
    }
}
