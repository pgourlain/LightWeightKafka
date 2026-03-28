using System.Collections.Generic;

namespace SqlBus.Core.Abstractions
{
    public interface IPartitionAssigner
    {
        /// <summary>Returns the partition IDs assigned to this consumer group for the given topic.</summary>
        IReadOnlyList<int> GetAssignedPartitions(string consumerGroup, string topicName, int totalPartitions);
    }
}
