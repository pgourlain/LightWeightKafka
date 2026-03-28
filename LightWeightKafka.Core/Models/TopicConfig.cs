using System;

namespace SqlBus.Core.Models
{
    public sealed class TopicConfig
    {
        public string TopicName { get; set; } = string.Empty;
        public int PartitionCount { get; set; } = 8;
        /// <summary>Fractional days. Null means use global TtlOptions.MaxAge.</summary>
        public double? RetentionDays { get; set; }
        public DateTime CreatedAt { get; set; }
    }
}
