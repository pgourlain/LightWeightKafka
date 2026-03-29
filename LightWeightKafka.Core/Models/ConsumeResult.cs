namespace SqlBus.Core.Models
{
    public sealed class ConsumeResult<TKey, TValue>
    {
        public string TopicName { get; set; } = string.Empty;
        public int PartitionId { get; set; }
        public long Offset { get; set; }
        public TKey? Key { get; set; }
        public TValue? Value { get; set; }
    }
}
