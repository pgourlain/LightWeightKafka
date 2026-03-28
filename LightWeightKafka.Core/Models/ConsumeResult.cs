namespace SqlBus.Core.Models
{
    public sealed class ConsumeResult<T>
    {
        public string TopicName { get; set; } = string.Empty;
        public int PartitionId { get; set; }
        public long Offset { get; set; }
        public string? Key { get; set; }
        public T Value { get; set; } = default!;
    }
}
