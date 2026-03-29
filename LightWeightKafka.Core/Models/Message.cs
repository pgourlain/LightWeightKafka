namespace SqlBus.Core.Models
{
    public sealed class Message<TKey, TValue>
    {
        public string TopicName { get; set; } = string.Empty;
        public TKey? Key { get; set; }
        public TValue Value { get; set; } = default!;
    }
}
