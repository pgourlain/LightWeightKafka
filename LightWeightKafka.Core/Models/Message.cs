namespace SqlBus.Core.Models
{
    public sealed class Message
    {
        public string TopicName { get; set; } = string.Empty;
        public string? Key { get; set; }
        public string Value { get; set; } = string.Empty;
    }
}
