using System;

namespace SqlBus.Core.Models
{
    public sealed class TtlOptions
    {
        public bool Enabled { get; set; } = true;
        public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);
        public TimeSpan MaxAge { get; set; } = TimeSpan.FromDays(7);
        public int BatchSize { get; set; } = 1_000;
    }
}
