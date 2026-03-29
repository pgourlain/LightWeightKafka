using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using SqlBus.Core.Models;

namespace SqlBus.Core.Abstractions
{
    public interface IMessageProducer<TKey, TValue> : IDisposable
    {
        Task ProduceAsync(Message<TKey, TValue> message, CancellationToken cancellationToken = default);
        Task ProduceBatchAsync(IReadOnlyCollection<Message<TKey, TValue>> messages, CancellationToken cancellationToken = default);
    }
}
