using System;
using System.Threading;
using System.Threading.Tasks;
using SqlBus.Core.Models;

namespace SqlBus.Core.Abstractions
{
    public interface IMessageConsumer : IAsyncDisposable
    {
        void Subscribe(string topicName);
        void UnSubscribe(string topicName);
    }

    public interface IMessageConsumer<TKey,TValue> : IMessageConsumer
    {
        /// <summary>
        /// Returns the next available message from any subscribed topic/partition,
        /// or null if no messages are currently available. Caller should loop and back off on null.
        /// </summary>
        Task<ConsumeResult<TKey, TValue>?> ConsumeAsync(CancellationToken cancellationToken = default);
        Task<ConsumeResult<TKey, TValue>?> ConsumeAsync(int timeoutMs, CancellationToken cancellationToken = default);

        /// <summary>
        /// Advances the committed offset for a partition. Only moves forward.
        /// </summary>
        Task CommitAsync(string topicName, int partitionId, long offset,
            CancellationToken cancellationToken = default);

        Task CommitAsync(ConsumeResult<TKey, TValue> cr, CancellationToken cancellationToken = default);        
    }
}
