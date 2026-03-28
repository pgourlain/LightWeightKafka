using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using SqlBus.Core.Models;

namespace SqlBus.Core.Abstractions
{
    public interface IMessageProducer
    {
        Task ProduceAsync(Message message, CancellationToken cancellationToken = default);
        Task ProduceBatchAsync(IEnumerable<Message> messages, CancellationToken cancellationToken = default);
    }
}
