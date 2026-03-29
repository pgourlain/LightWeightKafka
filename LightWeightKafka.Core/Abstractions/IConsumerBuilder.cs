using LightWeightKafka.Core.Models;
using SqlBus.Core.Abstractions;
using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.Core.Abstractions
{
    public interface IConsumerBuilder
    {
        IMessageConsumer<TKey, TValue> CreateConsumer<TKey, TValue>(ConsumerConfig consumerConfig);
    }
}
