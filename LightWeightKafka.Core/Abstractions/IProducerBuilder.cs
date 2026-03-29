using LightWeightKafka.Core.Models;
using SqlBus.Core.Abstractions;
using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.Core.Abstractions
{
    public interface IProducerBuilder
    {
        IMessageProducer<TKey,TValue> CreateProducer<TKey, TValue>(ProducerConfig producerConfig);
    }
}
