using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.Core.Models;
using SqlBus.Core.Abstractions;
using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.SqlServer
{
    internal class SqlProducerBuilder : IProducerBuilder
    {
        public SqlProducerBuilder()
        {
        }

        public IMessageProducer<TKey, TValue> CreateProducer<TKey, TValue>(ProducerConfig producerConfig)
        {
            throw new NotImplementedException();
        }
    }
}
