using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.Core.Models;
using SqlBus.Core.Abstractions;
using SqlBus.Core.Models;
using SqlBus.SqlServer;
using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.SqlServer
{
    internal class SqlProducerBuilder : IProducerBuilder
    {
        private readonly SqlBusOptions options;
        private readonly TopicRegistry topicRegistry;

        public SqlProducerBuilder(SqlBusOptions options, TopicRegistry topicRegistry)
        {
            this.options = options;
            this.topicRegistry = topicRegistry;
        }

        public IMessageProducer<TKey, TValue> CreateProducer<TKey, TValue>(ProducerConfig producerConfig)
        {
            return new SqlMessageProducer<TKey, TValue>(options, topicRegistry);
        }
    }
}
