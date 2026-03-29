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
    internal class SqlConsumerBuilder : IConsumerBuilder
    {
        private readonly SqlBusOptions options;
        private readonly TopicRegistry topicRegistry;

        public SqlConsumerBuilder(SqlBusOptions options, TopicRegistry topicRegistry)
        {
            this.options = options;
            this.topicRegistry = topicRegistry;
        }

        public IMessageConsumer<TKey, TValue> CreateConsumer<TKey, TValue>(ConsumerConfig consumerConfig)
        {
            return new SqlMessageConsumer<TKey, TValue>(options, topicRegistry, consumerConfig.GroupId);
        }
    }
}
