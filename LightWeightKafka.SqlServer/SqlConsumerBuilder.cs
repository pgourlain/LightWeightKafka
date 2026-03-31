using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.Core.Models;
using Microsoft.Extensions.Logging;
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
        private readonly ILogger<IMessageConsumer> logger;

        public SqlConsumerBuilder(SqlBusOptions options, TopicRegistry topicRegistry, ILogger<IMessageConsumer> logger)
        {
            this.options = options;
            this.topicRegistry = topicRegistry;
            this.logger = logger;
        }

        public IMessageConsumer<TKey, TValue> CreateConsumer<TKey, TValue>(ConsumerConfig consumerConfig)
        {
            return new SqlMessageConsumer<TKey, TValue>(options, topicRegistry, consumerConfig.GroupId, logger);
        }
    }
}
