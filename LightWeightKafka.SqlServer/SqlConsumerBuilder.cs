using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.Core.Models;
using SqlBus.Core.Abstractions;
using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.SqlServer
{
    internal class SqlConsumerBuilder : IConsumerBuilder
    {
        public IMessageConsumer CreateConsumer(ConsumerConfig consumerConfig)
        {
            throw new NotImplementedException();
        }
    }
}
