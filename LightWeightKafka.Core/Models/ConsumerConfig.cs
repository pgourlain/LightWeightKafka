using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.Core.Models
{
    public class ConsumerConfig : ClientConfig
    {
        /// <summary>
        /// consumergroup id. Consumers with the same group id will share the messages of the topics they subscribe to. Consumers with different group ids will receive all messages of the topics they subscribe to.
        /// </summary>
        public string GroupId { get; set; } = string.Empty;
    }
}
