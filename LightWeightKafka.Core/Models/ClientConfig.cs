using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.Core.Models
{
    public class ClientConfig
    {
        /// <summary>
        /// Gets or sets the connectionstring to the "Kafka cluster" ;-) SqlServer database.
        /// </summary>
        public string BootstrapServers { get; set; } = string.Empty;
    }
}
