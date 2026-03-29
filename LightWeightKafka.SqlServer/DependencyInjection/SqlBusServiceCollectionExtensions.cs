using System;
using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using SqlBus.Core.Abstractions;
using SqlBus.Core.Models;

namespace SqlBus.SqlServer.DependencyInjection
{
    public static class SqlBusServiceCollectionExtensions
    {
        /// <summary>
        /// Registers SqlBus services. Call <see cref="SqlBusInitializer.EnsureSchemaAsync"/> once before this.
        /// </summary>
        public static IServiceCollection AddLightWeightKafkaSql(
            this IServiceCollection services,
            Action<SqlBusOptions> configure)
        {
            var options = new SqlBusOptions();
            configure(options);

            services.AddSingleton(options);
            services.AddSingleton<TopicRegistry>();
            services.AddSingleton<IConsumerBuilder, SqlConsumerBuilder>();

            services.AddSingleton<IProducerBuilder, SqlProducerBuilder>();

            if (options.Ttl.Enabled)
                services.AddHostedService<LightWeightKafkaTtlService>();

            return services;
        }
    }
}
