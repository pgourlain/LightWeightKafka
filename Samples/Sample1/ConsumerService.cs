using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.Core.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

internal class ConsumerService : BackgroundService
{
    private readonly IConsumerBuilder consumerBuilder;
    private readonly IConfiguration configuration;
    private readonly ILogger<ConsumerService> logger;

    public ConsumerService(IConsumerBuilder consumerBuilder, IConfiguration configuration,
        ILogger<ConsumerService> logger)
    {
        this.consumerBuilder = consumerBuilder;
        this.configuration = configuration;
        this.logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ConsumerConfig config = new ConsumerConfig {
            BootstrapServers = configuration["KaffaCluster:BootstrapServers"]!,
            GroupId = "group1"
        };

        var consumer = consumerBuilder.CreateConsumer<string, string>(config);
        try
        {
            consumer.Subscribe("orders");

            while (!stoppingToken.IsCancellationRequested)
            {
                var message = await consumer.ConsumeAsync(stoppingToken);

                if (message != null)
                {
                    logger.LogInformation($"received message: {message.Value} from topic: {message.TopicName}, partition: {message.PartitionId}, offset: {message.Offset}");

                    await consumer.CommitAsync(message, stoppingToken);
                }
                else
                {
                    logger.LogInformation("received null message");
                }
                // Simulate consuming messages
                await Task.Delay(1000, stoppingToken);
            }
        }
        finally
        {
            await consumer.DisposeAsync();
        }
    }
}