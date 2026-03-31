using LightWeightKafka.Core.Abstractions;
using LightWeightKafka.Core.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

internal class ProducerService : BackgroundService
{
    private readonly IProducerBuilder producerBuilder;
    private readonly IConfiguration configuration;

    public ProducerService(IProducerBuilder producerBuilder, IConfiguration configuration)
    {
        this.producerBuilder = producerBuilder;
        this.configuration = configuration;
    }
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ProducerConfig config = new ProducerConfig
        {
            BootstrapServers = configuration["KaffaCluster:BootstrapServers"]!,
            // Optional configuration properties can be set here
        };

        using var producer = producerBuilder.CreateProducer<string, string>(config);
        while (!stoppingToken.IsCancellationRequested)
        {
            var time = DateTime.Now.ToString("HHmmss");
            // Simulate producing messages
            await producer.ProduceAsync(new SqlBus.Core.Models.Message<string, string> {
                Key = Guid.NewGuid().ToString(),
                TopicName = "orders",
                Value = $"coucou_{time}"
            });
            await Task.Delay(5000);
        }

    }
}