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
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ProducerConfig config = new ProducerConfig
        {
            BootstrapServers = configuration["KaffaCluster:BootstrapServers"]!,
            // Optional configuration properties can be set here
        };

        using var producer = producerBuilder.CreateProducer<byte[], byte[]>(config);

        while (!stoppingToken.IsCancellationRequested)
        {
            // Simulate producing messages
        }

        return Task.CompletedTask;
    }
}