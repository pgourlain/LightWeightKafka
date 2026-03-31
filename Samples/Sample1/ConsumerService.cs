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
        Queue<(Task, CancellationTokenSource)> tasks = new Queue<(Task, CancellationTokenSource)>();

        var cts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        tasks.Enqueue((Task.Factory.StartNew(() => RunConsumer(config, cts.Token)), cts));
        while (!stoppingToken.IsCancellationRequested)
        {
            if (Console.KeyAvailable)
            {
                var key = Console.ReadKey();
                switch (key.Key)
                {
                    case ConsoleKey.D:
                        //delete one consumer
                        if (tasks.Count > 0)
                        {
                            var (t, ccts)= tasks.Dequeue();
                            logger.LogInformation("stopping last created consumer");
                            ccts.Cancel();
                            logger.LogInformation("waiting for end of last created consumer");
                            await t;
                        }
                        logger.LogInformation($"{tasks.Count} consumer(s) left");
                        break;
                    case ConsoleKey.A:
                        //add one consumer
                        cts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                        tasks.Enqueue((Task.Factory.StartNew(() => RunConsumer(config, cts.Token)), cts));
                        logger.LogInformation($"{tasks.Count} consumer(s) running");
                        break;
                }
            }

            await Task.Delay(200);
        }
    }

    async Task RunConsumer(ConsumerConfig config, CancellationToken stoppingToken)
    {
        logger.LogInformation("Consumer starting");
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
            logger.LogInformation("Consumer terminated");
        }
    }
}