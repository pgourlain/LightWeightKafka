using Microsoft.Extensions.Hosting;

internal class ConsumerService : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (stoppingToken.IsCancellationRequested)
        {
            // Simulate consuming messages
            await Task.Delay(1000, stoppingToken);
        }
    }
}