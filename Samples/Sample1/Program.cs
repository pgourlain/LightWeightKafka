
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SqlBus.SqlServer;
using SqlBus.SqlServer.DependencyInjection;


var builder = Host.CreateApplicationBuilder(args);

var cnx = builder.Configuration["KaffaCluster:BootstrapServers"]!;
await SqlBusInitializer.EnsureSchemaAsync(cnx);


builder.Services.AddLightWeightKafkaSql(options =>
{
    options.ConnectionString = cnx;
    options.DefaultPartitions = 8;           // applied to new topics with no explicit config

    //un comment to create topic
    //// Per-topic overrides — only effective on first topic creation
    //options.ConfigureTopic("orders", t =>
    //{
    //    t.PartitionCount = 16;
    //    t.RetentionDays = 30;
    //});

    // Topics not listed here inherit DefaultPartitions and Ttl.MaxAge
    // Global TTL fallback
    options.Ttl.CleanupInterval = TimeSpan.FromHours(1);
    options.Ttl.MaxAge = TimeSpan.FromDays(7);
    options.Ttl.BatchSize = 1_000;
    options.Ttl.Enabled = true;  // set false to use SQL Agent instead
});

builder.Services.AddHostedService<ProducerService>();
builder.Services.AddHostedService<ConsumerService>();

var app = builder.Build();

await app.RunAsync();

