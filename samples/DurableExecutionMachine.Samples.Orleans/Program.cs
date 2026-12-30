using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrleansFlows;

var builder = Host.CreateApplicationBuilder(args);

// Orleans' own logging is noisy for a demo like this. with the dot, as "Orleans" would also match this sample's namespace, OrleansFlows
builder.Logging.AddFilter("Orleans.", LogLevel.Warning);
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);
builder.Logging.AddFilter("Polly", LogLevel.Warning);

builder.Services.AddSingleton<OrderServices>();
// everything is kept in memory. swapping in persistent grain storage and reminders makes the flows durable
builder.UseOrleans(silo => silo
    .UseLocalhostClustering()
    .AddMemoryGrainStorageAsDefault()
    .UseInMemoryReminderService());

using var host = builder.Build();
await host.StartAsync();

var grains = host.Services.GetRequiredService<IGrainFactory>();
var log = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Demo");

log.LogInformation("=== order-1: paid and shipped ===");
var order1 = grains.GetGrain<IOrderFlow>("order-1");
await order1.Start(new StartOrder("Coffee grinder"));
log.LogInformation("The warehouse reports that order-1 is shipped");
await order1.Deliver(new OrderShipped("TRACK-123"));

log.LogInformation("=== order-2: paid, but never shipped, so it is refunded and cancelled ===");
await grains.GetGrain<IOrderFlow>("order-2").Start(new StartOrder("Kettle"));
log.LogInformation("Waiting for order-2 to time out...");
await Task.Delay(TimeSpan.FromSeconds(7));

await host.StopAsync();
