using Dormouse;
using Dormouse.Messages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.Persistence.Sagas;
using Wolverine.Tracking;

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.SetMinimumLevel(LogLevel.Information);
// Wolverine's own logging is noisy for a demo like this
builder.Logging.AddFilter("Wolverine", LogLevel.Warning);
builder.Logging.AddFilter("Microsoft.Hosting", LogLevel.Warning);

// no persistence is configured, so Wolverine falls back to in-memory saga storage.
// swapping in Marten or EF Core makes the flows durable, as the saga and the messages in the queues are all there is to store
builder.Services.AddWolverine(opts =>
{
    // a queue is in memory by default, also with Marten or EF Core. a crash would then lose the messages the flows send, also to themselves
    opts.Policies.UseDurableLocalQueues();
    opts.ApplicationAssembly = typeof(OrderFlow).Assembly;
    // one message at a time, as the in-memory saga storage does not detect that two turns of the same flow overlap:
    // a reply handled at the same time as a Continue would be lost
    opts.PublishAllMessages().ToLocalQueue("orders").Sequential();
});

using var host = builder.Build();
await host.StartAsync();

var sagas = host.Services.GetRequiredService<InMemorySagaPersistor>();
var log = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Demo");

async Task Send(object message)
{
    log.LogInformation("Sending {Message}", message);
    try
    {
        await host.SendMessageAndWaitAsync(message);
    }
    catch (Exception e)
    {
        var inner = e.InnerException ?? e;
        log.LogError("!!! {Message} failed: {Type}: {Error}", message.GetType().Name, inner.GetType().Name, inner.Message);
    }
}

void ShowState(string id)
{
    var flow = sagas.Load<OrderFlow>(id);
    log.LogInformation("--> state of {Id}: {State}", id,
        flow is null ? "(none - completed or never started)" : $"{flow.State?.Length ?? 0} bytes");
}

log.LogInformation("=== order-1: paid and shipped ===");
await Send(new StartOrder("order-1", "Coffee grinder"));
ShowState("order-1");

log.LogInformation("=== order-2: paid, but never shipped, so it is refunded and cancelled ===");
await Send(new StartOrder("order-2", "Kettle"));
ShowState("order-2");

// the flow waits 5 seconds for the shipment. the Continues scheduled for order-1 are dropped as its saga is gone
log.LogInformation("Waiting for order-2 to time out...");
await Task.Delay(TimeSpan.FromSeconds(7));
ShowState("order-2");

await host.StopAsync();
