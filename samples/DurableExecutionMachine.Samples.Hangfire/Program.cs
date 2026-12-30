using Hangfire;
using Hangfire.Storage.SQLite;
using HangfireFlows;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

// stop the sample at any time, also by killing it, and start it again: the orders run on from the last step that was saved.
// in rare cases a kill loses an order, as this storage does not change a job's state and put it in the queue in one transaction
var database = args.FirstOrDefault() ?? Path.Combine(AppContext.BaseDirectory, "orders.db");

var builder = Host.CreateApplicationBuilder(args);

// Hangfire's own logging is noisy for a demo like this. with the dot, as "Hangfire" would also match this sample's namespace, HangfireFlows
builder.Logging.AddFilter("Hangfire.", LogLevel.Warning);
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);

builder.Services.AddSingleton<OrderServices>();
builder.Services.AddHangfire(hangfire => hangfire.UseSQLiteStorage(database, new SQLiteStorageOptions
{
    QueuePollInterval = TimeSpan.FromSeconds(1),
    // how long after a crash the job is run again. short for the demo, as a run that takes longer is taken for crashed
    InvisibilityTimeout = TimeSpan.FromSeconds(5),
    // a crash can leave the job locked. the lock must be gone before the job is run again, or several workers get the job while they wait for it
    DistributedLockLifetime = TimeSpan.FromSeconds(1)
}));
// how often Hangfire looks for flows whose wait is over
builder.Services.AddHangfireServer(server => server.SchedulePollingInterval = TimeSpan.FromSeconds(1));

using var host = builder.Build();
var jobs = host.Services.GetRequiredService<IBackgroundJobClient>();
var monitor = host.Services.GetRequiredService<JobStorage>().GetMonitoringApi();
var log = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Demo");
// cancelled by ctrl+c
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;

bool IsAnyOrderUnfinished() => monitor.GetStatistics() is not { Enqueued: 0, Processing: 0, Scheduled: 0 };

if (IsAnyOrderUnfinished())
    log.LogInformation("=== running on with the orders of the previous run ===");
else
{
    log.LogInformation("=== order-1 is paid and shipped. order-2 is paid, but never shipped, so it is refunded and cancelled ===");
    jobs.Enqueue<OrderFlow>(flow => flow.Execute(new StartOrder("order-1", "Coffee grinder"), null!));
    jobs.Enqueue<OrderFlow>(flow => flow.Execute(new StartOrder("order-2", "Kettle"), null!));
}

await host.StartAsync();
while (IsAnyOrderUnfinished() && !stopping.IsCancellationRequested)
    await Task.Delay(500);

await host.StopAsync();
