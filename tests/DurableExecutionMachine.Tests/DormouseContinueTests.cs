using Dormouse;
using DurableExecutionMachine.Flows;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.Persistence.Sagas;
using Wolverine.Tracking;

namespace DurableExecutionMachine.Tests;

// the Continue a Dormouse flow sends to itself, in an application with two flow types
[TestClass]
public class DormouseContinueTests
{
    [TestMethod]
    public async Task Continue_ReachesOnlyTheFlowTypeThatSentIt()
    {
        using var host = await StartHost();
        await host.SendMessageAndWaitAsync(new StartInvoices("1"));

        var session = await host.SendMessageAndWaitAsync(new StartOrders("1"));

        // throws if there is not exactly one
        var sent = session.Executed.SingleEnvelope<Continue<StartOrders>>();
        Assert.IsNull(sent.ScheduledTime, "it is sent at once: a scheduled message waits for the next poll of a durable queue");
        Assert.AreEqual(0, session.Executed.MessagesOf<Continue<StartInvoices>>().Count());
        var sagas = host.Services.GetRequiredService<InMemorySagaPersistor>();
        Assert.IsNull(sagas.Load<OrdersFlow>("1"), "the flow has completed");
        Assert.IsNotNull(sagas.Load<InvoicesFlow>("1"), "the flow of the other type with the same id still waits");
    }

    // Wolverine's documentation asks for a NotFound method, but a TimeoutMessage does not need one
    [TestMethod]
    public async Task Continue_IsIgnored_WhenTheFlowIsGone()
    {
        using var host = await StartHost();

        // throws if the handling fails
        await host.SendMessageAndWaitAsync(new Continue<StartOrders>("1"));

        Assert.IsNull(host.Services.GetRequiredService<InMemorySagaPersistor>().Load<OrdersFlow>("1"));
    }

    private static async Task<IHost> StartHost()
    {
        var builder = Host.CreateEmptyApplicationBuilder(settings: null);
        builder.Services.AddWolverine(opts =>
        {
            opts.ApplicationAssembly = typeof(DormouseContinueTests).Assembly;
            opts.PublishAllMessages().ToLocalQueue("flows").Sequential();
        });

        var host = builder.Build();
        await host.StartAsync();
        return host;
    }
}

public record StartOrders([property: SagaIdentity] string Id);

public record StartInvoices([property: SagaIdentity] string Id);

// the capture waits for a sync, which ends the turn, so the flow needs a Continue to complete
public class OrdersFlow : Flow<StartOrders>
{
    protected override async Task Run(StartOrders message, Context ctx) => await ctx.Capture(() => 1);
}

public class InvoicesFlow : Flow<StartInvoices>
{
    protected override async Task Run(StartInvoices message, Context ctx) => await ctx.Message<string>();
}
