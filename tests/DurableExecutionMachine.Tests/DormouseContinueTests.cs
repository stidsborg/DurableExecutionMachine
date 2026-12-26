using Dormouse;
using DurableExecutionMachine.Flows;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.Persistence.Sagas;
using Wolverine.Tracking;
using Wolverine.Util;

namespace DurableExecutionMachine.Tests;

// the Continue a Dormouse flow sends to itself, in an application with two flow types
[TestClass]
public class DormouseContinueTests
{
    [TestMethod]
    public async Task Continue_ReachesOnlyTheFlowTypeThatSentIt()
    {
        using var host = await StartHost();
        await host.SendMessageAndWaitAsync(new Invoices.Start("1"));

        var session = await host.SendMessageAndWaitAsync(new Orders.Start("1"));

        // throws if there is not exactly one
        var sent = session.Executed.SingleEnvelope<Continue<Orders.Start>>();
        Assert.IsNull(sent.ScheduledTime, "it is sent at once: a scheduled message waits for the next poll of a durable queue");
        Assert.AreEqual(0, session.Executed.MessagesOf<Continue<Invoices.Start>>().Count());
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
        await host.SendMessageAndWaitAsync(new Continue<Orders.Start>("1"));

        Assert.IsNull(host.Services.GetRequiredService<InMemorySagaPersistor>().Load<OrdersFlow>("1"));
    }

    [TestMethod]
    public async Task Continue_HasItsOwnName_WhenTheStartMessagesHaveTheSameTypeName()
    {
        using var host = await StartHost();

        Assert.AreEqual($"dormouse-continue.{typeof(Orders.Start).ToMessageTypeName()}", typeof(Continue<Orders.Start>).ToMessageTypeName());
        Assert.AreNotEqual(typeof(Continue<Orders.Start>).ToMessageTypeName(), typeof(Continue<Invoices.Start>).ToMessageTypeName());
    }

    private static async Task<IHost> StartHost()
    {
        WolverineMessageNaming.InsertFirst<ContinueNaming>();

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

// the start messages have the same type name on purpose
public static class Orders
{
    public record Start([property: SagaIdentity] string Id);
}

public static class Invoices
{
    public record Start([property: SagaIdentity] string Id);
}

// the capture waits for a sync, which ends the turn, so the flow needs a Continue to complete
public class OrdersFlow : Flow<Orders.Start>
{
    protected override async Task Run(Orders.Start message, Context ctx) => await ctx.Capture(() => 1);
}

public class InvoicesFlow : Flow<Invoices.Start>
{
    protected override async Task Run(Invoices.Start message, Context ctx) => await ctx.Message<string>();
}
