using Dormouse;
using DurableExecutionMachine.Flows;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.Attributes;
using Wolverine.Persistence.Sagas;
using Wolverine.Runtime;
using Wolverine.Tracking;

namespace DurableExecutionMachine.Tests;

// an application with flows and a saga that has nothing to do with them
[TestClass]
public class DormouseUseFlowsTests
{
    [TestMethod]
    public async Task UseFlows_HandlesTheMessagesOfAFlow_OnOneDurableQueue()
    {
        using var host = await DormouseContinueTests.StartHost();

        var session = await host.SendMessageAndWaitAsync(new Orders.Start("1"));

        var start = session.Executed.SingleEnvelope<Orders.Start>();
        var next = session.Executed.SingleEnvelope<Continue<Orders.Start>>();
        Assert.AreEqual(start.Destination, next.Destination);
        Assert.AreEqual("1", start.GroupId, "the messages of a queue are handled one at a time per group");
        Assert.AreEqual("1", next.GroupId);
        Assert.IsTrue(IsDurable(host, start));
    }

    [TestMethod]
    public async Task UseFlows_DoesNotAffectOtherSagas()
    {
        using var host = await DormouseContinueTests.StartHost();

        var session = await host.SendMessageAndWaitAsync(new StartOtherSaga("1"));

        var start = session.Executed.SingleEnvelope<StartOtherSaga>();
        Assert.IsNull(start.GroupId);
        Assert.IsFalse(IsDurable(host, start));
    }

    [TestMethod]
    public async Task Publish_HandlesTheMessageOnADurableQueue_AlsoWhenItsOwnQueueIsInMemory()
    {
        using var host = await DormouseContinueTests.StartHost();

        var byFlow = await host.SendMessageAndWaitAsync(new StartNotifying("1"));
        var byOther = await host.SendMessageAndWaitAsync(new Notify("1"));

        // throws if it is not handled exactly once
        Assert.IsTrue(IsDurable(host, byFlow.Executed.SingleEnvelope<Notify>()));
        Assert.IsFalse(IsDurable(host, byOther.Executed.SingleEnvelope<Notify>()), "the queue of the message itself is not changed");
    }

    [TestMethod]
    [DataRow("tied", "Make it durable with UseDurableInbox()")]
    [DataRow("delayed", "decides itself how it is sent")]
    public async Task Publish_Fails_WhenTheMessageWouldNotBeStored(string kind, string expected)
    {
        using var host = await DormouseContinueTests.StartHost();

        var exception = await Assert.ThrowsAsync<Exception>(() => host.SendMessageAndWaitAsync(new StartPublishing("1", kind)));

        StringAssert.Contains(exception.ToString(), expected);
    }

    private static bool IsDurable(IHost host, Envelope envelope)
        => host.Services.GetRequiredService<IWolverineRuntime>().Endpoints.GetOrBuildSendingAgent(envelope.Destination!).IsDurable;
}

public record StartOtherSaga([property: SagaIdentity] string Id);

public class OtherSaga : Saga
{
    public string? Id { get; set; }

    public void Start(StartOtherSaga message) => Id = message.Id;
}

public record StartNotifying([property: SagaIdentity] string Id);

public record Notify(string Id);

public class NotifyingFlow : Flow<StartNotifying>
{
    protected override async Task Run(StartNotifying message, Context ctx) => await Publish(ctx, new Notify(message.Id));
}

public static class NotifyHandler
{
    public static void Handle(Notify message) { }
}

public record StartPublishing([property: SagaIdentity] string Id, string Kind);

public record Tied(string Id);

public record Delayed(string Id) : TimeoutMessage(TimeSpan.FromMinutes(1));

public class PublishingFlow : Flow<StartPublishing>
{
    protected override Task Run(StartPublishing message, Context ctx)
        => message.Kind == "tied" ? Publish(ctx, new Tied(message.Id)) : Publish(ctx, new Delayed(message.Id));
}

// two handlers, as Wolverine only ties them to their queues when a message has several
[StickyHandler("tied-first")]
public static class FirstTiedHandler
{
    public static void Handle(Tied message) { }
}

[StickyHandler("tied-second")]
public static class SecondTiedHandler
{
    public static void Handle(Tied message) { }
}

public static class DelayedHandler
{
    public static void Handle(Delayed message) { }
}
