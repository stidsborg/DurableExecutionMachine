using Dormouse;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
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

    private static bool IsDurable(IHost host, Envelope envelope)
        => host.Services.GetRequiredService<IWolverineRuntime>().Endpoints.GetOrBuildSendingAgent(envelope.Destination!).IsDurable;
}

public record StartOtherSaga([property: SagaIdentity] string Id);

public class OtherSaga : Saga
{
    public string? Id { get; set; }

    public void Start(StartOtherSaga message) => Id = message.Id;
}
