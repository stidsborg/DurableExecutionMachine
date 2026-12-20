using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class SubflowReadyTests
{
    private static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(5);

    [TestMethod]
    public async Task SubflowReady_CompletesWhenAMessageWakesAQuiescentMachine()
    {
        using var stm = Start(ctx => ctx.Message<string>());
        await stm.Quiescence().WaitAsync(MaxWait);

        var ready = stm.SubflowReady();
        Assert.IsFalse(ready.IsCompleted, "the only subflow is waiting");

        _ = stm.DeliverMessage("hello");
        await ready.WaitAsync(MaxWait);
    }

    [TestMethod]
    public async Task SubflowReady_IsNotCompletedByAMessageNoSubflowWaitsFor()
    {
        using var stm = Start(ctx => ctx.Message<string>());
        await stm.Quiescence().WaitAsync(MaxWait);

        var ready = stm.SubflowReady();
        _ = stm.DeliverMessage(42);

        Assert.IsFalse(ready.IsCompleted, "the delivery marks subflows ready before it returns, and none waits for an int");
    }

    [TestMethod]
    public async Task SubflowReady_CompletesWhenAMessageWakesASuspendedMachine_WhichContinuesOnceResumed()
    {
        using var stm = Start(ctx => ctx.Message<string>());
        await stm.Suspend().WaitAsync(MaxWait);

        var ready = stm.SubflowReady();
        Assert.IsFalse(ready.IsCompleted, "the only subflow is waiting");

        _ = stm.DeliverMessage("hello");
        await ready.WaitAsync(MaxWait);
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status, "the ready subflow is held by the suspension");

        stm.ResumeAfterSuspend();
        Assert.AreEqual(StateMachineStatus.Completed, await TestHost.RunUntilQuiescent(stm).WaitAsync(MaxWait));
    }

    [TestMethod]
    public async Task SubflowReady_CompletesWhenATimeoutWakesASuspendedMachine()
    {
        using var stm = Start(async ctx =>
        {
            await ctx.Delay(TimeSpan.FromMilliseconds(200));
            return "done";
        });
        await stm.Suspend().WaitAsync(MaxWait);

        await stm.SubflowReady().WaitAsync(MaxWait);

        stm.ResumeAfterSuspend();
        Assert.AreEqual(StateMachineStatus.Completed, await TestHost.RunUntilQuiescent(stm).WaitAsync(MaxWait));
    }

    [TestMethod]
    public async Task SubflowReady_CompletesAtOnce_WhenASubflowIsAlreadyReady()
    {
        using var stm = Start(ctx => ctx.Message<string>());
        await stm.Suspend().WaitAsync(MaxWait);
        _ = stm.DeliverMessage("hello");

        Assert.IsTrue(stm.SubflowReady().IsCompleted, "a subflow that became ready before the call is not missed");
    }

    [TestMethod]
    public async Task SubflowReady_CompletesAtOnce_WhenTheFlowHasCompleted()
    {
        using var stm = Start(_ => Task.FromResult("done"));
        await stm.Quiescence().WaitAsync(MaxWait);

        Assert.IsTrue(stm.SubflowReady().IsCompleted, "no subflow will become ready, so waiting for one would never end");
    }

    private static StateMachine<object, string, string> Start(Func<Flows.Context, Task<string>> flow)
    {
        var stm = new StateMachineFactory<object, string, string>(startFlow: (_, _, ctx) => flow(ctx)).New();
        stm.Start(new object(), "param");
        return stm;
    }
}
