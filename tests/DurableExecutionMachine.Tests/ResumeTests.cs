using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class ResumeTests
{
    [TestMethod]
    public async Task Resume_IsNotScheduled_WhenOnlyAMessageCanWakeTheMachine()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: (_, _, ctx) => ctx.Message<string>()
        ).New();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.IsInstanceOfType<Resume.NotScheduled>(stm.Serialize().Resume.Value);
        stm.Dispose();
    }

    [TestMethod]
    public async Task Resume_IsAtTheTimeout_WhenTheMachineWaitsForADelay()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.Delay(TimeSpan.FromHours(1));
                return "done";
            }
        ).New();
        var before = DateTime.UtcNow;
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        var resumeAt = Assert.IsInstanceOfType<Resume.At>(stm.Serialize().Resume.Value);

        Assert.IsTrue(resumeAt.Timeout >= before.AddHours(1) && resumeAt.Timeout <= DateTime.UtcNow.AddHours(1));
        stm.Dispose();
    }

    [TestMethod]
    public async Task Resume_IsImmediately_WhenASuspendedSubflowIsReady()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: (_, _, ctx) => ctx.Message<string>()
        ).New();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        // the waiting subflow receives the message, so it is ready, but held by the suspension
        _ = stm.DeliverMessage("hello");

        Assert.IsInstanceOfType<Resume.Immediately>(stm.Serialize().Resume.Value);
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status, "the ready subflow is held by the suspension");
        stm.Dispose();
    }

    [TestMethod]
    public async Task Resume_IsImmediately_WhenASubflowWaitsForTheSync_AndAnotherForADelay()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.WhenAll<string>([
                    async () =>
                    {
                        await ctx.Delay(TimeSpan.FromHours(1));
                        return "delayed";
                    },
                    () => ctx.Capture(() => "captured")
                ]);
                return "done";
            }
        ).New();
        stm.Start(new object(), "param");
        var (_, syncRequested) = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsTrue(syncRequested);

        Assert.IsInstanceOfType<Resume.Immediately>(stm.StartSync().Resume.Value, "the syncing subflow, not the delay, tells the host to resume immediately");
        stm.Dispose();
    }

    [TestMethod]
    public void Resume_IsImmediately_WhenASubflowIsExecuting()
    {
        var work = new TaskCompletionSource<string>();
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: (_, _, ctx) => ctx.Capture(() => work.Task)
        ).New();
        stm.Start(new object(), "param");

        Assert.IsInstanceOfType<Resume.Immediately>(stm.Serialize().Resume.Value);
        stm.Dispose();
    }

    [TestMethod]
    public async Task Resume_IsNotScheduled_WhenTheFlowHasCompleted()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: (_, _, _) => Task.FromResult("done")
        ).New();
        stm.Start(new object(), "param");
        await stm.Quiescence().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.IsInstanceOfType<Resume.NotScheduled>(stm.Serialize().Resume.Value);
        stm.Dispose();
    }
}
