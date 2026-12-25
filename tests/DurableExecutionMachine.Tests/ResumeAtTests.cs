using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class ResumeAtTests
{
    [TestMethod]
    public async Task ResumeAt_IsNull_WhenOnlyAMessageCanWakeTheMachine()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: (_, _, ctx) => ctx.Message<string>()
        ).New();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.IsNull(stm.Serialize().ResumeAt);
        stm.Dispose();
    }

    [TestMethod]
    public async Task ResumeAt_IsTheTimeout_WhenTheMachineWaitsForADelay()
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

        var resumeAt = stm.Serialize().ResumeAt;

        Assert.IsNotNull(resumeAt);
        Assert.IsTrue(resumeAt.Value >= before.AddHours(1) && resumeAt.Value <= DateTime.UtcNow.AddHours(1));
        stm.Dispose();
    }

    [TestMethod]
    public async Task ResumeAt_IsNow_WhenASuspendedSubflowIsReady()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: (_, _, ctx) => ctx.Message<string>()
        ).New();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        // the waiting subflow receives the message, so it is ready, but held by the suspension
        stm.DeliverMessage("hello");
        var resumeAt = stm.Serialize().ResumeAt;

        Assert.IsNotNull(resumeAt);
        Assert.IsTrue(resumeAt.Value <= DateTime.UtcNow);
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status, "the ready subflow is held by the suspension");
        stm.Dispose();
    }

    [TestMethod]
    public async Task ResumeAt_IsNow_UntilTheFlowIsWaiting()
    {
        var releaseCapture = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.Capture(async () =>
                {
                    await releaseCapture.Task;
                    return 42;
                });
                return await ctx.Message<string>();
            }
        ).New();
        stm.Start(new object(), "param");
        Assert.IsTrue(stm.Serialize().ResumeAt <= DateTime.UtcNow, "the flow is in its capture");

        releaseCapture.SetResult();
        var requested = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsTrue(requested.IsSyncRequested);
        Assert.IsTrue(stm.StartSync().ResumeAt <= DateTime.UtcNow, "the flow waits for the sync, and runs on from its snapshot");

        stm.CompleteSync();
        await stm.Quiescence().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsNull(stm.Serialize().ResumeAt, "only a message can wake the flow");
    }
}
