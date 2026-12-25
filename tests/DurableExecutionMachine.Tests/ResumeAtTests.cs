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
    public async Task ResumeAt_IsNow_WhenASuspendedSubflowWaitsForASync()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.Capture(() => 42);
                return await ctx.Message<string>();
            }
        ).New();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        var resumeAt = stm.Serialize().ResumeAt;

        Assert.IsNotNull(resumeAt, "the capture is in the snapshot, so the flow runs on from it without being woken");
        Assert.IsTrue(resumeAt.Value <= DateTime.UtcNow);
        stm.Dispose();
    }
}
