using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class DelayTests
{
    [TestMethod]
    public async Task FiredTimeout_MarksTheSubflowReady_BeforeItsContinuationRuns()
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.Delay(TimeSpan.FromMilliseconds(100));
                return "done";
            }
        ).New();

        // the flow's continuations are posted to a context that never runs them,
        // so the subflow becomes ready only if the timeout itself marks it ready
        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(new NeverRunningSynchronizationContext());
        try
        {
            stm.Start(new object(), "param");
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }

        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status, "the subflow waits for its delay");

        // a ready subflow that no suspension holds is about to run, so it counts as running
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (stm.Status != StateMachineStatus.Running && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        Assert.AreEqual(StateMachineStatus.Running, stm.Status);
        stm.Dispose();
    }

    private sealed class NeverRunningSynchronizationContext : SynchronizationContext
    {
        public override void Post(SendOrPostCallback d, object? state) { }
    }
}
