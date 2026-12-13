using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

// the wakers of a wait mark its subflow ready before they complete the wait.
// the flows run on a context that never runs their continuations, so the subflow becomes ready only if the waker marks it ready
[TestClass]
public class WakeTests
{
    [TestMethod]
    public async Task FiredTimeout_MarksTheSubflowReady_BeforeItsContinuationRuns()
    {
        var stm = StartWithoutContinuations(ctx => ctx.Delay(TimeSpan.FromMilliseconds(100)));

        await AssertBecomesRunning(stm);
    }

    [TestMethod]
    public async Task CancelledDelay_MarksTheSubflowReady_BeforeItsContinuationRuns()
    {
        using var cancellation = new CancellationTokenSource();
        var stm = StartWithoutContinuations(ctx => ctx.Delay(TimeSpan.FromHours(1), cancellation.Token));

        await cancellation.CancelAsync();

        await AssertBecomesRunning(stm);
    }

    [TestMethod]
    public async Task CancelledMessageWait_MarksTheSubflowReady_BeforeItsContinuationRuns()
    {
        using var cancellation = new CancellationTokenSource();
        var stm = StartWithoutContinuations(ctx => ctx.Message<string>(cancellation.Token));

        await cancellation.CancelAsync();

        await AssertBecomesRunning(stm);
    }

    private static StateMachine<object, string, string> StartWithoutContinuations(Func<Context, Task> wait)
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await wait(ctx);
                return "done";
            }
        ).New();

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

        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status, "the subflow is at its wait");
        return stm;
    }

    // a ready subflow that no suspension holds is about to run, so it counts as running
    private static async Task AssertBecomesRunning(StateMachine<object, string, string> stm)
    {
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
