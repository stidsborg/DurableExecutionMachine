using System.Collections.Concurrent;
using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

// the wakers of a wait mark its subflow ready before they complete the wait.
// the flows run on a context that runs their continuations only when the test says so, so the subflow becomes ready only if the waker marks it ready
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

    [TestMethod]
    public void LastChildOfWhenAll_MarksTheParentReady_BeforeItsContinuationRuns()
    {
        var context = new ManualSynchronizationContext();
        var stm = StartWithoutContinuations(
            ctx => ctx.WhenAll(
                [
                    () => ctx.Message<string>(msg => msg == "first"),
                    () => ctx.Message<string>(msg => msg == "second")
                ],
                flush: false
            ),
            context
        );

        _ = stm.DeliverMessage("first");
        while (context.RunNext()) { }
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status, "the parent still waits for the second child");

        // from here on the second child or the parent is about to run until the flow completes
        _ = stm.DeliverMessage("second");
        do
            Assert.AreNotEqual(StateMachineStatus.Quiescent, stm.Status);
        while (context.RunNext());

        Assert.AreEqual(StateMachineStatus.Completed, stm.Status);
        stm.Dispose();
    }

    [TestMethod]
    public void WinnerOfWhenAny_MarksTheLoserReady_AndTheLastChildTheParent_BeforeTheirContinuationsRun()
    {
        var context = new ManualSynchronizationContext();
        var stm = StartWithoutContinuations(
            ctx => ctx.WhenAny(
                [
                    ct => ctx.Message<string>(msg => msg == "loser", ct),
                    ct => ctx.Message<string>(msg => msg == "winner", ct)
                ],
                flush: false
            ),
            context
        );

        // from here on a child or the parent is about to run until the flow completes
        _ = stm.DeliverMessage("winner");
        do
            Assert.AreNotEqual(StateMachineStatus.Quiescent, stm.Status);
        while (context.RunNext());

        Assert.AreEqual(StateMachineStatus.Completed, stm.Status);
        stm.Dispose();
    }

    private static StateMachine<object, string, string> StartWithoutContinuations(Func<Context, Task> wait, ManualSynchronizationContext? context = null)
    {
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await wait(ctx);
                return "done";
            }
        ).New();

        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(context ?? new ManualSynchronizationContext());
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

    private sealed class ManualSynchronizationContext : SynchronizationContext
    {
        private readonly ConcurrentQueue<Action> _continuations = new();

        public override void Post(SendOrPostCallback d, object? state) => _continuations.Enqueue(() => d(state));

        // false when no continuation is left. the continuation does not run on this context,
        // so those it leads to are posted here instead of running as part of it
        public bool RunNext()
        {
            if (!_continuations.TryDequeue(out var continuation))
                return false;

            continuation();
            return true;
        }
    }
}
