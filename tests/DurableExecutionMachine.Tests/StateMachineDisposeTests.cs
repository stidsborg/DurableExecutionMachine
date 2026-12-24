using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class StateMachineDisposeTests
{
    [TestMethod]
    public async Task Dispose_FailsAWaitingDelivery_AndALaterOne()
    {
        var stm = NewStateMachine();
        stm.Start(new object(), "param");
        var waiting = stm.DeliverMessage("hello");

        stm.Dispose();

        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => stm.DeliverMessage("again").WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.StartSync());
    }

    [TestMethod]
    public async Task Dispose_FailsADeliveryWaitingForTheSyncInProgress()
    {
        var stm = NewStateMachine();
        stm.Start(new object(), "param");
        var waiting = stm.DeliverMessage("hello");
        stm.StartSync();

        stm.Dispose();
        stm.CompleteSync();

        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task Dispose_LeavesACaptureWaitingForItsFlush()
    {
        var flowContinued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                try
                {
                    await ctx.Capture(() => 42);
                    return "done";
                }
                finally
                {
                    flowContinued.SetResult();
                }
            }
        ).New();
        stm.Start(new object(), "param");
        var requested = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsTrue(requested.IsSyncRequested);
        stm.StartSync();

        stm.Dispose();
        stm.CompleteSync();

        await Assert.ThrowsExactlyAsync<TimeoutException>(
            () => flowContinued.Task.WaitAsync(TimeSpan.FromMilliseconds(100)),
            "the flow neither continues nor sees the disposal"
        );
        Assert.IsFalse(stm.IsCompleted);
    }

    [TestMethod]
    public async Task AfterDispose_ADeliveryAddsNothing()
    {
        var stm = NewStateMachine();
        stm.Start(new object(), "param");
        await stm.Quiescence().WaitAsync(TimeSpan.FromSeconds(5));
        stm.Dispose();

        // the flow waits for this message, so a delivery that reached it would wake it
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => stm.DeliverMessage("never").WaitAsync(TimeSpan.FromSeconds(5)));

        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status);
    }

    [TestMethod]
    public async Task AfterDispose_TheHostCannotRunTheMachine()
    {
        var stm = NewStateMachine();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));
        stm.Dispose();

        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.Start(new object(), "param"));
        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.Resume(new object()));
        Assert.ThrowsExactly<ObjectDisposedException>(stm.ResumeAfterSuspend);
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(stm.Suspend);
    }

    private static StateMachine<object, string, string> NewStateMachine()
        => new StateMachineFactory<object, string, string>(
            startFlow: (_, _, ctx) => ctx.Message<string>(m => m == "never")
        ).New();
}
