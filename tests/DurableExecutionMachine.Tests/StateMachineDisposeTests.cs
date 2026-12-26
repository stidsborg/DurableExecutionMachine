using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class StateMachineDisposeTests
{
    [TestMethod]
    public async Task Dispose_FailsAWaitingDelivery_AndALaterOne()
    {
        var stm = NewStateMachine();
        stm.Start("param");
        var waiting = stm.DeliverMessage("hello").Synced;

        stm.Dispose();

        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.DeliverMessage("again"));
        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.StartSync());
    }

    [TestMethod]
    public async Task Dispose_FailsADeliveryWaitingForTheSyncInProgress()
    {
        var stm = NewStateMachine();
        stm.Start("param");
        var waiting = stm.DeliverMessage("hello").Synced;
        stm.StartSync();

        stm.Dispose();
        stm.CompleteSync();

        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task Dispose_LeavesACaptureWaitingForItsFlush()
    {
        var flowContinued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stm = TestHost.NewStateMachine<string, string>(
            async (_, ctx) =>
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
        );
        stm.Start("param");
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
        stm.Start("param");
        await stm.Quiescence().WaitAsync(TimeSpan.FromSeconds(5));
        stm.Dispose();

        // the flow waits for this message, so a delivery that reached it would wake it
        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.DeliverMessage("never"));

        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status);
    }

    [TestMethod]
    public async Task AfterDispose_TheHostCannotRunTheMachine()
    {
        var stm = NewStateMachine();
        stm.Start("param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));
        stm.Dispose();

        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.Start("param"));
        Assert.ThrowsExactly<ObjectDisposedException>(() => stm.Resume());
        Assert.ThrowsExactly<ObjectDisposedException>(stm.ResumeAfterSuspend);
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(stm.Suspend);
    }

    private static StateMachine<LambdaFlow<string, string>, string, string> NewStateMachine()
        => TestHost.NewStateMachine<string, string>(
            (_, ctx) => ctx.Message<string>(m => m == "never")
        );
}
