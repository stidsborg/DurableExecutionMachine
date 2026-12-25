using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class SuspendTests
{
    [TestMethod]
    public async Task Suspend_OnASyncRequest_WaitsForTheOtherBranch_SoOneSyncCoversBoth()
    {
        var releaseCapture = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stm = new StateMachineFactory<object, string, int[]>(
            startFlow: (_, _, ctx) => ctx.WhenAll<int>([
                () => ctx.Capture(() => 1),
                () => ctx.Capture(async () =>
                {
                    await releaseCapture.Task;
                    return 2;
                })
            ])
        ).New();
        stm.Start(new object(), "param");
        var requested = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(new StatusAndSync(StateMachineStatus.Running, IsSyncRequested: true), requested);

        var suspension = stm.Suspend();
        Assert.IsFalse(suspension.Wait(TimeSpan.FromMilliseconds(100)), "the second branch is still in its capture");

        releaseCapture.SetResult();
        await suspension.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsTrue(stm.IsSyncRequested, "the suspension does not sync");

        var captured = States.DeserializeToDictionary(stm.StartSync().States).Values.OfType<int>().ToList();
        CollectionAssert.IsSubsetOf(new[] { 1, 2 }, captured);
        Assert.IsFalse(stm.IsSyncRequested, "the sync covers both branches");
    }

    [TestMethod]
    public async Task CompleteSync_DuringASuspension_HoldsTheFlowUntilItIsReleased()
    {
        var flowContinued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stm = new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.Capture(() => 42);
                flowContinued.SetResult();
                return await ctx.Message<string>();
            }
        ).New();
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        stm.StartSync();
        stm.CompleteSync();
        Assert.IsFalse(flowContinued.Task.Wait(TimeSpan.FromMilliseconds(100)), "the suspension holds the flow");
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status);

        stm.ResumeAfterSuspend();
        await flowContinued.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }
}
