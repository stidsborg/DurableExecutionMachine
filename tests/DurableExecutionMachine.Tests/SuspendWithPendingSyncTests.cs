using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class SuspendWithPendingSyncTests
{
    [TestMethod]
    public async Task Suspend_WaitsForTheRunningBranch_SoOneSyncCoversBoth()
    {
        var releaseCapture = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stm = new StateMachineFactory<object, string, int>(
            startFlow: async (_, _, ctx) =>
            {
                var results = await ctx.WhenAll<int>([
                    () => ctx.Capture(() => 1),
                    () => ctx.Capture(async () =>
                    {
                        await releaseCapture.Task;
                        return 2;
                    })
                ]);
                return results.Sum();
            }
        ).New();
        stm.Start(new object(), "param");
        var requested = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(new StatusAndSync(StateMachineStatus.Running, IsSyncRequested: true), requested);

        var suspension = stm.Suspend();
        Assert.IsFalse(suspension.Wait(TimeSpan.FromMilliseconds(100)), "the second branch is still in its capture");

        releaseCapture.SetResult();
        await suspension.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status);
        Assert.IsTrue(stm.IsSyncRequested, "the suspension does not sync");

        var captured = States.DeserializeToDictionary(stm.StartSync().States).Values.OfType<int>().ToList();
        CollectionAssert.IsSubsetOf(new[] { 1, 2 }, captured);
        Assert.IsFalse(stm.IsSyncRequested, "the sync covers both branches");

        stm.CompleteSync();
        stm.ResumeAfterSuspend();
        Assert.AreEqual(StateMachineStatus.Completed, await TestHost.RunUntilQuiescent(stm).WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.AreEqual(3, stm.Completion());
    }

    [TestMethod]
    public async Task CompleteSync_DuringASuspension_HoldsTheFlowUntilItIsReleased()
    {
        var flowContinued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stm = NewStateMachine(flowContinued);
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        stm.StartSync();
        stm.CompleteSync();
        Assert.IsFalse(flowContinued.Task.Wait(TimeSpan.FromMilliseconds(100)), "the suspension holds the flow");
        Assert.AreEqual(StateMachineStatus.Quiescent, stm.Status);

        stm.ResumeAfterSuspend();
        await flowContinued.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [TestMethod]
    public async Task ResumeAfterSuspend_BeforeTheSync_LeavesTheFlowWaitingForIt()
    {
        var flowContinued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stm = NewStateMachine(flowContinued);
        stm.Start(new object(), "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        stm.ResumeAfterSuspend();
        Assert.IsFalse(flowContinued.Task.Wait(TimeSpan.FromMilliseconds(100)), "the flow still waits for the sync");
        Assert.AreEqual(StateMachineStatus.Running, stm.Status, "without a suspension a pending sync holds back quiescence");

        stm.StartSync();
        stm.CompleteSync();
        await flowContinued.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [TestMethod]
    public async Task SyncCompleted_MarksOnlyTheSubflowsItCoversReady()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new HostBridge());
        var covered = subflowExecutions.Started();
        var later = subflowExecutions.Started();
        subflowExecutions.RequestSuspension();

        var coveredSync = covered.WaitForSync();
        subflowExecutions.SyncStarted();
        var laterSync = later.WaitForSync();
        subflowExecutions.SyncCompleted();

        Assert.AreEqual(SubflowExecutionStatus.Ready, covered.CurrentStatus);
        Assert.AreEqual(SubflowExecutionStatus.Syncing, later.CurrentStatus);
        Assert.IsTrue(subflowExecutions.AllSuspended);

        // the covered subflow is handed over, also if its continuation has not run yet
        subflowExecutions.Release();
        Assert.AreEqual(SubflowExecutionStatus.Executing, covered.CurrentStatus);
        await coveredSync.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(laterSync.IsCompleted, "it waits for the next sync");

        subflowExecutions.SyncStarted();
        subflowExecutions.SyncCompleted();
        await laterSync.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(SubflowExecutionStatus.Executing, later.CurrentStatus);
    }

    private static StateMachine<object, string, string> NewStateMachine(TaskCompletionSource flowContinued)
        => new StateMachineFactory<object, string, string>(
            startFlow: async (_, _, ctx) =>
            {
                await ctx.Capture(() => 42);
                flowContinued.SetResult();
                return await ctx.Message<string>();
            }
        ).New();
}
