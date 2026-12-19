using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class SubflowExecutionsTests
{
    [TestMethod]
    public async Task SuspendedWhile_KeepsTheCallerRunning_WhenAWakerAlreadyCame()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var allSuspended = subflowExecutions.WaitForAllSuspended();
        var epoch = subflow.WaitEpoch;

        subflow.MarkReady(expectedEpoch: epoch);
        Assert.AreEqual(5, await subflow.SuspendedWhile(Task.FromResult(5), epoch));

        Assert.IsFalse(allSuspended.IsCompleted, "the caller never waited, so it never counted as suspended");
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_IsNotHeldByARequestedSuspension_WhenAWakerAlreadyCame()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var epoch = subflow.WaitEpoch;

        subflowExecutions.RequestSuspension();
        var allSuspended = subflowExecutions.WaitForAllSuspended();
        subflow.MarkReady(expectedEpoch: epoch);

        Assert.AreEqual(5, await subflow.SuspendedWhile(Task.FromResult(5), epoch).WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.IsFalse(allSuspended.IsCompleted, "the caller runs to its next wait before the suspension completes");
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedSubflow_CountsInTotal_ButNotInRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var first = subflowExecutions.Started();
        var second = subflowExecutions.Started();

        var waited = new TaskCompletionSource<int>();
        var wait = second.SuspendedWhile(waited.Task, second.WaitEpoch);

        Assert.AreEqual(2, subflowExecutions.Total);
        Assert.AreEqual(1, subflowExecutions.Running);

        waited.SetResult(5);
        await wait.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(2, subflowExecutions.Running);

        subflowExecutions.Completed(first);
        subflowExecutions.Completed(second);
        Assert.AreEqual(0, subflowExecutions.Total);
        Assert.AreEqual(0, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task Release_HandsReadySubflowOver_EvenIfASuspensionIsRequestedRightAfter()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var epoch = subflow.WaitEpoch;

        subflowExecutions.RequestSuspension();
        var waited = new TaskCompletionSource<int>();
        var wait = subflow.SuspendedWhile(waited.Task, epoch);
        subflow.MarkReady(expectedEpoch: epoch);
        waited.SetResult(5);
        await subflowExecutions.WaitForAllSuspended().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);

        // suspended again before the released subflow's continuation has run
        subflowExecutions.Release();
        subflowExecutions.RequestSuspension();

        Assert.AreEqual(SubflowExecutionStatus.Executing, subflow.CurrentStatus);
        Assert.IsFalse(subflowExecutions.AllSuspended, "the released subflow runs to its next wait before the new suspension completes");
        Assert.AreEqual(5, await wait.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public void WaitEpoch_Changes_OnlyWhenTheSubflowRunsAgainAfterAWait()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var epoch = subflow.WaitEpoch;

        subflow.MarkWaiting(expectedEpoch: epoch);
        subflow.MarkReady();
        Assert.AreEqual(epoch, subflow.WaitEpoch, "the wait belongs to the stretch that ends with it");

        subflow.MarkExecuting();
        Assert.AreEqual(epoch + 1, subflow.WaitEpoch);

        subflow.MarkExecuting();
        Assert.AreEqual(epoch + 1, subflow.WaitEpoch, "the subflow was already running");
    }

    [TestMethod]
    public void MarkMethods_WithAnEarlierEpoch_ChangeNothing()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var earlier = subflow.WaitEpoch;
        subflow.MarkWaiting(expectedEpoch: earlier);
        subflow.MarkExecuting();
        subflow.MarkWaiting(expectedEpoch: subflow.WaitEpoch);

        subflow.MarkReady(expectedEpoch: earlier);
        Assert.AreEqual(SubflowExecutionStatus.Waiting, subflow.CurrentStatus);

        subflow.MarkReady(expectedEpoch: subflow.WaitEpoch);
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);
        subflow.MarkWaiting(expectedEpoch: earlier);
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);
    }

    [TestMethod]
    public void MarkReady_WithTheCurrentEpoch_StartsANewEpoch_SoOnlyTheFirstWakerApplies()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var epoch = subflow.WaitEpoch;
        subflow.MarkWaiting(expectedEpoch: epoch);

        subflow.MarkReady(expectedEpoch: epoch);
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);
        Assert.AreEqual(epoch + 1, subflow.WaitEpoch);

        subflow.MarkReady(expectedEpoch: epoch);
        Assert.AreEqual(epoch + 1, subflow.WaitEpoch, "a second waker of the same wait does not apply");
    }

    [TestMethod]
    public void Waker_BeforeTheSubflowIsWaiting_KeepsItRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var allSuspended = subflowExecutions.WaitForAllSuspended();
        var epoch = subflow.WaitEpoch;

        subflow.MarkReady(expectedEpoch: epoch);
        subflow.MarkWaiting(expectedEpoch: epoch);

        Assert.AreEqual(SubflowExecutionStatus.Executing, subflow.CurrentStatus);
        Assert.IsFalse(allSuspended.IsCompleted, "the wait was resolved before it began, so the subflow never counted as suspended");
        Assert.AreEqual(1, subflowExecutions.Running);
    }
}
