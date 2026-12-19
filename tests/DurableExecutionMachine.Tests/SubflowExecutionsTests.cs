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
        var version = subflow.Version;

        subflow.MarkReady(expectedVersion: version);
        Assert.AreEqual(5, await subflow.SuspendedWhile(Task.FromResult(5), version));

        Assert.IsFalse(allSuspended.IsCompleted, "the caller never waited, so it never counted as suspended");
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_IsNotHeldByARequestedSuspension_WhenAWakerAlreadyCame()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var version = subflow.Version;

        subflowExecutions.RequestSuspension();
        var allSuspended = subflowExecutions.WaitForAllSuspended();
        subflow.MarkReady(expectedVersion: version);

        Assert.AreEqual(5, await subflow.SuspendedWhile(Task.FromResult(5), version).WaitAsync(TimeSpan.FromSeconds(5)));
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
        var wait = second.SuspendedWhile(waited.Task, second.Version);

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
        var version = subflow.Version;

        subflowExecutions.RequestSuspension();
        var waited = new TaskCompletionSource<int>();
        var wait = subflow.SuspendedWhile(waited.Task, version);
        subflow.MarkReady(expectedVersion: version);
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
    public void Version_Changes_OnlyWhenTheSubflowRunsAgainAfterAWait()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var version = subflow.Version;

        subflow.MarkWaiting();
        subflow.MarkReady();
        Assert.AreEqual(version, subflow.Version, "the wait belongs to the stretch that ends with it");

        subflow.MarkExecuting();
        Assert.AreEqual(version + 1, subflow.Version);

        subflow.MarkExecuting();
        Assert.AreEqual(version + 1, subflow.Version, "the subflow was already running");
    }

    [TestMethod]
    public void MarkMethods_WithAnEarlierVersion_ChangeNothing()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var earlier = subflow.Version;
        subflow.MarkWaiting();
        subflow.MarkExecuting();
        subflow.MarkWaiting();

        subflow.MarkReady(expectedVersion: earlier);
        Assert.AreEqual(SubflowExecutionStatus.Waiting, subflow.CurrentStatus);
        subflow.MarkExecuting(expectedVersion: earlier);
        Assert.AreEqual(SubflowExecutionStatus.Waiting, subflow.CurrentStatus);

        subflow.MarkReady(expectedVersion: subflow.Version);
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);
        subflow.MarkWaiting(expectedVersion: earlier);
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);
    }

    [TestMethod]
    public void MarkReady_WithTheCurrentVersion_StartsANewVersion_SoOnlyTheFirstWakerApplies()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var version = subflow.Version;
        subflow.MarkWaiting(expectedVersion: version);

        subflow.MarkReady(expectedVersion: version);
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);
        Assert.AreEqual(version + 1, subflow.Version);

        subflow.MarkReady(expectedVersion: version);
        Assert.AreEqual(version + 1, subflow.Version, "a second waker of the same wait does not apply");
    }

    [TestMethod]
    public void Waker_BeforeTheSubflowIsWaiting_KeepsItRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var allSuspended = subflowExecutions.WaitForAllSuspended();
        var version = subflow.Version;

        subflow.MarkReady(expectedVersion: version);
        subflow.MarkWaiting(expectedVersion: version);

        Assert.AreEqual(SubflowExecutionStatus.Executing, subflow.CurrentStatus);
        Assert.IsFalse(allSuspended.IsCompleted, "the wait was resolved before it began, so the subflow never counted as suspended");
        Assert.AreEqual(1, subflowExecutions.Running);
    }
}
