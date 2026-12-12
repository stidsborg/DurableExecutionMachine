using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class SubflowExecutionsTests
{
    [TestMethod]
    public async Task SuspendedUntil_FiredTimeout_IsPartOfMinimumTimeout_UntilTheSubflowRunsAgain()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var timeout = DateTime.UtcNow;

        subflowExecutions.RequestSuspension();
        var wait = subflow.SuspendedUntil(new TaskCompletionSource().Task, new ExecutionScopeId("0"), timeout);
        timeoutsManager.NotifyExpiredTimeouts();

        Assert.IsFalse(wait.IsCompleted, "the timeout fired, but the subflow is held by the suspension");
        Assert.AreEqual(timeout, timeoutsManager.MinimumTimeout);

        subflowExecutions.Release();
        Assert.IsTrue(await wait.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedUntil_ReturnsFalse_AndRemovesTheTimeout_WhenTheTaskCompletesFirst()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var completed = new TaskCompletionSource();

        var wait = subflow.SuspendedUntil(completed.Task, new ExecutionScopeId("0"), DateTime.UtcNow.AddHours(1));
        completed.SetResult();

        Assert.IsFalse(await wait.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_CompletedTask_KeepsTheCallerRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var allSuspended = subflowExecutions.WaitForAllSuspended();

        Assert.AreEqual(5, await subflow.SuspendedWhile(Task.FromResult(5)));
        await subflow.SuspendedWhile(Task.CompletedTask);

        Assert.IsFalse(allSuspended.IsCompleted, "the caller never waited, so it never counted as suspended");
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_CompletedTask_IsHeldByARequestedSuspension()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();

        subflowExecutions.RequestSuspension();
        var wait = subflow.SuspendedWhile(Task.FromResult(5));

        await subflowExecutions.WaitForAllSuspended().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(wait.IsCompleted, "the caller is held by the suspension");

        subflowExecutions.Release();
        Assert.AreEqual(5, await wait.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedUntil_CompletedTask_ReturnsFalse_WithoutRegisteringTheTimeout()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var subflow = subflowExecutions.Started();
        var allSuspended = subflowExecutions.WaitForAllSuspended();

        Assert.IsFalse(await subflow.SuspendedUntil(Task.CompletedTask, new ExecutionScopeId("0"), DateTime.UtcNow.AddHours(-1)));

        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.IsFalse(allSuspended.IsCompleted, "the caller never waited, so it never counted as suspended");
        Assert.AreEqual(1, subflowExecutions.Running);
    }

    [TestMethod]
    public async Task SuspendedSubflow_CountsInTotal_ButNotInRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, new SyncBarrier());
        var first = subflowExecutions.Started();
        var second = subflowExecutions.Started();

        var waited = new TaskCompletionSource();
        var wait = second.SuspendedWhile(waited.Task);

        Assert.AreEqual(2, subflowExecutions.Total);
        Assert.AreEqual(1, subflowExecutions.Running);

        waited.SetResult();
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

        subflowExecutions.RequestSuspension();
        var wait = subflow.SuspendedWhile(Task.FromResult(5));
        await subflowExecutions.WaitForAllSuspended().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(SubflowExecutionStatus.Ready, subflow.CurrentStatus);

        // suspended again before the released subflow's continuation has run
        subflowExecutions.Release();
        subflowExecutions.RequestSuspension();

        Assert.AreEqual(SubflowExecutionStatus.Executing, subflow.CurrentStatus);
        Assert.IsFalse(subflowExecutions.AllSuspended, "the released subflow runs to its next wait before the new suspension completes");
        Assert.AreEqual(5, await wait.WaitAsync(TimeSpan.FromSeconds(5)));
    }
}
