using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class SuspensionBarrierTests
{
    [TestMethod]
    public async Task SuspendedUntil_FiredTimeout_IsPartOfMinimumTimeout_UntilTheSubflowRunsAgain()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();
        var timeout = DateTime.UtcNow;

        barrier.RequestSuspension();
        var wait = barrier.SuspendedUntil(new ExecutionScopeId("0"), new TaskCompletionSource().Task, new ExecutionScopeId("0"), timeout);
        timeoutsManager.NotifyExpiredTimeouts();

        Assert.IsFalse(wait.IsCompleted, "the timeout fired, but the subflow is held by the suspension");
        Assert.AreEqual(timeout, timeoutsManager.MinimumTimeout);

        barrier.Release();
        Assert.IsTrue(await wait.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.AreEqual(1, barrier.Running);
    }

    [TestMethod]
    public async Task SuspendedUntil_ReturnsFalse_AndRemovesTheTimeout_WhenTheTaskCompletesFirst()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();
        var completed = new TaskCompletionSource();

        var wait = barrier.SuspendedUntil(new ExecutionScopeId("0"), completed.Task, new ExecutionScopeId("0"), DateTime.UtcNow.AddHours(1));
        completed.SetResult();

        Assert.IsFalse(await wait.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.AreEqual(1, barrier.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_CompletedTask_KeepsTheCallerRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();
        var allSuspended = barrier.WaitForAllSuspended();

        Assert.AreEqual(5, await barrier.SuspendedWhile(new ExecutionScopeId("0"), Task.FromResult(5)));
        await barrier.SuspendedWhile(new ExecutionScopeId("0"), Task.CompletedTask);

        Assert.IsFalse(allSuspended.IsCompleted, "the caller never waited, so it never counted as suspended");
        Assert.AreEqual(1, barrier.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_CompletedTask_IsHeldByARequestedSuspension()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();

        barrier.RequestSuspension();
        var wait = barrier.SuspendedWhile(new ExecutionScopeId("0"), Task.FromResult(5));

        await barrier.WaitForAllSuspended().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(wait.IsCompleted, "the caller is held by the suspension");

        barrier.Release();
        Assert.AreEqual(5, await wait.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.AreEqual(1, barrier.Running);
    }

    [TestMethod]
    public async Task SuspendedUntil_CompletedTask_ReturnsFalse_WithoutRegisteringTheTimeout()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();
        var allSuspended = barrier.WaitForAllSuspended();

        Assert.IsFalse(await barrier.SuspendedUntil(new ExecutionScopeId("0"), Task.CompletedTask, new ExecutionScopeId("0"), DateTime.UtcNow.AddHours(-1)));

        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.IsFalse(allSuspended.IsCompleted, "the caller never waited, so it never counted as suspended");
        Assert.AreEqual(1, barrier.Running);
    }

    [TestMethod]
    public async Task SuspendedSubflow_CountsInTotal_ButNotInRunning()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();
        barrier.Enter();

        var waited = new TaskCompletionSource();
        var wait = barrier.SuspendedWhile(new ExecutionScopeId("0"), waited.Task);

        Assert.AreEqual(2, barrier.Total);
        Assert.AreEqual(1, barrier.Running);

        waited.SetResult();
        await wait.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(2, barrier.Running);

        barrier.Leave();
        barrier.Leave();
        Assert.AreEqual(0, barrier.Total);
        Assert.AreEqual(0, barrier.Running);
    }

    [TestMethod]
    public async Task SuspendedWhile_Throws_WhenTheWaitIdIsAlreadyWaiting()
    {
        using var timeoutsManager = new TimeoutsManager();
        var barrier = new SuspensionBarrier(timeoutsManager);
        barrier.Enter();
        barrier.Enter();
        var waitId = new ExecutionScopeId("0");

        _ = barrier.SuspendedWhile(waitId, new TaskCompletionSource().Task);

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() => barrier.SuspendedWhile(waitId, new TaskCompletionSource().Task));
        Assert.AreEqual(1, barrier.Running, "the second wait is not counted");
    }
}
