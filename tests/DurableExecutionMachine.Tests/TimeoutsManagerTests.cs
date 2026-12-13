using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class TimeoutsManagerTests
{
    [TestMethod]
    public async Task FiredTimeout_MarksTheSubflowReady_AndIsRemoved_BeforeItsCallback()
    {
        using var timeoutsManager = new TimeoutsManager();
        var subflow = TestHost.NewStates(timeoutsManager).SubflowExecutions.Started();
        var version = subflow.Version;
        subflow.MarkWaiting(expectedVersion: version);
        var fired = 0;
        SubflowExecutionStatus? statusInCallback = null;
        DateTime? minimumTimeoutInCallback = DateTime.MaxValue;

        timeoutsManager.RegisterTimeout(new ExecutionScopeId("0"), DateTime.UtcNow.AddMinutes(-1), subflow, version, callback: () =>
        {
            statusInCallback = subflow.CurrentStatus;
            minimumTimeoutInCallback = timeoutsManager.MinimumTimeout;
            timeoutsManager.NotifyExpiredTimeouts();
            Interlocked.Increment(ref fired);
        });
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (Volatile.Read(ref fired) == 0 && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        timeoutsManager.NotifyExpiredTimeouts();

        Assert.AreEqual(1, fired);
        Assert.AreEqual(SubflowExecutionStatus.Ready, statusInCallback, "the subflow is ready before the callback runs");
        Assert.IsNull(minimumTimeoutInCallback, "the fired timeout is removed before the callback runs");
    }
}
