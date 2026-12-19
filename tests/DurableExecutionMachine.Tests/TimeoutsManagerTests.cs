using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class TimeoutsManagerTests
{
    [TestMethod]
    public async Task FiredTimeout_StaysRegistered_UntilItsCallbackHasRun()
    {
        using var timeoutsManager = new TimeoutsManager();
        var timeout = DateTime.UtcNow.AddMinutes(-1);
        var fired = 0;
        DateTime? minimumTimeoutInCallback = null;

        timeoutsManager.RegisterTimeout(new ExecutionScopeId("0"), timeout, callback: () =>
        {
            minimumTimeoutInCallback = timeoutsManager.MinimumTimeout;
            Interlocked.Increment(ref fired);
        });
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (timeoutsManager.MinimumTimeout is not null && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        Assert.IsNull(timeoutsManager.MinimumTimeout, "the fired timeout is removed after the callback");
        Assert.AreEqual(timeout, minimumTimeoutInCallback, "the callback marks the subflow ready, so the timeout is registered until it has run");

        timeoutsManager.NotifyExpiredTimeouts();
        Assert.AreEqual(1, fired);
    }
}
