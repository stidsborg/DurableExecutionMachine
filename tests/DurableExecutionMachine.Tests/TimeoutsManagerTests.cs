using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class TimeoutsManagerTests
{
    [TestMethod]
    public async Task FiredTimeout_DoesNotFireAgain_WhileItIsStillRegistered()
    {
        using var timeoutsManager = new TimeoutsManager();
        var timeout = DateTime.UtcNow.AddMinutes(-1);
        var fired = 0;
        DateTime? minimumTimeoutInCallback = null;

        timeoutsManager.RegisterTimeout(new ExecutionScopeId("0"), timeout, callback: () =>
        {
            Interlocked.Increment(ref fired);
            minimumTimeoutInCallback = timeoutsManager.MinimumTimeout;
            timeoutsManager.NotifyExpiredTimeouts();
        });
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (timeoutsManager.MinimumTimeout is not null && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        timeoutsManager.NotifyExpiredTimeouts();

        Assert.AreEqual(1, fired);
        Assert.AreEqual(timeout, minimumTimeoutInCallback, "the fired timeout stays registered while its callback runs");
        Assert.IsNull(timeoutsManager.MinimumTimeout, "the fired timeout is removed once its callback has run");
    }
}
