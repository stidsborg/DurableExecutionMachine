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
        var firedOnce = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        timeoutsManager.RegisterTimeout(new ExecutionScopeId("0"), timeout, callback: () =>
        {
            Interlocked.Increment(ref fired);
            firedOnce.TrySetResult();
        });
        await firedOnce.Task.WaitAsync(TimeSpan.FromSeconds(5));

        timeoutsManager.NotifyExpiredTimeouts();
        timeoutsManager.NotifyExpiredTimeouts();

        Assert.AreEqual(1, fired);
        Assert.AreEqual(timeout, timeoutsManager.MinimumTimeout, "the fired timeout stays registered until its waiter cancels it");
    }
}
