using DurableExecutionMachine.Utils;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class AsyncSignalTests
{
    [TestMethod]
    public void Notify_CompletesTheCurrentWaitersOnly()
    {
        var signal = new AsyncSignal();
        // nobody waits for it, so it is not remembered
        signal.Notify();

        var current = signal.Wait();
        Assert.IsFalse(current.IsCompleted);

        signal.Notify();
        Assert.IsTrue(current.IsCompleted);
        Assert.IsFalse(signal.Wait().IsCompleted);
    }

    [TestMethod]
    public void MoveNext_LeavesSignallingTheCurrentWaitersToTheCaller()
    {
        var signal = new AsyncSignal();
        var current = signal.Wait();

        var source = signal.MoveNext();
        var next = signal.Wait();
        Assert.IsFalse(current.IsCompleted);

        source.SetResult();
        Assert.IsTrue(current.IsCompleted);
        Assert.IsFalse(next.IsCompleted);
    }

    [TestMethod]
    public void Fail_FailsTheCurrentAndEveryLaterWait()
    {
        var signal = new AsyncSignal();
        var current = signal.Wait();
        var exception = new ObjectDisposedException("test");

        signal.Fail(exception);

        Assert.AreSame(exception, current.Exception?.InnerException);
        Assert.AreSame(exception, signal.Wait().Exception?.InnerException);
    }
}
