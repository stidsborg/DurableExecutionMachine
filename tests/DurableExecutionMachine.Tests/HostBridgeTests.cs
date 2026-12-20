using DurableExecutionMachine.Runtime;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class HostBridgeTests
{
    [TestMethod]
    public void RequestSync_CompletesWhenNextSyncCompletes()
    {
        var hostBridge = new HostBridge();

        var sync = hostBridge.RequestSync();
        Assert.IsFalse(sync.IsCompleted);

        hostBridge.SyncStarted();
        Assert.IsFalse(sync.IsCompleted);

        hostBridge.SyncCompleted();
        Assert.IsTrue(sync.Wait(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public void RequestSync_DuringInProgressSync_WaitsForTheFollowingSync()
    {
        var hostBridge = new HostBridge();

        hostBridge.SyncStarted();
        var sync = hostBridge.RequestSync();
        hostBridge.SyncCompleted();
        Assert.IsFalse(sync.Wait(TimeSpan.FromMilliseconds(100)));

        hostBridge.SyncStarted();
        hostBridge.SyncCompleted();
        Assert.IsTrue(sync.Wait(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public void SyncCompleted_WithoutSyncStarted_DoesNothing()
    {
        var hostBridge = new HostBridge();

        var sync = hostBridge.RequestSync();
        hostBridge.SyncCompleted();

        Assert.IsFalse(sync.Wait(TimeSpan.FromMilliseconds(100)));
    }

    [TestMethod]
    public void SyncRequested_CompletesWhenRequestSyncIsCalled_AndStaysCompletedUntilASyncStarts()
    {
        var hostBridge = new HostBridge();
        Assert.IsFalse(hostBridge.SyncRequested().IsCompleted);
        Assert.IsFalse(hostBridge.IsSyncRequested);

        _ = hostBridge.RequestSync();
        Assert.IsTrue(hostBridge.SyncRequested().IsCompleted);
        Assert.IsTrue(hostBridge.IsSyncRequested);

        hostBridge.SyncStarted();
        Assert.IsFalse(hostBridge.SyncRequested().IsCompleted);
        Assert.IsFalse(hostBridge.IsSyncRequested);
    }

    [TestMethod]
    public void SyncRequested_DuringInProgressSync_StaysRequested()
    {
        var hostBridge = new HostBridge();

        hostBridge.SyncStarted();
        _ = hostBridge.RequestSync();
        hostBridge.SyncCompleted();

        Assert.IsTrue(hostBridge.SyncRequested().IsCompleted, "the in-progress sync does not cover the request");
        Assert.IsTrue(hostBridge.IsSyncRequested, "the in-progress sync does not cover the request");
    }

    [TestMethod]
    public void NextSync_DoesNotRequestASync_AndCompletesWhenNextSyncCompletes()
    {
        var hostBridge = new HostBridge();

        var sync = hostBridge.NextSync();
        Assert.IsFalse(hostBridge.SyncRequested().IsCompleted);

        hostBridge.SyncStarted();
        hostBridge.SyncCompleted();
        Assert.IsTrue(sync.Wait(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public void NextQuiescence_CompletesAtTheNextSignal_NotAnEarlierOne()
    {
        var hostBridge = new HostBridge();
        hostBridge.SignalQuiescent();

        var first = hostBridge.NextQuiescence();
        Assert.IsFalse(first.IsCompleted);

        hostBridge.SignalQuiescent();
        Assert.IsTrue(first.IsCompleted);
        Assert.IsFalse(hostBridge.NextQuiescence().IsCompleted);
    }

    [TestMethod]
    public void NextReady_CompletesAtTheNextSignal_NotAnEarlierOne()
    {
        var hostBridge = new HostBridge();
        hostBridge.SignalReady();

        var first = hostBridge.NextReady();
        Assert.IsFalse(first.IsCompleted);

        hostBridge.SignalReady();
        Assert.IsTrue(first.IsCompleted);
        Assert.IsFalse(hostBridge.NextReady().IsCompleted);
    }

    [TestMethod]
    public void SuspensionReleased_CompletesWhenItsSuspensionIsReleased_AndNotTheNextOnes()
    {
        var hostBridge = new HostBridge();
        Assert.IsFalse(hostBridge.IsSuspensionRequested);

        hostBridge.RequestSuspension();
        var first = hostBridge.SuspensionReleased();
        Assert.IsTrue(hostBridge.IsSuspensionRequested);
        Assert.IsFalse(first.IsCompleted);

        hostBridge.ReleaseSuspension();
        Assert.IsFalse(hostBridge.IsSuspensionRequested);
        Assert.IsTrue(first.IsCompleted);

        hostBridge.RequestSuspension();
        Assert.IsFalse(hostBridge.SuspensionReleased().IsCompleted);
    }

    [TestMethod]
    public void Dispose_FailsTheSyncInProgress_AndTheNextSync()
    {
        var hostBridge = new HostBridge();
        var inProgress = hostBridge.RequestSync();
        hostBridge.SyncStarted();
        var next = hostBridge.NextSync();

        hostBridge.Dispose();

        Assert.IsInstanceOfType<ObjectDisposedException>(inProgress.Exception?.InnerException);
        Assert.IsInstanceOfType<ObjectDisposedException>(next.Exception?.InnerException);
    }

    [TestMethod]
    public void AfterDispose_WaitsFailAtOnce_AndSyncStartedThrows()
    {
        var hostBridge = new HostBridge();
        hostBridge.Dispose();

        Assert.IsInstanceOfType<ObjectDisposedException>(hostBridge.RequestSync().Exception?.InnerException);
        Assert.IsInstanceOfType<ObjectDisposedException>(hostBridge.NextSync().Exception?.InnerException);
        Assert.IsFalse(hostBridge.IsSyncRequested, "a sync after disposal is not requested");
        Assert.ThrowsExactly<ObjectDisposedException>(hostBridge.SyncStarted);
    }
}
