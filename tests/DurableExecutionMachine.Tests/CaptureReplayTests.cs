using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;
using ExecutionScope = DurableExecutionMachine.Runtime.ExecutionScope;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class CaptureReplayTests
{
    [TestMethod]
    public async Task Capture_RethrowsStoredException_OnReplay_WithoutRunningWork()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstRun = CreateContext(firstStates);
        int Fail() => throw new InvalidOperationException("boom");
        await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(
            () => firstRun.Capture(Fail)
        );

        var replayStates = TestHost.DeserializeStates(firstStates.GetBytes()).AutoSynced();
        var replay = CreateContext(replayStates);
        var workRan = false;
        var exception = await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(
            () => replay.Capture(() => { workRan = true; return 42; })
        );

        Assert.IsFalse(workRan);
        Assert.AreEqual("boom", exception.FlowErrorMessage);
    }

    [TestMethod]
    public async Task Capture_StoresCancellation_AndThrowsItAsOperationCanceledException_OnReplay()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstRun = CreateContext(firstStates);
        int Cancelled() => throw new OperationCanceledException("cancelled");
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => firstRun.Capture(Cancelled)
        );

        var replayStates = TestHost.DeserializeStates(firstStates.GetBytes()).AutoSynced();
        var replay = CreateContext(replayStates);
        var workRan = false;
        var exception = await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => replay.Capture(() => { workRan = true; return 42; })
        );

        Assert.IsFalse(workRan);
        Assert.AreEqual("cancelled", exception.Message);
    }

    [TestMethod]
    public async Task Capture_ThrowsSubtypeOfOperationCanceledException_AsFatalWorkflowException_InEveryRun()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstRun = CreateContext(firstStates);
        int Cancelled() => throw new TaskCanceledException("cancelled");
        await Assert.ThrowsExactlyAsync<FatalWorkflowException<TaskCanceledException>>(
            () => firstRun.Capture(Cancelled)
        );

        var replayStates = TestHost.DeserializeStates(firstStates.GetBytes()).AutoSynced();
        var replay = CreateContext(replayStates);
        await Assert.ThrowsExactlyAsync<FatalWorkflowException<TaskCanceledException>>(
            () => replay.Capture(() => 42)
        );
    }

    [TestMethod]
    public async Task Capture_AwaitsWorkWithoutResult_AndDoesNotRunItAgain_OnReplay()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstRun = CreateContext(firstStates);
        var workCompleted = false;
        await firstRun.Capture(async () =>
        {
            await Task.Delay(10);
            workCompleted = true;
        });
        Assert.IsTrue(workCompleted);

        var replayStates = TestHost.DeserializeStates(firstStates.GetBytes()).AutoSynced();
        var replay = CreateContext(replayStates);
        var workRan = false;
        await replay.Capture(async () =>
        {
            await Task.Yield();
            workRan = true;
        });

        Assert.IsFalse(workRan);
    }

    [TestMethod]
    public async Task Capture_ThrowsItsFailure_OnlyAfterASync_WhenFlushIsTrue()
    {
        var states = TestHost.NewStates();
        var ctx = CreateContext(states);
        int Fail() => throw new InvalidOperationException("boom");

        var capture = ctx.Capture(Fail);

        Assert.IsTrue(states.IsFlushRequested, "the failure waits for a sync");
        Assert.IsFalse(capture.IsCompleted, "the flow does not see the failure before it is synced");
        states.StartSync();
        states.CompleteSync();

        await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(
            () => capture.WaitAsync(TimeSpan.FromSeconds(5))
        );
    }

    [TestMethod]
    public async Task Capture_ThrowsItsFailure_WithoutRequestingASync_WhenFlushIsFalse()
    {
        var states = TestHost.NewStates();
        var ctx = CreateContext(states);
        int Fail() => throw new InvalidOperationException("boom");

        await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(
            () => ctx.Capture(Fail, flush: false).WaitAsync(TimeSpan.FromSeconds(5))
        );

        Assert.IsFalse(states.IsFlushRequested);
    }

    private static Context CreateContext(States states)
    {
        var subflowExecutions = states.SubflowExecutions;
        var ctx = new Context(new ExecutionScope(), states, messages: null!, subflowExecutions, utcNow: () => DateTime.UtcNow);
        ctx.Scope.SetRoot();
        subflowExecutions.Started();
        return ctx;
    }
}
