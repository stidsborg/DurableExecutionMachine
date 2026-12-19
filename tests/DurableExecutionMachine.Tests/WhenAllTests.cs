using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;
using ExecutionScope = DurableExecutionMachine.Runtime.ExecutionScope;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class WhenAllTests
{
    [TestMethod]
    public async Task WhenAll_ReturnsResultsInArgumentOrder_WhenChildrenCompleteOutOfOrder()
    {
        var states = TestHost.NewStates().AutoSynced();
        var subflowExecutions = states.SubflowExecutions;
        var ctx = CreateContext(states);
        var firstGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var whenAll = ctx.WhenAll([
            async () => { await firstGate.Task; return 1; },
            async () => { await Task.Yield(); return 2; },
            () => Task.FromResult(3)
        ]);
        firstGate.SetResult();

        CollectionAssert.AreEqual(new[] { 1, 2, 3 }, await whenAll);
        Assert.AreEqual(1, subflowExecutions.Running, "only the root subflow is running");
    }

    [TestMethod]
    public async Task WhenAll_ReturnsStoredResults_OnReplay_WithoutRunningChildren()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstRun = CreateContext(firstStates);
        var sideEffects = 0;
        var firstResult = await firstRun.WhenAll([
            () => firstRun.Capture(() => ++sideEffects),
            () => firstRun.Capture(() => ++sideEffects),
            () => firstRun.Capture(() => ++sideEffects)
        ]);

        CollectionAssert.AreEquivalent(new[] { 1, 2, 3 }, firstResult);
        Assert.AreEqual(3, sideEffects);

        var replayStates = TestHost.DeserializeStates(firstStates.GetBytes()).AutoSynced();
        var replay = CreateContext(replayStates);
        var childRan = false;
        var replayResult = await replay.WhenAll([
            () => { childRan = true; return Task.FromResult(-1); },
            () => { childRan = true; return Task.FromResult(-1); },
            () => { childRan = true; return Task.FromResult(-1); }
        ]);

        CollectionAssert.AreEqual(firstResult, replayResult);
        Assert.IsFalse(childRan);
        Assert.AreEqual(3, sideEffects);
    }

    [TestMethod]
    public async Task WhenAll_ReplaysOnlyUnfinishedChildren_WhenRestartedDuringJoin()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstRun = CreateContext(firstStates);
        var sideEffects = 0;
        var neverCompletes = new TaskCompletionSource<int>();
        _ = firstRun.WhenAll([
            () => firstRun.Capture(() => ++sideEffects),
            () => neverCompletes.Task
        ]);

        Assert.AreEqual(1, sideEffects);
        var snapshot = firstStates.GetBytes();

        var replayStates = TestHost.DeserializeStates(snapshot).AutoSynced();
        var replay = CreateContext(replayStates);
        var replayResult = await replay.WhenAll([
            () => replay.Capture(() => ++sideEffects),
            () => Task.FromResult(2)
        ]);

        CollectionAssert.AreEqual(new[] { 1, 2 }, replayResult);
        Assert.AreEqual(1, sideEffects);
    }

    [TestMethod]
    public async Task WhenAll_JoinsRemainingChildren_BeforeThrowingFailedChildsException()
    {
        var firstStates = TestHost.NewStates().AutoSynced();
        var firstSubflowExecutions = firstStates.SubflowExecutions;
        var firstRun = CreateContext(firstStates);
        var siblingGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var whenAll = firstRun.WhenAll<int>([
            () => throw new InvalidOperationException("boom"),
            async () => { await siblingGate.Task; return 2; }
        ]);

        await Task.Delay(50);
        Assert.IsFalse(whenAll.IsCompleted);

        siblingGate.SetResult();
        await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(() => whenAll);
        Assert.AreEqual(1, firstSubflowExecutions.Running, "only the root subflow is running");

        var replayStates = TestHost.DeserializeStates(firstStates.GetBytes()).AutoSynced();
        var replay = CreateContext(replayStates);
        var childRan = false;
        var exception = await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(
            () => replay.WhenAll([
                () => { childRan = true; return Task.FromResult(1); },
                () => { childRan = true; return Task.FromResult(2); }
            ])
        );

        Assert.IsFalse(childRan);
        Assert.AreEqual("boom", exception.FlowErrorMessage);
    }

    [TestMethod]
    public async Task WhenAll_WaitsForASyncAfterTheChildrenAndAnotherAtTheEnd_WhenFlushIsTrue()
    {
        var states = TestHost.NewStates();
        var ctx = CreateContext(states);

        var whenAll = ctx.WhenAll([() => Task.FromResult(1), () => Task.FromResult(2)]);

        Assert.IsTrue(states.IsFlushRequested, "the children wait for a sync");
        states.StartSync();
        states.CompleteSync();

        await states.FlushRequested().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(whenAll.IsCompleted, "the WhenAll waits for a sync of its own result");
        states.StartSync();
        states.CompleteSync();

        CollectionAssert.AreEqual(new[] { 1, 2 }, await whenAll.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task WhenAll_NeverRequestsASync_WhenFlushIsFalse()
    {
        var states = TestHost.NewStates();
        var ctx = CreateContext(states);

        var results = await ctx.WhenAll([() => Task.FromResult(1), () => Task.FromResult(2)], flush: false);

        CollectionAssert.AreEqual(new[] { 1, 2 }, results);
        Assert.IsFalse(states.IsFlushRequested);
    }

    [TestMethod]
    public async Task WhenAll_ReturnsAnEmptyArray_WithoutCountingAsSuspended_WhenGivenNoChildren()
    {
        var states = TestHost.NewStates();
        var ctx = CreateContext(states);
        var allSuspended = states.SubflowExecutions.WaitForAllSuspended();

        var results = await ctx.WhenAll<int>([], flush: false).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(0, results.Length);
        Assert.IsFalse(allSuspended.IsCompleted, "there was nothing to wait for, so the caller never counted as suspended");
        Assert.AreEqual(1, states.SubflowExecutions.Running);
    }

    [TestMethod]
    public async Task Suspend_Completes_WhileWhenAllChildIsParkedInDelay()
    {
        var factory = new StateMachineFactory<object, int, int>(
            async (_, _, ctx) =>
            {
                var results = await ctx.WhenAll([async () =>
                {
                    await ctx.Delay(TimeSpan.FromHours(1));
                    return 1;
                }]);
                return results[0];
            }
        );
        var stm = factory.New();

        stm.Start(new object(), param: 0);
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));
        stm.ResumeAfterSuspend();

        Assert.IsFalse(stm.IsCompleted);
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
