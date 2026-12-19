using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;
using ExecutionScope = DurableExecutionMachine.Runtime.ExecutionScope;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class WhenAnyTests
{
    [TestMethod]
    public async Task WhenAny_ReturnsFirstToFinish_AndCancelsTheOthersToken()
    {
        var states = NewStates();
        var subflowExecutions = states.SubflowExecutions;
        var ctx = CreateContext(states);
        var loserToken = CancellationToken.None;

        var winner = await ctx.WhenAny([
            async ct => { loserToken = ct; await Task.Delay(Timeout.Infinite, ct); return "loser"; },
            async _ => { await Task.Yield(); return "winner"; }
        ]);

        Assert.AreEqual("winner", winner);
        Assert.IsTrue(loserToken.IsCancellationRequested);
        Assert.AreEqual(1, subflowExecutions.Running, "only the root subflow is running");
    }

    [TestMethod]
    public async Task WhenAny_CancelsLosingDelay_AndRemovesItsTimeout()
    {
        var timeoutsManager = new TimeoutsManager();
        var states = NewStates(timeoutsManager);
        var subflowExecutions = states.SubflowExecutions;
        var ctx = CreateContext(states);
        var loserCancelled = false;

        var winner = await ctx.WhenAny([
            async ct =>
            {
                try { await ctx.Delay(TimeSpan.FromHours(1), ct); }
                catch (OperationCanceledException) { loserCancelled = true; throw; }
                return 1;
            },
            _ => Task.FromResult(2)
        ]).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(2, winner);
        Assert.IsTrue(loserCancelled);
        Assert.IsNull(timeoutsManager.MinimumTimeout);
        Assert.AreEqual(1, subflowExecutions.Running, "only the root subflow is running");
    }

    [TestMethod]
    public async Task WhenAny_CancelsLosingMessage_SoALaterWaitReceivesTheMessage()
    {
        var states = NewStates();
        var subflowExecutions = states.SubflowExecutions;
        var messages = new Messages(states, subflowExecutions, states.TimeoutsManager, () => DateTime.UtcNow);
        messages.Initialize();
        var ctx = CreateContext(states, messages);

        var winner = await ctx.WhenAny([
            async ct => await ctx.Message<string>(ct),
            _ => Task.FromResult("fast")
        ]).WaitAsync(TimeSpan.FromSeconds(5));
        var later = ctx.Message<string>();
        _ = messages.Deliver("hello", idempotencyKey: null);

        Assert.AreEqual("fast", winner);
        Assert.AreEqual("hello", await later.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task WhenAny_StartsLaterChildrenCancelled_WhenAnEarlierChildFinishesWithoutWaiting()
    {
        var states = NewStates();
        var messages = new Messages(states, states.SubflowExecutions, states.TimeoutsManager, () => DateTime.UtcNow);
        messages.Initialize();
        var ctx = CreateContext(states, messages);
        _ = messages.Deliver("hello", idempotencyKey: null);

        var winner = await ctx.WhenAny([
            _ => Task.FromResult("fast"),
            async ct => await ctx.Message<string>(ct)
        ], flush: false).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual("fast", winner);
        Assert.AreEqual("hello", await ctx.Message<string>().WaitAsync(TimeSpan.FromSeconds(5)), "the loser did not take the message");
    }

    [TestMethod]
    public async Task WhenAny_ReturnsTheWinner_WhenACallbackOnTheLosersTokenThrows()
    {
        var states = NewStates();
        var ctx = CreateContext(states);

        var winner = await ctx.WhenAny([
            async ct =>
            {
                ct.Register(() => throw new InvalidOperationException("boom"));
                await ctx.Delay(TimeSpan.FromHours(1), ct);
                return 1;
            },
            async _ => { await Task.Yield(); return 2; }
        ]).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(2, winner);
        Assert.AreEqual(1, states.SubflowExecutions.Running, "only the root subflow is running");
    }

    [TestMethod]
    public async Task WhenAny_CancelsNestedWhenAny_InLosingBranch()
    {
        var timeoutsManager = new TimeoutsManager();
        var ctx = CreateContext(NewStates(timeoutsManager));
        var innerToken = CancellationToken.None;

        var winner = await ctx.WhenAny([
            outerToken => ctx.WhenAny([
                async ct => { innerToken = ct; await ctx.Delay(TimeSpan.FromHours(1), ct); return "inner"; },
                async ct => { await ctx.Delay(TimeSpan.FromHours(2), ct); return "inner"; }
            ], cancellationToken: outerToken),
            async _ => { await Task.Yield(); return "outer"; }
        ]).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual("outer", winner);
        Assert.IsTrue(innerToken.IsCancellationRequested);
        Assert.IsNull(timeoutsManager.MinimumTimeout);
    }

    [TestMethod]
    public async Task WhenAny_NestedWinner_DoesNotCancelOuterSiblings()
    {
        var ctx = CreateContext(NewStates());
        var siblingGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var siblingToken = CancellationToken.None;

        var outer = ctx.WhenAny([
            async ct =>
            {
                var inner = await ctx.WhenAny([_ => Task.FromResult(1)], cancellationToken: ct);
                await siblingGate.Task;
                return inner;
            },
            async ct => { siblingToken = ct; await Task.Delay(Timeout.Infinite, ct); return 2; }
        ]);

        await Task.Delay(50);
        Assert.IsFalse(siblingToken.IsCancellationRequested);

        siblingGate.SetResult();
        Assert.AreEqual(1, await outer);
        Assert.IsTrue(siblingToken.IsCancellationRequested);
    }

    [TestMethod]
    public async Task WhenAny_DoesNotReturn_WhileALoserWaitsWithoutItsToken()
    {
        var ctx = CreateContext(NewStates());

        var whenAny = ctx.WhenAny([
            async _ => { await ctx.Delay(TimeSpan.FromHours(1)); return 1; },
            _ => Task.FromResult(2)
        ]);
        await Task.Delay(100);

        Assert.IsFalse(whenAny.IsCompleted);
    }

    [TestMethod]
    public async Task WhenAny_ThrowsWinnersException_WhenFirstToFinishFails()
    {
        var ctx = CreateContext(NewStates());
        var loserToken = CancellationToken.None;

        await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(() => ctx.WhenAny<int>([
            _ => throw new InvalidOperationException("boom"),
            async ct => { loserToken = ct; await Task.Delay(Timeout.Infinite, ct); return 2; }
        ]));

        Assert.IsTrue(loserToken.IsCancellationRequested);
    }

    [TestMethod]
    public async Task WhenAny_ReturnsStoredResult_OnReplay_WithoutRunningChildren()
    {
        var firstStates = NewStates();
        var firstRun = CreateContext(firstStates);
        var firstResult = await firstRun.WhenAny([
            async ct => { await Task.Delay(Timeout.Infinite, ct); return "loser"; },
            _ => Task.FromResult("winner")
        ]);
        Assert.AreEqual("winner", firstResult);

        var replay = CreateContext(Restart(firstStates));
        var childRan = false;
        var replayResult = await replay.WhenAny([
            _ => { childRan = true; return Task.FromResult("first"); },
            _ => { childRan = true; return Task.FromResult("second"); }
        ]);

        Assert.AreEqual("winner", replayResult);
        Assert.IsFalse(childRan);
    }

    [TestMethod]
    public async Task WhenAny_ReturnsStoredWinner_AndStartsLosersCancelled_OnReplay_WhenRestartedDuringJoin()
    {
        var firstStates = NewStates();
        var firstRun = CreateContext(firstStates);
        var loserIgnoresCancellation = new TaskCompletionSource<string>();
        _ = firstRun.WhenAny([
            _ => loserIgnoresCancellation.Task,
            async _ => { await Task.Yield(); return "winner"; }
        ]);
        await Task.Delay(50);

        var replay = CreateContext(Restart(firstStates));
        var loserStartedCancelled = false;
        var winnerRan = false;
        var replayResult = await replay.WhenAny([
            ct => { loserStartedCancelled = ct.IsCancellationRequested; return Task.FromResult("loser"); },
            _ => { winnerRan = true; return Task.FromResult("not stored"); }
        ]);

        Assert.AreEqual("winner", replayResult);
        Assert.IsTrue(loserStartedCancelled);
        Assert.IsFalse(winnerRan);
    }

    [TestMethod]
    public async Task WhenAny_ThrowsStoredWinnersException_AndStartsLosersCancelled_OnReplay_WhenRestartedDuringJoin()
    {
        var firstStates = NewStates();
        var firstRun = CreateContext(firstStates);
        var loserIgnoresCancellation = new TaskCompletionSource<int>();
        _ = firstRun.WhenAny<int>([
            _ => loserIgnoresCancellation.Task,
            async _ => { await Task.Yield(); throw new InvalidOperationException("boom"); }
        ]);
        await Task.Delay(50);

        var replay = CreateContext(Restart(firstStates));
        var loserStartedCancelled = false;
        var winnerRan = false;
        var exception = await Assert.ThrowsExactlyAsync<FatalWorkflowException<InvalidOperationException>>(
            () => replay.WhenAny([
                ct => { loserStartedCancelled = ct.IsCancellationRequested; return Task.FromResult(1); },
                _ => { winnerRan = true; return Task.FromResult(2); }
            ])
        );

        Assert.AreEqual("boom", exception.FlowErrorMessage);
        Assert.IsTrue(loserStartedCancelled);
        Assert.IsFalse(winnerRan);
    }

    [TestMethod]
    public async Task WhenAny_RunsLosersUnfinishedCaptureAgain_OnReplay_WhenRestartedDuringJoin()
    {
        var firstStates = NewStates();
        var firstRun = CreateContext(firstStates);
        var captureRuns = 0;
        var captureNeverFinishes = new TaskCompletionSource<int>();
        _ = firstRun.WhenAny([
            _ => firstRun.Capture(() => { captureRuns++; return captureNeverFinishes.Task; }),
            async _ => { await Task.Yield(); return 2; }
        ]);
        await Task.Delay(50);
        Assert.AreEqual(1, captureRuns);

        var replay = CreateContext(Restart(firstStates));
        var replayResult = await replay.WhenAny([
            _ => replay.Capture(() => { captureRuns++; return 1; }),
            _ => Task.FromResult(-1)
        ]);

        Assert.AreEqual(2, replayResult);
        Assert.AreEqual(2, captureRuns);
    }

    [TestMethod]
    public async Task WhenAny_ThrowsArgumentException_WithoutStoringIt_WhenGivenNoChildren()
    {
        var states = NewStates();
        var ctx = CreateContext(states);

        await Assert.ThrowsExactlyAsync<ArgumentException>(() => ctx.WhenAny<int>([]));

        Assert.AreEqual(0, States.DeserializeToDictionary(states.GetBytes()).Count);
    }

    [TestMethod]
    public async Task WhenAny_CancelledCaptureInLosingBranch_ThrowsOperationCanceledException_AndStoresIt()
    {
        var states = NewStates();
        var ctx = CreateContext(states);
        Exception? caught = null;
        var storedFailures = -1;

        var winner = await ctx.WhenAny([
            async ct =>
            {
                try { await ctx.Capture(async () => { await ctx.Delay(TimeSpan.FromHours(1), ct); return 1; }); }
                catch (Exception e) { caught = e; storedFailures = StoredFailures(states); }
                return 1;
            },
            async _ => { await Task.Yield(); return 2; }
        ]).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(2, winner);
        Assert.IsInstanceOfType<OperationCanceledException>(caught);
        Assert.AreEqual(1, storedFailures);
    }

    [TestMethod]
    public async Task WhenAny_NestedWhenAnyInLosingBranch_ThrowsOperationCanceledException_AndStoresIt()
    {
        var states = NewStates();
        var ctx = CreateContext(states);
        Exception? caught = null;
        var storedFailures = -1;

        var winner = await ctx.WhenAny([
            async outerToken =>
            {
                try { await ctx.WhenAny([async ct => { await ctx.Delay(TimeSpan.FromHours(1), ct); return 1; }], cancellationToken: outerToken); }
                catch (Exception e) { caught = e; storedFailures = StoredFailures(states); }
                return 1;
            },
            async _ => { await Task.Yield(); return 2; }
        ]).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(2, winner);
        Assert.IsInstanceOfType<OperationCanceledException>(caught);
        Assert.AreEqual(1, storedFailures);
    }

    [TestMethod]
    public async Task Suspend_Completes_WhileWhenAnyChildrenAreParkedInDelay()
    {
        var factory = new StateMachineFactory<object, int, int>(
            (_, _, ctx) => ctx.WhenAny([
                async ct => { await ctx.Delay(TimeSpan.FromHours(1), ct); return 1; },
                async ct => { await ctx.Delay(TimeSpan.FromHours(2), ct); return 2; }
            ])
        );
        var stm = factory.New();

        stm.Start(new object(), param: 0);
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));
        stm.ResumeAfterSuspend();

        Assert.IsFalse(stm.IsCompleted);
    }

    private static States NewStates(TimeoutsManager? timeoutsManager = null) => TestHost.NewStates(timeoutsManager).AutoSynced();

    private static int StoredFailures(States states)
        => States.DeserializeToDictionary(states.GetBytes()).Values.OfType<FatalWorkflowException>().Count();

    private static States Restart(States states)
        => TestHost.DeserializeStates(states.GetBytes()).AutoSynced();

    private static Context CreateContext(States states, Messages? messages = null)
    {
        var subflowExecutions = states.SubflowExecutions;
        // Delay waits through Messages, so every context needs one
        if (messages is null)
        {
            messages = new Messages(states, subflowExecutions, states.TimeoutsManager, () => DateTime.UtcNow);
            messages.Initialize();
        }
        var ctx = new Context(new ExecutionScope(), states, messages, subflowExecutions, utcNow: () => DateTime.UtcNow);
        ctx.Scope.SetRoot();
        subflowExecutions.Started();
        return ctx;
    }
}
