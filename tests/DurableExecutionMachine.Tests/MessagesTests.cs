using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class MessagesTests
{
    private static readonly UtcNow Now = () => DateTime.UtcNow;

    [TestMethod]
    public async Task Deliver_IgnoresDuplicateIdempotencyKey_AfterRestart()
    {
        var firstStates = TestHost.NewStates();
        var firstRun = new Messages(firstStates, StartedSubflowExecutions(firstStates.SuspensionBarrier), new TimeoutsManager(), Now);
        firstRun.Initialize();
        _ = firstRun.Deliver("hello", idempotencyKey: "key");

        var restartedStates = TestHost.DeserializeStates(firstStates.GetBytes());
        var restarted = new Messages(restartedStates, StartedSubflowExecutions(restartedStates.SuspensionBarrier), new TimeoutsManager(), Now);
        restarted.Initialize();
        var duplicate = restarted.Deliver("hello", idempotencyKey: "key");

        var storedMessages = States
            .DeserializeToDictionary(restartedStates.GetBytes())
            .Keys
            .Count(id => id.Id.StartsWith("-1.0."));
        Assert.AreEqual(1, storedMessages);

        Assert.IsFalse(duplicate.IsCompleted);
        restartedStates.StartSync();
        restartedStates.CompleteSync();
        await duplicate;
    }

    [TestMethod]
    public async Task Deliver_DuplicateIdempotencyKey_CompletesOnlyAfterNextFlush()
    {
        var states = TestHost.NewStates();
        var messages = new Messages(states, StartedSubflowExecutions(states.SuspensionBarrier), new TimeoutsManager(), Now);
        messages.Initialize();
        var original = messages.Deliver("hello", idempotencyKey: "key");
        var duplicate = messages.Deliver("hello", idempotencyKey: "key");

        Assert.IsFalse(original.IsCompleted);
        Assert.IsFalse(duplicate.IsCompleted);

        states.StartSync();
        states.CompleteSync();
        await original;
        await duplicate;
    }

    [TestMethod]
    public void Deliver_StoresIdempotencyKeyCreationTime_FromUtcNow()
    {
        var createdAt = new DateTime(2026, 10, 18, 12, 0, 0, DateTimeKind.Utc);
        var states = TestHost.NewStates();
        var messages = new Messages(states, StartedSubflowExecutions(states.SuspensionBarrier), new TimeoutsManager(), utcNow: () => createdAt);
        messages.Initialize();
        _ = messages.Deliver("hello", idempotencyKey: "key");

        var stored = States.DeserializeToDictionary(states.GetBytes());

        Assert.AreEqual("key", stored[new ExecutionScopeId("-1.1.0.0")]);
        Assert.AreEqual(createdAt.Ticks, stored[new ExecutionScopeId("-1.1.0.1")]);
    }

    [TestMethod]
    public async Task Deliver_SkipsMessage_WhenFilterThrows()
    {
        var states = TestHost.NewStates();
        var messages = new Messages(states, StartedSubflowExecutions(states.SuspensionBarrier), new TimeoutsManager(), Now);
        messages.Initialize();
        var messageId = new ExecutionScopeId("0");
        var subscription = messages.Subscribe(
            filter: m => int.Parse((string) m) > 0,
            messageId,
            timeoutId: messageId.CreateChild(0),
            timeout: null
        );

        _ = messages.Deliver("not a number", idempotencyKey: null);
        _ = messages.Deliver("5", idempotencyKey: null);

        Assert.AreEqual("5", await subscription.WaitAsync(TimeSpan.FromSeconds(5)));
        var inbox = States
            .DeserializeToDictionary(states.GetBytes())
            .Where(kv => kv.Key.Id.StartsWith("-1.0."))
            .Select(kv => kv.Value)
            .ToList();
        CollectionAssert.AreEqual(new object[] { "not a number" }, inbox);
    }

    [TestMethod]
    public void Deliver_StoresMessage_WithoutFlushing()
    {
        var states = TestHost.NewStates();
        var messages = new Messages(states, StartedSubflowExecutions(states.SuspensionBarrier), new TimeoutsManager(), Now);
        messages.Initialize();

        var flushed = messages.Deliver("hello", idempotencyKey: null);

        var restartedStates = TestHost.DeserializeStates(states.GetBytes());
        var inbox = States
            .DeserializeToDictionary(restartedStates.GetBytes())
            .Where(kv => kv.Key.Id.StartsWith("-1.0."))
            .Select(kv => kv.Value)
            .ToList();
        CollectionAssert.AreEqual(new object[] { "hello" }, inbox);
        Assert.IsFalse(states.IsFlushRequested);
        Assert.IsFalse(flushed.IsCompleted);
    }

    [TestMethod]
    public void Deliver_IgnoresDuplicateIdempotencyKey()
    {
        var states = TestHost.NewStates();
        var messages = new Messages(states, StartedSubflowExecutions(states.SuspensionBarrier), new TimeoutsManager(), Now);
        messages.Initialize();

        _ = messages.Deliver("hello", idempotencyKey: "key");
        _ = messages.Deliver("hello", idempotencyKey: "key");

        var storedMessages = States
            .DeserializeToDictionary(states.GetBytes())
            .Keys
            .Count(id => id.Id.StartsWith("-1.0."));
        Assert.AreEqual(1, storedMessages);
    }

    [TestMethod]
    public async Task Deliver_WhileSuspended_IsReceivedByLaterWait()
    {
        var states = TestHost.NewStates();
        var suspensionBarrier = states.SuspensionBarrier;
        // no subflow yet: the later wait's subflow is started once the suspension is released
        var messages = new Messages(states, suspensionBarrier.SubflowExecutions, new TimeoutsManager(), Now);
        messages.Initialize();

        suspensionBarrier.RequestSuspension();
        await suspensionBarrier.WaitForAllSuspended().WaitAsync(TimeSpan.FromSeconds(5));
        _ = messages.Deliver("hello", idempotencyKey: null);
        suspensionBarrier.Release();

        suspensionBarrier.SubflowExecutions.Started();
        var messageId = new ExecutionScopeId("0");
        var subscription = messages.Subscribe(filter: _ => true, messageId, timeoutId: messageId.CreateChild(0), timeout: null);

        Assert.AreEqual("hello", await subscription.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task Deliver_WhileSuspended_IsReceivedByWaitingFlow_WhichContinuesOnResume()
    {
        var stm = NewReceivingStateMachine();
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        stm.Start(received, "param");
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        _ = stm.DeliverMessage("hello");

        var stored = States.DeserializeToDictionary(stm.Serialize().States);
        Assert.IsFalse(stored.Keys.Any(id => id.Id.StartsWith("-1.0.")), "the message should have left the inbox");
        Assert.IsTrue(stored.Values.Contains("hello"), "the message should be stored for the wait");
        Assert.IsFalse(received.Task.IsCompleted);

        stm.ResumeAfterSuspend();
        Assert.AreEqual("hello", await received.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task Deliver_IsReceivedByWaitingFlow_WhenRunning()
    {
        var stm = NewReceivingStateMachine();
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        stm.Start(received, "param");
        // the flow is waiting for the message once every subflow is suspended
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));
        stm.ResumeAfterSuspend();

        _ = stm.DeliverMessage("hello");

        Assert.AreEqual("hello", await received.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    private static StateMachine<TaskCompletionSource<string>, string, string> NewReceivingStateMachine()
        => new StateMachineFactory<TaskCompletionSource<string>, string, string>(
            startFlow: async (received, _, ctx) =>
            {
                var message = await ctx.Message<string>();
                received.SetResult(message);
                return message;
            }
        ).New();

    [TestMethod]
    public async Task Subscribe_PrefersMessageInInbox_OverExpiredTimeout()
    {
        for (var i = 0; i < 1_000; i++)
        {
            var (_, _, states, messages) = NewMessages();
            _ = messages.Deliver("hello", idempotencyKey: null);

            var messageId = new ExecutionScopeId("0");
            var timeoutId = messageId.CreateChild(0);
            var subscription = messages.Subscribe(filter: _ => true, messageId, timeoutId, timeout: DateTime.UtcNow.AddMinutes(-1));

            Assert.AreEqual("hello", await subscription.WaitAsync(TimeSpan.FromSeconds(5)));
            var stored = States.DeserializeToDictionary(states.GetBytes());
            Assert.AreEqual("hello", stored[messageId]);
        }
    }

    [TestMethod]
    public async Task Subscribe_LeavesNoTimeoutRegistered_WhenMessageIsDeliveredConcurrently()
    {
        for (var i = 0; i < 1_000; i++)
        {
            var (timeoutsManager, _, _, messages) = NewMessages();
            var messageId = new ExecutionScopeId("0");

            var subscription = Task.Run(() => messages.Subscribe(filter: _ => true, messageId, timeoutId: messageId.CreateChild(0), timeout: DateTime.UtcNow.AddHours(1)));
            _ = Task.Run(() => messages.Deliver("hello", idempotencyKey: null));

            Assert.AreEqual("hello", await subscription.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.IsNull(timeoutsManager.MinimumTimeout);
        }
    }

    [TestMethod]
    public async Task Subscribe_ReturnsNull_AndStoresNull_WhenTimeoutFires()
    {
        var (timeoutsManager, _, states, messages) = NewMessages();
        var messageId = new ExecutionScopeId("0");

        var subscription = messages.Subscribe(filter: _ => true, messageId, timeoutId: messageId.CreateChild(0), timeout: DateTime.UtcNow.AddMinutes(-1));

        Assert.IsNull(await subscription.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.IsNull(timeoutsManager.MinimumTimeout);
        var stored = States.DeserializeToDictionary(states.GetBytes());
        Assert.IsTrue(stored.ContainsKey(messageId));
        Assert.IsNull(stored[messageId]);
    }

    [TestMethod]
    public async Task Subscribe_ReceivesMessage_DeliveredAfterTimeoutFired_BeforeTheWaitRunsAgain()
    {
        var (timeoutsManager, suspensionBarrier, states, messages) = NewMessages();
        var messageId = new ExecutionScopeId("0");
        suspensionBarrier.RequestSuspension();

        var subscription = messages.Subscribe(filter: _ => true, messageId, timeoutId: messageId.CreateChild(0), timeout: DateTime.UtcNow.AddMinutes(-1));
        timeoutsManager.NotifyExpiredTimeouts();
        _ = messages.Deliver("hello", idempotencyKey: null);
        suspensionBarrier.Release();

        Assert.AreEqual("hello", await subscription.WaitAsync(TimeSpan.FromSeconds(5)));
        var stored = States.DeserializeToDictionary(states.GetBytes());
        Assert.AreEqual("hello", stored[messageId]);
    }

    private static (TimeoutsManager, SuspensionBarrier, States, Messages) NewMessages()
    {
        var timeoutsManager = new TimeoutsManager();
        var states = TestHost.NewStates(timeoutsManager);
        var suspensionBarrier = states.SuspensionBarrier;
        var messages = new Messages(states, StartedSubflowExecutions(suspensionBarrier), timeoutsManager, Now);
        messages.Initialize();
        return (timeoutsManager, suspensionBarrier, states, messages);
    }

    // Subscribe needs a current subflow, which a state machine starts for the flow.
    // started in the barrier's own SubflowExecutions, so the barrier counts it, as in a state machine.
    // set here, outside an async method, so it stays current in the calling test
    private static SubflowExecutions StartedSubflowExecutions(SuspensionBarrier suspensionBarrier)
    {
        var subflowExecutions = suspensionBarrier.SubflowExecutions;
        subflowExecutions.Started();
        return subflowExecutions;
    }
}
