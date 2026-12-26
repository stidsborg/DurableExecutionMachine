using System.Runtime.ExceptionServices;
using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Transports.Local;

namespace Dormouse;

/// <summary>
/// A Wolverine saga whose Run method is a durable execution.
/// Wolverine owns the durability: the saga's only state is the machine's serialized bytes and its next wake-up, and Wolverine stores them
/// when the handler returns.
/// Each message is one turn. The machine is restored from the bytes, the message is delivered, the flow runs until every part of it
/// waits for a message that has not arrived, and the machine is serialized back onto the saga.
/// A turn also ends at a sync point, as the state is only persisted when the handler returns: the snapshot is put on the saga and the flow
/// sends itself a <see cref="Continue{T1}"/>, which is committed with it. The next turn runs on from the committed state.
/// </summary>
/// <remarks>
/// The machine is gone between turns, and its timer with it. So a turn that ends while the flow waits with a timeout schedules a
/// <see cref="Continue{T1}"/> for when the timeout expires, which is also committed with the state. It does not if one that is on its way comes
/// in time (see <see cref="WakeUpAt"/>).
/// Two turns of the same flow must not overlap, as both would run on from the same state: progress would be lost and side effects repeated.
/// <see cref="FlowExtensions.UseFlows"/> ensures it within one node, and makes the queues of the flow's messages durable, so they are stored with the state.
/// </remarks>
public abstract class Flow<T1> : Saga where T1 : notnull
{
    // Wolverine's saga storage requires a non-null identity, and it does not assign one when it creates the saga
    public string? Id { get; set; }

    // the serialized machine
    public byte[]? State { get; set; }

    // when the scheduled Continue that comes first is due, or null if none is on its way. in ticks, as a database may round a DateTime,
    // and the Continue would then not be recognized when it arrives
    public long? WakeUpAt { get; set; }

    private IMessageContext? _bus;

    // the context of the message being handled. messages published with it are sent when the handler succeeds, so they are committed with the state
    private IMessageContext Bus
        => _bus ?? throw new InvalidOperationException($"Flow '{Id}' has no message context: it is only set while a message is being handled");

    // how the flow of a turn ended. each turn has its own, as a turn that ends at a sync point leaves its machine behind,
    // and the flow in it may still end after the next turn has started
    private sealed class Outcome
    {
        public bool Completed;
        public ExceptionDispatchInfo? Failure;
    }

    private Outcome _outcome = new();

    protected abstract Task Run(T1 message, Context ctx);

    /// <summary>
    /// Sends a message once: from a capture, as one sent outside of a capture would be sent again on every replay.
    /// The message is stored together with the state, so a crash does not lose it. If its own queue is in memory, it is therefore handled
    /// on <see cref="FlowExtensions.OutgoingQueue"/> instead, without the settings of its own queue.
    /// </summary>
    protected Task Publish<T>(Context ctx, T message) where T : notnull
    {
        // checked outside of the capture, as a failure in it is stored: the flow would still fail once the application is corrected
        if (message is ISendMyself)
            throw new ArgumentException($"'{message.GetType()}' decides itself how it is sent, so a flow cannot ensure that it is stored", nameof(message));

        var destinations = Bus.PreviewSubscriptions(message).Select(envelope => envelope.Destination!).ToList();
        if (destinations.Find(IsInMemory) is { } inMemory && HasHandlersTiedToQueues(message.GetType()))
            throw new InvalidOperationException(
                $"'{message.GetType()}' would be lost in a crash: its handlers are tied to their queues, and '{inMemory}' is in memory. Make it durable with UseDurableInbox()");

        return ctx.Capture(async () =>
        {
            if (!destinations.Any(IsInMemory))
            {
                await Bus.PublishAsync(message);
                return;
            }

            foreach (var destination in destinations)
            {
                var endpoint = IsInMemory(destination) ? Bus.EndpointFor(FlowExtensions.OutgoingQueue) : Bus.EndpointFor(destination);
                await endpoint.SendAsync(message);
            }
        });
    }

    private bool IsInMemory(Uri destination)
        => ((MessageBus)Bus).Runtime.Endpoints.GetOrBuildSendingAgent(destination) is { IsDurable: false, Endpoint: LocalQueue };

    // such a handler is not found on another queue
    private bool HasHandlersTiedToQueues(Type message)
        => ((WolverineRuntime)((MessageBus)Bus).Runtime).Handlers.ChainFor(message)?.ByEndpoint.Any() == true;

    // called both when no saga exists for the id and when one does, so the message either starts the flow or is delivered to it
    public Task StartOrHandle(T1 message, string sagaId, IMessageContext bus)
    {
        Id = sagaId;
        return State is null
            ? Turn(bus, Factory.New(), stm => stm.Start(this, message))
            : Deliver(message, bus);
    }

    protected Task Deliver(object message, IMessageContext bus)
        => Turn(bus, Factory.Deserialize(State!), stm =>
        {
            // delivered before the flow is resumed, so a wait for it is satisfied while replaying instead of being woken up afterwards.
            // the envelope id makes a redelivered message a duplicate. Wolverine persists the state, so the turn does not wait
            // for the delivery to be synced, which fails once the turn disposes the machine
            stm.DeliverMessage(message, idempotencyKey: bus.Envelope?.Id.ToString());
            stm.Resume(this);
        });

    public Task Handle(Continue<T1> message, IMessageContext bus)
    {
        // recognized by its time, as it can arrive a little early: the turn then has to schedule another for the same timeout.
        // an earlier or later one is left over, or was sent at a sync point, and the one remembered is still on its way
        if (message.WakeUpAt is not null && message.WakeUpAt == WakeUpAt)
            WakeUpAt = null;

        return Turn(bus, Factory.Deserialize(State!), stm => stm.Resume(this));
    }

    private async Task Turn(IMessageContext bus, StateMachine<Flow<T1>, T1, Unit> stm, Action<StateMachine<Flow<T1>, T1, Unit>> run)
    {
        _bus = bus;
        var outcome = _outcome = new Outcome();
        // the turn owns the machine and disposes it when it ends, also when it fails, so the machine's timer stops
        using var _ = stm;
        try
        {
            run(stm);
            await stm.NextQuiescenceOrSync();
            // the turn ends here, also when the flow asks for a sync: the parts of it still running go on to their next wait or sync first,
            // so the snapshot contains their progress
            await stm.Suspend();
        }
        finally
        {
            _bus = null;
        }

        // the machine is disposed while suspended, so nothing in it runs after the state has been taken
        outcome.Failure?.Throw();
        if (outcome.Completed)
        {
            MarkCompleted();
            return;
        }

        // a sync is never completed in this machine: it is done when Wolverine commits the state, i.e. when the handler returns.
        // the flow then runs on in the next turn, from the committed state, as resumeAt is now while a sync is pending
        (State, var resumeAt) = stm.Serialize();
        if (resumeAt <= DateTime.UtcNow)
            await bus.PublishAsync(new Continue<T1>(Id!));
        else if (resumeAt is { } at)
            await ScheduleWakeUp(at, bus);
    }

    // does nothing if a Continue that comes in time is on its way. were one scheduled by every turn, they would add up: each is a turn itself,
    // so every message the flow has received would cost it a turn at each later timeout
    private async Task ScheduleWakeUp(DateTime at, IMessageContext bus)
    {
        // one that is overdue may be lost, so it is not relied on. if it still arrives, it finds nothing to do
        var isOnItsWay = WakeUpAt > DateTime.UtcNow.Ticks;
        if (isOnItsWay && WakeUpAt <= at.Ticks)
            return;

        await bus.ScheduleAsync(new Continue<T1>(Id!, at.Ticks), at);
        WakeUpAt = at.Ticks;
    }

    private static StateMachineFactory<Flow<T1>, T1, Unit> Factory { get; } = new(
        startFlow: (flow, message, ctx) => flow.RunToEnd(message, ctx)
    );

    // records how the flow ended before the machine counts it as suspended, so the turn sees it as soon as the suspension completes.
    // the outcome is taken when the flow starts, which is inside the turn's Start or Resume
    private async Task<Unit> RunToEnd(T1 message, Context ctx)
    {
        var outcome = _outcome;
        try
        {
            await Run(message, ctx);
            outcome.Completed = true;
        }
        catch (Exception e)
        {
            outcome.Failure = ExceptionDispatchInfo.Capture(e);
        }

        return new Unit();
    }
}

public abstract class Flow<T1, T2> : Flow<T1> where T1 : notnull
{
    public Task Handle(T2 message, IMessageContext bus) => Deliver(message!, bus);
}

public abstract class Flow<T1, T2, T3> : Flow<T1, T2> where T1 : notnull
{
    public Task Handle(T3 message, IMessageContext bus) => Deliver(message!, bus);
}

public abstract class Flow<T1, T2, T3, T4> : Flow<T1, T2, T3> where T1 : notnull
{
    public Task Handle(T4 message, IMessageContext bus) => Deliver(message!, bus);
}

public abstract class Flow<T1, T2, T3, T4, T5> : Flow<T1, T2, T3, T4> where T1 : notnull
{
    public Task Handle(T5 message, IMessageContext bus) => Deliver(message!, bus);
}
