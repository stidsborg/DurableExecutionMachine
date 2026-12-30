using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using Orleans.Runtime;

namespace OrleansFlows;

/// <summary>
/// An Orleans grain whose Run method is a durable execution.
/// Orleans owns the durability: the machine's serialized bytes are the grain's state, and a reminder wakes the flow up.
/// Each call to the grain is one turn. The machine is restored from the bytes, the flow runs until every part of it waits,
/// and the machine is saved again. Orleans runs one call to a grain at a time, so two turns of the same flow do not overlap.
/// In the rare case that Orleans has the grain active twice, storage that checks the ETag rejects the write of one of them.
/// </summary>
/// <remarks>
/// A grain the flow calls must not call the flow back and wait for the answer: the flow's turn is still running,
/// so both wait for each other until the call times out.
/// </remarks>
public abstract class Flow<TStart> : Grain<FlowState>, IFlow<TStart>, IRemindable where TStart : notnull
{
    private const string ReminderName = "wake-up";
    // the shortest period Orleans allows by default
    private static readonly TimeSpan ReminderPeriod = TimeSpan.FromMinutes(1);

    private static StateMachineFactory<TStart, Unit> Factory { get; } = new();

    protected abstract Task Run(TStart message, Context ctx);

    public Task Start(TStart message)
        => State.Machine is not null || State.Completed
            ? Task.CompletedTask
            : Turn(Factory.New(RunFlow), stm => stm.Start(message));

    public Task Deliver(object message, string? idempotencyKey = null)
    {
        if (State.Completed)
            return Task.CompletedTask;
        if (State.Machine is null)
            throw new InvalidOperationException($"Flow '{this.GetPrimaryKeyString()}' has not been started");

        return Turn(Factory.Deserialize(RunFlow, State.Machine), stm =>
        {
            // delivered before the flow is resumed, so a wait for it is satisfied while replaying
            stm.DeliverMessage(message, idempotencyKey);
            stm.Resume();
        });
    }

    // a timeout has expired, or an earlier turn did not end
    public Task ReceiveReminder(string reminderName, TickStatus status)
        => State.Machine is null
            ? StopReminder()
            : Turn(Factory.Deserialize(RunFlow, State.Machine), stm => stm.Resume());

    private async Task Turn(StateMachine<TStart, Unit> stm, Action<StateMachine<TStart, Unit>> run)
    {
        // the machine only lives for the turn. disposing it stops its timer
        using var _ = stm;

        // if the turn does not end, e.g. because the silo stops, the reminder resumes the flow from what was saved last
        await SetReminder(ReminderPeriod);
        run(stm);

        while (true)
        {
            var (status, isSyncRequested) = await stm.NextQuiescenceOrSync();
            if (isSyncRequested)
            {
                await Save(stm.StartSync().States);
                stm.CompleteSync();
            }
            else if (status != StateMachineStatus.Running)
                break;
        }

        // a timeout that expires from here on does not run the flow, as its progress would be missing from the state
        await stm.Suspend();

        if (stm.IsCompleted)
        {
            await Save(machine: null, completed: true);
            await StopReminder();
            ThrowIfFailed(stm);
            return;
        }

        var (machine, resumeAt) = stm.Serialize();
        await Save(machine);
        if (resumeAt is { } at)
            await SetReminder(at - DateTime.UtcNow);
        else
            await StopReminder();
    }

    private void ThrowIfFailed(StateMachine<TStart, Unit> stm)
    {
        try
        {
            stm.Completion();
        }
        catch (FatalWorkflowException e)
        {
            throw new FlowFailedException($"Flow '{this.GetPrimaryKeyString()}' failed with {e.ErrorType.Name}: {e.Message}");
        }
    }

    private async Task Save(byte[]? machine, bool completed = false)
    {
        State = new FlowState { Machine = machine, Completed = completed };
        try
        {
            await WriteStateAsync();
        }
        catch
        {
            // the grain's State is now ahead of what is stored, so the next turn must read it again, in a new activation
            DeactivateOnIdle();
            throw;
        }
    }

    // one that is already due when Orleans has stored it first comes a period later, so it is always set a little ahead
    private Task SetReminder(TimeSpan dueIn)
        => this.RegisterOrUpdateReminder(ReminderName, dueIn > TimeSpan.FromSeconds(1) ? dueIn : TimeSpan.FromSeconds(1), ReminderPeriod);

    private async Task StopReminder()
    {
        if (await this.GetReminder(ReminderName) is { } reminder)
            await this.UnregisterReminder(reminder);
    }

    private async Task<Unit> RunFlow(TStart message, Context ctx)
    {
        await Run(message, ctx);
        return new Unit();
    }
}
