using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Serialization;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Tests;

// stands in for a host that persists nothing: it completes each requested sync at once
internal static class TestHost
{
    // the host loop: syncs on each request and returns once no subflow is running
    public static async Task<StateMachineStatus> RunUntilQuiescent<TParam, TResult>(StateMachine<TParam, TResult> stm)
        where TParam : notnull
    {
        while (true)
        {
            var (status, syncRequested) = await stm.NextQuiescenceOrSync();
            if (syncRequested)
            {
                stm.StartSync();
                stm.CompleteSync();
            }
            else if (status != StateMachineStatus.Running)
                return status;
        }
    }

    // a bare States wired as StateMachineFactory wires one: its SubflowExecutions share its TimeoutsManager and HostBridge
    public static States NewStates(TimeoutsManager? timeoutsManager = null)
    {
        timeoutsManager ??= new TimeoutsManager();
        var hostBridge = new HostBridge();
        return new States(new SubflowExecutions(timeoutsManager, hostBridge), timeoutsManager, hostBridge, DefaultSerializer.Instance);
    }

    // as NewStates, restored from the bytes of an earlier run
    public static States DeserializeStates(byte[] bytes)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        return States.Deserialize(bytes, new SubflowExecutions(timeoutsManager, hostBridge), timeoutsManager, hostBridge, DefaultSerializer.Instance);
    }

    // for tests that drive a bare States: syncs in the background whenever a sync is requested, for as long as the states live
    public static States AutoSynced(this States states, Action? onSync = null)
    {
        _ = SyncOnRequest(states, onSync);
        return states;
    }

    private static async Task SyncOnRequest(States states, Action? onSync)
    {
        while (true)
        {
            await states.FlushRequested();
            states.StartSync();
            onSync?.Invoke();
            states.CompleteSync();
        }
    }
}
