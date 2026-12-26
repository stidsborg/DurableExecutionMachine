using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Serialization;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Hosting;

/// <param name="serializer">
/// Serializes the flow's values in the machine's state, by default as JSON. A state must be deserialized with the serializer it was serialized with.
/// </param>
public class StateMachineFactory<TParam, TResult>(ISerializer? serializer = null) where TParam : notnull
{
    private readonly ISerializer _serializer = serializer ?? DefaultSerializer.Instance;

    public StateMachine<TParam, TResult> New(Func<TParam, Context, Task<TResult>> flow)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, hostBridge);
        return new StateMachine<TParam, TResult>(
            flow, new States(subflowExecutions, timeoutsManager, hostBridge, _serializer), subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow);
    }

    public StateMachine<TParam, TResult> Deserialize(Func<TParam, Context, Task<TResult>> flow, byte[] bytes)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, hostBridge);
        var states = States.Deserialize(bytes, subflowExecutions, timeoutsManager, hostBridge, _serializer);
        return new StateMachine<TParam, TResult>(
            flow, states, subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow
        );
    }
}