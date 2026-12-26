using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Hosting;

public class StateMachineFactory<TFlow, TParam, TResult> where TFlow : IFlow<TParam, TResult> where TParam : notnull
{
    public StateMachine<TFlow, TParam, TResult> New(TFlow flow)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, hostBridge);
        return new StateMachine<TFlow, TParam, TResult>(
            flow, new States(subflowExecutions, timeoutsManager, hostBridge), subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow);
    }

    public StateMachine<TFlow, TParam, TResult> Deserialize(TFlow flow, byte[] bytes)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, hostBridge);
        var states = States.Deserialize(bytes, subflowExecutions, timeoutsManager, hostBridge);
        return new StateMachine<TFlow, TParam, TResult>(
            flow, states, subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow
        );
    }
}