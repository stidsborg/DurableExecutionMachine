using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Hosting;

public class StateMachineFactory<TParam, TResult> where TParam : notnull
{
    public StateMachine<TParam, TResult> New(Func<TParam, Context, Task<TResult>> startFlow)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, hostBridge);
        return new StateMachine<TParam, TResult>(
            startFlow, new States(subflowExecutions, timeoutsManager, hostBridge), subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow);
    }

    public StateMachine<TParam, TResult> Deserialize(Func<TParam, Context, Task<TResult>> startFlow, byte[] bytes)
    {
        var timeoutsManager = new TimeoutsManager();
        var hostBridge = new HostBridge();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, hostBridge);
        var states = States.Deserialize(bytes, subflowExecutions, timeoutsManager, hostBridge);
        return new StateMachine<TParam, TResult>(
            startFlow, states, subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow
        );
    }
}