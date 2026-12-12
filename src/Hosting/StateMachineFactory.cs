using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Hosting;

public class StateMachineFactory<TFlow, TParam, TResult>(
    Func<TFlow, TParam, Context, Task<TResult>> startFlow) where TParam : notnull
{
    public StateMachine<TFlow, TParam, TResult> New()
    {
        var timeoutsManager = new TimeoutsManager();
        var syncBarrier = new SyncBarrier();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, syncBarrier);
        return new StateMachine<TFlow, TParam, TResult>(
            startFlow, new States(subflowExecutions, timeoutsManager, syncBarrier), subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow);
    }
    
    public StateMachine<TFlow, TParam, TResult> New(Func<TFlow, TParam, Context, Task<TResult>> startFlow)
    {
        var timeoutsManager = new TimeoutsManager();
        var syncBarrier = new SyncBarrier();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, syncBarrier);
        return new StateMachine<TFlow, TParam, TResult>(
            startFlow, new States(subflowExecutions, timeoutsManager, syncBarrier), subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow);
    }

    public StateMachine<TFlow, TParam, TResult> Deserialize(byte[] bytes)
    {
        var timeoutsManager = new TimeoutsManager();
        var syncBarrier = new SyncBarrier();
        var subflowExecutions = new SubflowExecutions(timeoutsManager, syncBarrier);
        var states = States.Deserialize(bytes, subflowExecutions, timeoutsManager, syncBarrier);
        return new StateMachine<TFlow, TParam, TResult>(
            startFlow, states, subflowExecutions, timeoutsManager, utcNow: () => DateTime.UtcNow
        );
    }
}