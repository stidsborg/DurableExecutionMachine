using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Hosting;

public class StateMachine<TFlow, TParam, TResult> : IDisposable where TParam : notnull
{
    private readonly Func<TFlow, TParam, Context, Task<TResult>> _startFlow;
    private readonly States _states;
    private readonly SubflowExecutions _subflowExecutions;
    private readonly TimeoutsManager _timeoutsManager;
    // completed once the host is done with the machine. nothing inside the machine knows about it: the host's calls are stopped here, as are
    // the timeouts, so no sync, message, release or timeout reaches a waiting subflow. a delivery waiting for a sync fails (see FailWhenDisposed)
    private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool IsDisposed => _disposed.Task.IsCompleted;
    
    private TFlow _flow;
    private Task<TResult> _flowTask;
    private readonly ExecutionScopeId _paramId = ExecutionScopeId.Root.CreateChild(-2);

    internal Context Context { get; }

    internal StateMachine(
        Func<TFlow, TParam, Context, Task<TResult>> startFlow,
        States states,
        SubflowExecutions subflowExecutions,
        TimeoutsManager timeoutsManager,
        UtcNow utcNow)
    {
        _startFlow = startFlow;
        _states = states;
        _timeoutsManager = timeoutsManager;
        _subflowExecutions = subflowExecutions;
        Context = CreateContext(states, _subflowExecutions, timeoutsManager, utcNow);
    }

    private static Context CreateContext(States states, SubflowExecutions subflowExecutions, TimeoutsManager timeoutsManager, UtcNow utcNow)
    {
        var messages = new Messages(states, subflowExecutions, timeoutsManager, utcNow);
        messages.Initialize();
        return new Context(new ExecutionScope(), states, messages, subflowExecutions, utcNow);
    }
    
    //can this work with multiple threads?
    public bool IsCompleted => _flowTask.IsCompleted;
    public TResult Completion() => _flowTask.Result;

    /// <summary>
    /// <see cref="StateMachineStatus.Completed"/> once the flow has returned or thrown, otherwise <see cref="StateMachineStatus.Quiescent"/>
    /// when no subflow is running (see <see cref="Quiescence"/>), otherwise <see cref="StateMachineStatus.Running"/>.
    /// </summary>
    public StateMachineStatus Status
    {
        get
        {
            // completed once the root subflow is gone: it signals quiescence when it is removed, which is before the flow's task completes
            if (_flowTask is { } flowTask && (flowTask.IsCompleted || _subflowExecutions.Total == 0))
                return StateMachineStatus.Completed;

            return _subflowExecutions.AllSuspended ? StateMachineStatus.Quiescent : StateMachineStatus.Running;
        }
    }
    
    public void Start(TFlow flow, TParam param)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        ArgumentNullException.ThrowIfNull(param);

        _states.SetState(_paramId, param, typeof(TParam), removeDescendants: false);
        _flowTask = RunFlow(flow, param);
    }

    public async Task Suspend()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        _subflowExecutions.RequestSuspension();
        await _subflowExecutions.WaitForAllSuspended();
    }

    /// <summary>
    /// Completes when no subflow is running, i.e. every subflow is waiting or done. Unlike <see cref="Suspend"/>, nothing is held:
    /// a subflow that is woken afterwards runs again.
    /// </summary>
    public Task Quiescence() => _subflowExecutions.WaitForAllSuspended();

    /// <summary>
    /// Completes when no subflow is running (see <see cref="Quiescence"/>) or a sync is requested that the last started sync doesn't cover.
    /// Completes at once if either already holds.
    /// The host calls it repeatedly: on a sync request it syncs (<see cref="StartSync"/>, persist, <see cref="CompleteSync"/>),
    /// and it stops once the status is not <see cref="StateMachineStatus.Running"/> and no sync is requested.
    /// A subflow waiting for a sync counts as running, so it holds back quiescence until the host syncs.
    /// The result holds <see cref="Status"/> and <see cref="IsSyncRequested"/> as read when it completes, so a subflow woken in the meantime
    /// may already have made the status <see cref="StateMachineStatus.Running"/>.
    /// </summary>
    public async Task<StatusAndSync> NextQuiescenceOrSync()
    {
        await Task.WhenAny(Quiescence(), _states.FlushRequested());
        return new StatusAndSync(Status, IsSyncRequested);
    }

    /// <summary>
    /// True while a sync is requested that the last started sync doesn't cover, i.e. when the sync half of <see cref="NextQuiescenceOrSync"/> holds.
    /// </summary>
    public bool IsSyncRequested => _states.IsFlushRequested;

    /// <summary>
    /// Starts a sync: returns the snapshot for the host to persist, which covers every sync requested so far.
    /// A flow that requested a sync (a <c>Capture</c> with <c>flush: true</c>) continues once the host calls <see cref="CompleteSync"/>.
    /// The host calls <see cref="StartSync"/> and <see cref="CompleteSync"/> alternately and never concurrently.
    /// </summary>
    public SerializedStateMachine StartSync()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        return _states.StartSync();
    }

    /// <summary>
    /// The snapshot returned by the last <see cref="StartSync"/> is persisted: the subflows and deliveries waiting for it continue.
    /// </summary>
    public void CompleteSync()
    {
        // a late one must not wake the subflows
        if (!IsDisposed)
            _states.CompleteSync();
    }

    /// <summary>
    /// The host is done with the machine, e.g. at the end of its turn or when it could not persist a snapshot, and can no longer affect it:
    /// <see cref="Start"/>, <see cref="Resume"/>, <see cref="Suspend"/>, <see cref="ResumeAfterSuspend"/> and <see cref="StartSync"/> fail with an
    /// <see cref="ObjectDisposedException"/>, <see cref="CompleteSync"/> does nothing, and timeouts no longer fire.
    /// The tasks returned by <see cref="DeliverMessage"/> that are still waiting for a sync fail too, as does a later delivery, which adds nothing.
    /// The flow does not see the disposal: a subflow at a wait, also one for a flush, never continues, so its finally blocks don't run.
    /// Flow code that is running is not stopped, but continues until its next wait. To avoid that, <see cref="Suspend"/> the machine first.
    /// A subflow waiting for a flush still counts as running, so <see cref="NextQuiescenceOrSync"/> and <see cref="Quiescence"/> might
    /// never complete: the host stops waiting for them before it disposes the machine.
    /// Like <see cref="StartSync"/> and <see cref="CompleteSync"/>, it is not called concurrently with them.
    /// </summary>
    public void Dispose()
    {
        _disposed.TrySetResult();
        _timeoutsManager.Dispose();
    }

    public void ResumeAfterSuspend()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        _subflowExecutions.Release();
    }

    public void Resume(TFlow flow)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (!_states.TryGet<TParam>(_paramId, out var param))
            throw new InvalidOperationException("No stored parameter found - did you mean to call Start(flow, param) to begin a new execution?");

        _flowTask = RunFlow(flow, param);
    }
    
    /// <summary>
    /// When it returns, the message is part of the machine's state, so every later <see cref="StartSync"/> and <see cref="Serialize"/> contains it,
    /// either in the inbox or at the wait it was handed to.
    /// The returned task completes when a sync that started after this call completes, so the caller may then release what the message
    /// depends on (e.g. ack it). The delivery does not request a sync: the caller may ignore the task and persist the state itself.
    /// It also delivers to a suspended machine: a waiting flow receives the message, but only continues when the machine is resumed.
    /// A message with an idempotency key that was already delivered is ignored, but its task still waits for the next sync,
    /// as the original delivery might not have been synced yet.
    /// The task fails with an <see cref="ObjectDisposedException"/> if the machine is disposed before that sync completes (see <see cref="Dispose"/>).
    /// The message might still have been persisted, so the caller should not ack it but deliver it again to a resumed machine,
    /// with an idempotency key to have it ignored if it was.
    /// </summary>
    public Task DeliverMessage(object message, string? idempotencyKey = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (IsDisposed)
            return Task.FromException(new ObjectDisposedException(GetType().FullName));

        return FailWhenDisposed(Context.Messages.Deliver(message, idempotencyKey));
    }

    // the wait for the sync is the caller's, not the machine's, so a disposal ends it
    private async Task FailWhenDisposed(Task synced)
    {
        if (await Task.WhenAny(synced, _disposed.Task) != synced)
            throw new ObjectDisposedException(GetType().FullName);
    }

    public SerializedStateMachine Serialize() => _states.Serialize();

    public void SetState(string id, byte[]  bytes)
    {
        
    }
    
    public void RemoveState(string id)
    {
    }
    
    private async Task<TResult> RunFlow(TFlow flow, TParam param)
    {
        var subflow = _subflowExecutions.Started();
        Context.Scope.SetRoot();
        try
        {
            return await _startFlow(flow, param, Context);
        }
        finally
        {
            _subflowExecutions.Completed(subflow);
        }
    }
}