using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;
using DurableExecutionMachine.Utils;

namespace DurableExecutionMachine.Hosting;

public class StateMachine<TParam, TResult> : IDisposable where TParam : notnull
{
    private readonly Func<TParam, Context, Task<TResult>> _flow;
    private readonly States _states;
    private readonly SubflowExecutions _subflowExecutions;
    private readonly TimeoutsManager _timeoutsManager;
    // completed once the host is done with the machine. nothing inside the machine knows about it: the host's calls are stopped here, as are
    // the timeouts, so no sync, message, release or timeout reaches a waiting subflow. a delivery waiting for a sync fails (see FailWhenDisposed)
    private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool IsDisposed => _disposed.Task.IsCompleted;

    private Task<TResult>? _flowTask;
    private readonly ExecutionScopeId _paramId = ExecutionScopeId.Root.CreateChild(-2);

    internal Context Context { get; }

    internal StateMachine(
        Func<TParam, Context, Task<TResult>> flow,
        States states,
        SubflowExecutions subflowExecutions,
        TimeoutsManager timeoutsManager,
        UtcNow utcNow)
    {
        _flow = flow;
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
    public bool IsCompleted => _flowTask?.IsCompleted ?? false;

    /// <summary>
    /// The flow's result. If the flow threw, it throws a <see cref="FatalWorkflowException"/> for the flow's exception, also for a cancellation.
    /// If that is one already, e.g. from a failed <c>Capture</c>, it is thrown as it is.
    /// Throws an <see cref="InvalidOperationException"/> if the flow has not been started.
    /// </summary>
    public TResult Completion()
    {
        if (_flowTask == null)
            throw new InvalidOperationException("The flow has not been started - call Start or Resume first");

        try
        {
            return _flowTask.GetAwaiter().GetResult();
        }
        catch (Exception e) when (e is not FatalWorkflowException)
        {
            throw FatalWorkflowException.CreateNonGeneric(e);
        }
    }

    /// <summary>
    /// <see cref="StateMachineStatus.Completed"/> once the flow has returned or thrown, otherwise <see cref="StateMachineStatus.Quiescent"/>
    /// when no subflow is running (see <see cref="Quiescence"/>), otherwise <see cref="StateMachineStatus.Running"/>.
    /// </summary>
    public StateMachineStatus Status
    {
        get
        {
            if (_flowTask is { IsCompleted: true })
                return StateMachineStatus.Completed;

            return _subflowExecutions.AllSuspended ? StateMachineStatus.Quiescent : StateMachineStatus.Running;
        }
    }
    
    public void Start(TParam param)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        ArgumentNullException.ThrowIfNull(param);

        _states.SetState(_paramId, param, typeof(TParam), removeDescendants: false);
        _ = RunFlow(param);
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
    /// A subflow waiting for a sync counts as running, so it holds back quiescence until the host syncs, unless a suspension is requested.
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
    /// A flow that requested a sync (a <c>Capture</c>, <c>Message</c> or <c>Delay</c> with <c>flush: true</c>) continues once the host calls <see cref="CompleteSync"/>.
    /// The host calls <see cref="StartSync"/> and <see cref="CompleteSync"/> alternately and never concurrently.
    /// </summary>
    public SerializedStateMachine StartSync()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        return _states.StartSync();
    }

    /// <summary>
    /// The snapshot returned by the last <see cref="StartSync"/> is persisted: the subflows and deliveries waiting for it continue.
    /// During a suspension the subflows are held until <see cref="ResumeAfterSuspend"/>.
    /// </summary>
    public void CompleteSync()
    {
        // a late one must not wake the subflows
        if (!IsDisposed)
            _states.CompleteSync();
    }

    /// <summary>
    /// The host is done with the machine, e.g. at the end of its turn or when it could not persist a snapshot, and can no longer affect it:
    /// <see cref="Start"/>, <see cref="Resume"/>, <see cref="Suspend"/>, <see cref="ResumeAfterSuspend"/>, <see cref="StartSync"/> and
    /// <see cref="DeliverMessage"/> fail with an <see cref="ObjectDisposedException"/>, <see cref="CompleteSync"/> does nothing, and timeouts no longer fire.
    /// A <see cref="Delivery.Synced"/> that is still waiting for a sync fails too.
    /// The flow does not see the disposal: a subflow at a wait, also one for a flush, never continues, so its finally blocks don't run.
    /// Flow code that is running is not stopped, but continues until its next wait. To avoid that, <see cref="Suspend"/> the machine first.
    /// Unless a suspension is requested, a subflow waiting for a flush still counts as running, so <see cref="NextQuiescenceOrSync"/> and <see cref="Quiescence"/> might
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

    public void Resume()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (!_states.TryGet<TParam>(_paramId, out var param))
            throw new InvalidOperationException("No stored parameter found - did you mean to call Start(param) to begin a new execution?");

        _ = RunFlow(param);
    }
    
    /// <summary>
    /// When it returns, the message is part of the machine's state, so every later <see cref="StartSync"/> and <see cref="Serialize"/> contains it,
    /// either in the inbox or at the wait it was handed to. In the latter case the waiting subflow is ready, so it counts as running until its
    /// next wait, unless a suspension holds it. Whether the message is persisted is up to the host's syncs (see <see cref="Delivery.Synced"/>).
    /// It also delivers to a suspended machine: a waiting flow receives the message, but only continues when the machine is resumed.
    /// A message with an idempotency key that was already delivered is ignored, but its <see cref="Delivery.Synced"/> still waits
    /// for the next sync, as the original delivery might not have been synced yet.
    /// </summary>
    public Delivery DeliverMessage(object message, string? idempotencyKey = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        ObjectDisposedException.ThrowIf(IsDisposed, this);

        return new Delivery(Synced: FailWhenDisposed(Context.Messages.Deliver(message, idempotencyKey)));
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
    
    // the flow's task completes before the root subflow is removed, which signals quiescence, so a host woken by it sees the flow as completed
    private async Task RunFlow(TParam param)
    {
        var subflow = _subflowExecutions.Started();
        Context.Scope.SetRoot();
        // if the flow throws, the exception ends up in the flow's task, also when it throws before it returns a task.
        // Completion passes it on to the host, so the wait for the task ignores it
        _flowTask = Safe.Try(() => _flow(param, Context), onError: Task.FromException<TResult>);
        await Safe.Try(() => _flowTask);
        _subflowExecutions.Completed(subflow);
    }
}