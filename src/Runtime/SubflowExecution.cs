using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

public class SubflowExecution
{
    private SubflowExecutionStatus _currentStatus;
    private readonly SyncBarrier _syncBarrier;
    private readonly SyncFlag _suspensionFlag;
    private readonly SuspensionBarrier _suspensionBarrier;
    // the lock of the SubflowExecutions the subflow is in, shared by all its subflows and the barrier
    private readonly Lock _lock;
    // non-null while a suspension holds the subflow, and completed when a release hands it over
    private TaskCompletionSource? _released;

    internal SubflowExecution(SubflowExecutions subflowExecutions, SyncBarrier syncBarrier, SyncFlag suspensionFlag, SuspensionBarrier suspensionBarrier)
    {
        _lock = subflowExecutions.Lock;
        _syncBarrier = syncBarrier;
        _suspensionFlag = suspensionFlag;
        _suspensionBarrier = suspensionBarrier;
    }

    public Guid Id { get; } = Guid.NewGuid();

    public SubflowExecutionStatus CurrentStatus
    {
        get
        {
            lock (_lock)
                return _currentStatus;
        }
    }

    // the subflow is at a wait. it no longer counts as running, which may complete a suspension
    public void MarkWaiting()
    {
        lock (_lock)
            _currentStatus = Waiting;

        _suspensionBarrier.CompleteIfAllSuspended();
    }

    // the subflow runs again after a wait
    public void MarkExecuting()
    {
        lock (_lock)
            _currentStatus = Executing;
    }

    public void MarkReady()
    {
        lock (_lock)
        {
            _currentStatus = _currentStatus switch
            {
                Executing => Executing,
                Waiting => Ready,
                Ready => Ready,
                Syncing => Syncing,
                Completed => Completed,
                _ => throw new ArgumentOutOfRangeException()
            };
        }    
    }

    // the subflow is Ready and a suspension holds it: the returned task completes when a release hands it over (see HandOver).
    // called by the barrier with the lock held
    internal Task Held()
    {
        _released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return _released.Task;
    }

    // a release hands the Ready subflow over: it runs, and a held subflow continues. it runs to its next wait,
    // even if a suspension is requested again before its continuation runs. called by the barrier with the lock held
    internal void HandOver()
    {
        MarkExecuting();
        _released?.SetResult();
        _released = null;
    }

    public Task Wait(Func<bool> condition)
    {
        lock (_lock)
        {
            _currentStatus = Waiting;
        }

        return Task.CompletedTask;
    }
    
    public Task WaitingFor(Task task)
    {
        lock (_lock)
        {
            _currentStatus = Waiting;
        }

        return Task.CompletedTask;
    }
    
    // see SuspensionBarrier.SuspendIfNeeded
    internal Task SuspendIfNeeded() => _suspensionBarrier.SuspendIfNeeded(this);

    // see SuspensionBarrier.SuspendedWhile
    internal Task<T> SuspendedWhile<T>(Task<T> task) => _suspensionBarrier.SuspendedWhile(this, task);

    internal async Task SuspendUntil(Task task)
    {
        MarkWaiting();
        try
        {
            await task; // rethrows if the task failed or was cancelled
        }
        finally
        {
            // Executing from here on (see SuspendIfNeeded), also when the task failed, so the subflow counts as running while the exception unwinds
            await _suspensionBarrier.SuspendIfNeeded(this);
        }
    }

    // requests a sync and waits until the host has persisted one that contains every state written before this call.
    // the subflow is Syncing meanwhile, which counts as running, so it holds back a suspension until the sync completes
    public async Task WaitForSync()
    {
        lock (_lock)
        {
            _currentStatus = Syncing;
        }

        await _syncBarrier.Sync();
        
        lock (_lock)
        {
            _currentStatus = Executing;
        }
    }
}