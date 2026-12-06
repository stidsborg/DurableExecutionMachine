using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

public class SubflowExecution
{
    private SubflowExecutionStatus _currentStatus;
    private readonly SyncBarrier _syncBarrier;
    private readonly SyncFlag _suspensionFlag;
    private readonly Lock _lock = new();

    internal SubflowExecution(SyncBarrier syncBarrier, SyncFlag suspensionFlag)
    {
        _syncBarrier = syncBarrier;
        _suspensionFlag = suspensionFlag;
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

    // the subflow is at a wait
    public void MarkWaiting()
    {
        lock (_lock)
            _currentStatus = Waiting;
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