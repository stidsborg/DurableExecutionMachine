using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

public class SubflowExecution
{
    private SubflowExecutionStatus _currentStatus;
    private readonly SyncSlot _syncSlot;
    private readonly SyncFlag _suspensionFlag;
    private readonly Lock _lock = new();

    internal SubflowExecution(SyncSlot syncSlot, SyncFlag suspensionFlag)
    {
        _syncSlot = syncSlot;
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
    
    public async Task WaitForSync()
    {
        lock (_lock)
        {
            _currentStatus = Syncing;
        }

        await _syncSlot.Wait();
        
        lock (_lock)
        {
            _currentStatus = Ready;
        }

        await _suspensionFlag.WaitForLowered();
        
        lock (_lock)
        {
            _currentStatus = Executing;
        }
    }
}