namespace DurableExecutionMachine.Runtime;

// the suspensions the host requests, one after another: each has a task that completes when it is lifted (Release).
// a subflow it holds waits for that task. guarded by the lock of the SubflowExecutions it belongs to,
// so whether a suspension is requested and every subflow's status are read in one step
internal sealed class SuspensionBarrier
{
    private readonly Lock _lock;
    // completes when the current suspension is lifted. while none is requested, it is the next suspension's
    private TaskCompletionSource _released = NewTcs();
    private bool _requested;

    internal SuspensionBarrier(Lock @lock) => _lock = @lock;

    public bool IsRequested
    {
        get
        {
            lock (_lock)
                return _requested;
        }
    }

    public void Request()
    {
        lock (_lock)
            _requested = true;
    }

    // completes when the current suspension is lifted
    public Task Released()
    {
        lock (_lock)
            return _released.Task;
    }

    // lifts the current suspension: its task completes, and the next suspension gets a new one.
    // returns false if no suspension is requested
    public bool Release()
    {
        lock (_lock)
        {
            if (!_requested)
                return false;

            _requested = false;
            var released = _released;
            _released = NewTcs();
            released.SetResult();
            return true;
        }
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
