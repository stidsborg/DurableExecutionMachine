namespace DurableExecutionMachine.Runtime;

// a flag that is either lowered (default) or raised. a lowered flag lets callers continue; a raised one stops them.
// WaitForLowered completes immediately on a lowered flag; on a raised one the caller becomes waiting until the flag is lowered.
// WaitForWaiting completes once someone waits at the raised flag, immediately if someone already does.
// raising a raised flag or lowering a lowered one does nothing.
public class SyncFlag
{
    private TaskCompletionSource _loweredTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource _waitingTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _raised;
    private bool _waiting;
    private readonly Lock _lock = new();

    public bool Waiting
    {
        get
        {
            lock (_lock)
                return _waiting;
        }
    }

    // true when WaitForLowered would complete at once
    public bool IsLowered
    {
        get
        {
            lock (_lock)
                return !_raised;
        }
    }

    public Task WaitForLowered()
    {
        TaskCompletionSource? waitingTcs = null;
        Task lowered;
        lock (_lock)
        {
            if (!_raised)
                return Task.CompletedTask;

            if (!_waiting)
            {
                _waiting = true;
                waitingTcs = _waitingTcs;
            }

            lowered = _loweredTcs.Task;
        }

        waitingTcs?.SetResult();
        return lowered;
    }

    public virtual void Raise()
    {
        lock (_lock)
        {
            if (_raised)
                return;

            _raised = true;
            _loweredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    public void Lower()
    {
        TaskCompletionSource loweredTcs;
        lock (_lock)
        {
            if (!_raised)
                return;

            _raised = false;
            _waiting = false;
            loweredTcs = _loweredTcs;
            _waitingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        loweredTcs.SetResult();
    }

    public Task WaitForWaiting()
    {
        lock (_lock)
            return _waitingTcs.Task;
    }
}
