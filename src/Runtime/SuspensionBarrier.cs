namespace DurableExecutionMachine.Runtime;

// counts the subflows (Total) and tracks the waits they are suspended at by the waits' ids (Running is Total minus the waits).
// a suspension is complete when none are running
internal class SuspensionBarrier(TimeoutsManager timeoutsManager)
{
    private readonly Lock _lock = new();

    // non-null while a suspension is requested, and completed when it is released
    private TaskCompletionSource? _released;
    private TaskCompletionSource? _allSuspended;

    // subflows that have entered and not yet left, whether running or suspended
    private int _total;
    // the ids of the waits the subflows are suspended at, one per suspended subflow
    private readonly HashSet<ExecutionScopeId> _waiting = [];

    public int Total
    {
        get
        {
            lock (_lock)
                return _total;
        }
    }

    // subflows that are not suspended. never more than Total
    public int Running
    {
        get
        {
            lock (_lock)
                return RunningWhileLocked;
        }
    }

    private int RunningWhileLocked => _total - _waiting.Count;

    // true when no subflow is running, i.e. when WaitForAllSuspended would complete at once
    public bool AllSuspended
    {
        get
        {
            lock (_lock)
                return RunningWhileLocked == 0;
        }
    }

    // the caller is already running, so a suspension cannot complete before the new subflow is counted
    public void Enter()
    {
        lock (_lock)
            _total++;
    }

    public async Task EnterWhenReleased(ExecutionScopeId waitId, ExecutionScopeId? timeoutId = null)
    {
        while (true)
        {
            Task released;
            lock (_lock)
            {
                if (_released == null)
                {
                    _waiting.Remove(waitId);
                    // removed together with counting the subflow as running, so a fired timeout counts until then
                    if (timeoutId != null)
                        timeoutsManager.CancelTimeout(timeoutId);
                    return;
                }

                released = _released.Task;
            }

            await released;
        }
    }

    // the subflow has completed
    public void Leave()
    {
        lock (_lock)
        {
            _total--;
            CompleteIfAllSuspendedWhileLocked();
        }
    }

    // the caller is suspended at the wait with this id. a wait id is in use by one wait at a time
    private void LeaveWhileLocked(ExecutionScopeId waitId)
    {
        if (!_waiting.Add(waitId))
            throw new InvalidOperationException($"Wait '{waitId.Id}' is already waiting");

        CompleteIfAllSuspendedWhileLocked();
    }

    private void CompleteIfAllSuspendedWhileLocked()
    {
        if (RunningWhileLocked == 0)
        {
            // reset, so a later wait waits for the next time no subflow is running
            _allSuspended?.TrySetResult();
            _allSuspended = null;
        }
    }

    public async Task SuspendIfNeeded(ExecutionScopeId waitId)
    {
        lock (_lock)
            if (_released == null)
                return;

        lock (_lock)
            LeaveWhileLocked(waitId);
        await EnterWhenReleased(waitId);
    }

    // the caller counts as suspended while it waits, so a suspension can complete in the meantime.
    // a task that has already completed is no wait: the caller stays running, unless a suspension is requested
    public async Task SuspendedWhile(ExecutionScopeId waitId, Task task)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded(waitId);
            await task; // rethrows if the task failed or was cancelled
            return;
        }

        lock (_lock)
            LeaveWhileLocked(waitId);
        try
        {
            await task;
        }
        finally
        {
            await EnterWhenReleased(waitId);
        }
    }

    public async Task<T> SuspendedWhile<T>(ExecutionScopeId waitId, Task<T> task)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded(waitId);
            return await task;
        }

        lock (_lock)
            LeaveWhileLocked(waitId);
        try
        {
            return await task;
        }
        finally
        {
            await EnterWhenReleased(waitId);
        }
    }

    // as SuspendedWhile, but also completes when the timeout fires. returns true if the timeout fired before the task completed.
    // waitId and timeoutId are the same for a Delay, but not for a message wait.
    // the timeout is registered when the caller counts as suspended and removed when it is running again.
    // as for SuspendedWhile, a task that has already completed is no wait, and its timeout is never registered
    public async Task<bool> SuspendedUntil(ExecutionScopeId waitId, Task task, ExecutionScopeId timeoutId, DateTime timeout)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded(waitId);
            await task;
            return false;
        }

        var timedOut = NewTcs();
        lock (_lock)
        {
            timeoutsManager.RegisterTimeout(timeoutId, timeout, () => timedOut.TrySetResult());
            LeaveWhileLocked(waitId);
        }

        try
        {
            // the task wins if both have completed
            var first = await Task.WhenAny(task, timedOut.Task);
            if (first == task)
                await task; // rethrows if the task failed or was cancelled

            return first != task;
        }
        finally
        {
            await EnterWhenReleased(waitId, timeoutId);
        }
    }

    public void RequestSuspension()
    {
        lock (_lock)
            _released ??= NewTcs();
    }

    public void Release()
    {
        TaskCompletionSource? released;
        lock (_lock)
        {
            if (_released == null)
                return;

            released = _released;
            _released = null;
        }

        released.SetResult();
    }

    public Task WaitForAllSuspended()
    {
        lock (_lock)
        {
            if (RunningWhileLocked == 0)
                return Task.CompletedTask;

            _allSuspended ??= NewTcs();
            return _allSuspended.Task;
        }
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
