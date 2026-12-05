using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

// counts the subflows (Total) and tracks the ones at a wait (Running is Total minus the stopped ones).
// a subflow at a wait is Waiting until its wait is over, then Ready until it runs again (Executing).
// a Ready subflow is stopped only while a suspension holds it, otherwise it is about to run.
// a suspension is complete when none are running
internal class SuspensionBarrier(TimeoutsManager timeoutsManager)
{
    private readonly Lock _lock = new();

    // non-null while a suspension is requested, and completed when it is released
    private TaskCompletionSource? _released;
    private TaskCompletionSource? _allSuspended;

    // subflows that have entered and not yet left, whether running or suspended
    private int _total;
    // the subflows at a wait, Waiting or Ready
    private readonly HashSet<SubflowExecution> _waiting = [];

    public int Total
    {
        get
        {
            lock (_lock)
                return _total;
        }
    }

    // subflows that are not stopped. never more than Total
    public int Running
    {
        get
        {
            lock (_lock)
                return _total - _waiting.Count(subflow => subflow.CurrentStatus == Waiting || _released != null);
        }
    }

    // true when no subflow is running, i.e. when WaitForAllSuspended would complete at once
    public bool AllSuspended => Running == 0;

    // the caller is already running, so a suspension cannot complete before the new subflow is counted
    public void Enter()
    {
        lock (_lock)
            _total++;
    }

    public async Task EnterWhenReleased(SubflowExecution subflow, ExecutionScopeId? timeoutId = null)
    {
        Task released;
        lock (_lock)
        {
            // the wait is over, so the subflow is ready, but held while a suspension is requested.
            // a subflow that a release has already handed over is Executing, which MarkReady leaves as it is, and it is not held again
            subflow.MarkReady();
            if (_released == null || subflow.CurrentStatus == Executing)
            {
                _waiting.Remove(subflow);
                subflow.MarkExecuting();
                // removed together with counting the subflow as running, so a fired timeout counts until then
                if (timeoutId != null)
                    timeoutsManager.CancelTimeout(timeoutId);
                return;
            }

            released = _released.Task;
        }

        // the release that completes this has handed the subflow over (see Release), so it runs even if a suspension is requested again first.
        // it counted as running from the release, before its fired timeout is removed here
        await released;
        if (timeoutId != null)
            timeoutsManager.CancelTimeout(timeoutId);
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

    // the subflow is at a wait. a subflow is at one wait at a time
    private void LeaveWhileLocked(SubflowExecution subflow)
    {
        subflow.MarkWaiting();
        _waiting.Add(subflow);
        CompleteIfAllSuspendedWhileLocked();
    }

    // Running takes the lock again, which is fine as the lock is reentrant
    private void CompleteIfAllSuspendedWhileLocked()
    {
        if (Running == 0)
        {
            // reset, so a later wait waits for the next time no subflow is running
            _allSuspended?.TrySetResult();
            _allSuspended = null;
        }
    }

    public async Task SuspendIfNeeded(SubflowExecution subflow)
    {
        lock (_lock)
            if (_released == null)
                return;

        lock (_lock)
            LeaveWhileLocked(subflow);
        await EnterWhenReleased(subflow);
    }

    // the caller counts as suspended while it waits, so a suspension can complete in the meantime.
    // a task that has already completed is no wait: the caller stays running, unless a suspension is requested
    public async Task SuspendedWhile(SubflowExecution subflow, Task task)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded(subflow);
            await task; // rethrows if the task failed or was cancelled
            return;
        }

        lock (_lock)
            LeaveWhileLocked(subflow);
        try
        {
            await task;
        }
        finally
        {
            await EnterWhenReleased(subflow);
        }
    }

    public async Task<T> SuspendedWhile<T>(SubflowExecution subflow, Task<T> task)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded(subflow);
            return await task;
        }

        lock (_lock)
            LeaveWhileLocked(subflow);
        try
        {
            return await task;
        }
        finally
        {
            await EnterWhenReleased(subflow);
        }
    }

    // as SuspendedWhile, but also completes when the timeout fires. returns true if the timeout fired before the task completed.
    // the timeout is registered when the caller counts as suspended and removed when it is running again.
    // as for SuspendedWhile, a task that has already completed is no wait, and its timeout is never registered
    public async Task<bool> SuspendedUntil(SubflowExecution subflow, Task task, ExecutionScopeId timeoutId, DateTime timeout)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded(subflow);
            await task;
            return false;
        }

        var timedOut = NewTcs();
        lock (_lock)
        {
            // the subflow is ready as soon as the timeout fires. a timeout that fires once the wait is over finds timedOut completed,
            // so it cannot mark the subflow's next wait ready
            timeoutsManager.RegisterTimeout(timeoutId, timeout, () =>
            {
                lock (_lock)
                    if (timedOut.TrySetResult())
                        subflow.MarkReady();
            });
            LeaveWhileLocked(subflow);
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
            timedOut.TrySetResult();
            await EnterWhenReleased(subflow, timeoutId);
        }
    }

    // Ready subflows are held from now on, so they no longer count as running
    public void RequestSuspension()
    {
        lock (_lock)
        {
            _released ??= NewTcs();
            CompleteIfAllSuspendedWhileLocked();
        }
    }

    // hands every Ready subflow over: it runs to its next wait, even if a suspension is requested again before its continuation runs.
    // a Waiting subflow is not touched, so a later suspension can hold it once its wait is over
    public void Release()
    {
        TaskCompletionSource? released;
        lock (_lock)
        {
            if (_released == null)
                return;

            released = _released;
            _released = null;

            foreach (var subflow in _waiting.Where(subflow => subflow.CurrentStatus == Ready).ToList())
            {
                _waiting.Remove(subflow);
                subflow.MarkExecuting();
            }
        }

        released.SetResult();
    }

    public Task WaitForAllSuspended()
    {
        lock (_lock)
        {
            if (Running == 0)
                return Task.CompletedTask;

            _allSuspended ??= NewTcs();
            return _allSuspended.Task;
        }
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
