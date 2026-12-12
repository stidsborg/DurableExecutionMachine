using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

public class SubflowExecution
{
    private SubflowExecutionStatus _currentStatus;
    // the SubflowExecutions the subflow is in: it counts the subflow
    private readonly SubflowExecutions _subflowExecutions;
    private readonly SyncBarrier _syncBarrier;
    // shared by all the subflows of the state machine: a held subflow waits for the suspension to be lifted
    private readonly SuspensionBarrier _suspensionBarrier;
    private readonly TimeoutsManager _timeoutsManager;
    // the lock of the SubflowExecutions the subflow is in, shared by all its subflows
    private readonly Lock _lock;

    internal SubflowExecution(SubflowExecutions subflowExecutions, SyncBarrier syncBarrier, SuspensionBarrier suspensionBarrier, TimeoutsManager timeoutsManager)
    {
        _subflowExecutions = subflowExecutions;
        _lock = subflowExecutions.Lock;
        _syncBarrier = syncBarrier;
        _suspensionBarrier = suspensionBarrier;
        _timeoutsManager = timeoutsManager;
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

    // the subflow is at a wait. it no longer counts as running, which may signal the waiters of WaitForAllSuspended
    public void MarkWaiting()
    {
        lock (_lock)
            _currentStatus = Waiting;

        _subflowExecutions.SignalIfAllSuspended();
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

    // the subflow is Ready and a suspension holds it: the returned task completes when the suspension is lifted,
    // by which time the release has handed the subflow over (see HandOver). called with the lock held
    private Task Held() => _suspensionBarrier.Released();

    // a release hands the Ready subflow over before it lifts the suspension: it runs, and a held subflow continues once the suspension is lifted.
    // it runs to its next wait, even if a suspension is requested again before its continuation runs. called by SubflowExecutions.Release with the lock held
    internal void HandOver()
    {
        MarkExecuting();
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

    // ends a wait begun with MarkWaiting: returns with the subflow Executing, at once unless a suspension holds it, then once it is released
    private async Task ResumeAfterWait(ExecutionScopeId? timeoutId = null)
    {
        Task released;
        lock (_lock)
        {
            // the wait is over, so the subflow is ready, but held while a suspension is requested.
            // a subflow that a release has already handed over is Executing, which MarkReady leaves as it is, and it is not held again
            MarkReady();
            if (!_suspensionBarrier.IsRequested || _currentStatus == Executing)
            {
                MarkExecuting();
                // removed together with counting the subflow as running, so a fired timeout counts until then
                if (timeoutId != null)
                    _timeoutsManager.CancelTimeout(timeoutId);
                return;
            }

            released = Held();
        }

        // the release that completes this has handed the subflow over (see HandOver), so it runs even if a suspension is requested again first.
        // it counted as running from the release, before its fired timeout is removed here
        await released;
        if (timeoutId != null)
            _timeoutsManager.CancelTimeout(timeoutId);
    }

    // for a running subflow, i.e. one that is Executing. returns with the subflow Executing: either no suspension was requested, or it was held and then released
    internal async Task SuspendIfNeeded()
    {
        Task released;
        lock (_lock)
        {
            if (!_suspensionBarrier.IsRequested)
            {
                // decided not held, and running, in one step: a suspension requested from now on counts this subflow as running
                MarkExecuting();
                return;
            }

            // held at once: a Ready subflow does not count as running while a suspension is requested, which may signal the waiters of WaitForAllSuspended
            _currentStatus = Ready;
            released = Held();
            _subflowExecutions.SignalIfAllSuspended();
        }

        // the release that completes this has handed the subflow over (see HandOver), so it is Executing
        await released;
    }

    // the caller counts as suspended while it waits, so a suspension can complete in the meantime.
    // a task that has already completed is no wait: the caller stays running, unless a suspension is requested
    internal async Task SuspendedWhile(Task task)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded();
            await task; // rethrows if the task failed or was cancelled
            return;
        }

        lock (_lock)
            MarkWaiting();
        try
        {
            await task;
        }
        finally
        {
            await ResumeAfterWait();
        }
    }

    internal async Task<T> SuspendedWhile<T>(Task<T> task)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded();
            return await task;
        }

        lock (_lock)
            MarkWaiting();
        try
        {
            return await task;
        }
        finally
        {
            await ResumeAfterWait();
        }
    }

    // as SuspendedWhile, but also completes when the timeout fires. returns true if the timeout fired before the task completed.
    // the timeout is registered when the caller counts as suspended and removed when it is running again.
    // as for SuspendedWhile, a task that has already completed is no wait, and its timeout is never registered
    internal async Task<bool> SuspendedUntil(Task task, ExecutionScopeId timeoutId, DateTime timeout)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded();
            await task;
            return false;
        }

        var timedOut = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_lock)
        {
            // the subflow is ready as soon as the timeout fires. a timeout that fires once the wait is over finds timedOut completed,
            // so it cannot mark the subflow's next wait ready
            _timeoutsManager.RegisterTimeout(timeoutId, timeout, () =>
            {
                lock (_lock)
                    if (timedOut.TrySetResult())
                        MarkReady();
            });
            MarkWaiting();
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
            await ResumeAfterWait(timeoutId);
        }
    }

    internal async Task SuspendUntil(Task task)
    {
        MarkWaiting();
        try
        {
            await task; // rethrows if the task failed or was cancelled
        }
        finally
        {
            // Executing from here on (see ResumeAfterWait), also when the task failed, so the subflow counts as running while the exception unwinds
            await ResumeAfterWait();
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
