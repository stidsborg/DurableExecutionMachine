using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

public class SubflowExecution
{
    private SubflowExecutionStatus _currentStatus;
    // see Version
    private long _version;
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

    // changes each time the subflow runs again after a wait (see MarkExecuting), so it names the stretch the subflow runs
    // together with the wait that ends it. a waker set up during that stretch passes it to a mark method as expectedVersion,
    // so its change no longer applies once the subflow runs again.
    // it also changes when a waker resolves the wait (see MarkReady), so only the first of a wait's wakers applies,
    // and the wait's MarkWaiting no longer applies if a waker came first
    public long Version
    {
        get
        {
            lock (_lock)
                return _version;
        }
    }

    // the subflow is at a wait. it no longer counts as running, which may signal the waiters of WaitForAllSuspended.
    // with expectedVersion, nothing changes unless it is the current Version
    public void MarkWaiting(long? expectedVersion = null)
    {
        lock (_lock)
        {
            if (expectedVersion is { } version && version != _version)
                return;

            _currentStatus = Waiting;
        }

        _subflowExecutions.SignalIfAllSuspended();
    }

    // the subflow runs again after a wait, which starts a new Version.
    // with expectedVersion, nothing changes unless it is the current Version
    public void MarkExecuting(long? expectedVersion = null)
    {
        lock (_lock)
        {
            if (expectedVersion is { } version && version != _version)
                return;

            if (_currentStatus != Executing)
                _version++;

            _currentStatus = Executing;
        }
    }

    // with expectedVersion, nothing changes unless it is the current Version.
    // a waker passes it: it resolves the wait, which starts a new Version. a subflow that is not waiting yet stays Executing,
    // and as its version has moved on, its MarkWaiting for the wait no longer applies
    public void MarkReady(long? expectedVersion = null)
    {
        lock (_lock)
        {
            if (expectedVersion.HasValue)
            {
                if (expectedVersion.Value != _version)
                    return;

                _version++;
            }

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

    // ends a wait begun with MarkWaiting: returns with the subflow Executing, at once unless a suspension holds it, then once it is released
    private async Task ResumeAfterWait()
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
                return;
            }

            released = _suspensionBarrier.Released();
        }

        // the release that completes this has handed the subflow over (see SubflowExecutions.Release), so it runs even if a suspension is requested again first
        await released;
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
            released = _suspensionBarrier.Released();
            _subflowExecutions.SignalIfAllSuspended();
        }

        // the release that completes this has handed the subflow over (see SubflowExecutions.Release), so it is Executing
        await released;
    }

    // the caller counts as suspended while it waits, so a suspension can complete in the meantime.
    // a task that has already completed is no wait: the caller stays running, unless a suspension is requested.
    // with version, the Version taken before the task's wakers were set up, the caller does not wait if a waker already came
    internal async Task SuspendedWhile(Task task, long? version = null)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded();
            await task; // rethrows if the task failed or was cancelled
            return;
        }

        lock (_lock)
            MarkWaiting(expectedVersion: version);
        try
        {
            await task;
        }
        finally
        {
            await ResumeAfterWait();
        }
    }

    internal async Task<T> SuspendedWhile<T>(Task<T> task, long? version = null)
    {
        if (task.IsCompleted)
        {
            await SuspendIfNeeded();
            return await task;
        }

        lock (_lock)
            MarkWaiting(expectedVersion: version);
        try
        {
            return await task;
        }
        finally
        {
            await ResumeAfterWait();
        }
    }

    // with version, as for SuspendedWhile
    internal async Task SuspendUntil(Task task, long? version = null)
    {
        MarkWaiting(expectedVersion: version);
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
