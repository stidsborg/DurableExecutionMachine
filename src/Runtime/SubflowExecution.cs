using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

public class SubflowExecution
{
    private SubflowExecutionStatus _currentStatus;
    // see WaitEpoch
    private long _waitEpoch;
    // the SubflowExecutions the subflow is in: it counts the subflow
    private readonly SubflowExecutions _subflowExecutions;
    // shared by all the subflows of the state machine: a held subflow waits for the suspension to be released
    private readonly HostBridge _hostBridge;
    private readonly TimeoutsManager _timeoutsManager;
    // the lock of the SubflowExecutions the subflow is in, shared by all its subflows
    private readonly Lock _lock;

    internal SubflowExecution(SubflowExecutions subflowExecutions, HostBridge hostBridge, TimeoutsManager timeoutsManager)
    {
        _subflowExecutions = subflowExecutions;
        _lock = subflowExecutions.Lock;
        _hostBridge = hostBridge;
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
    // together with the wait that ends it. a waker set up during that stretch passes it to a mark method as expectedEpoch,
    // so its change no longer applies once the subflow runs again.
    // it also changes when a waker resolves the wait (see MarkReady), so only the first of a wait's wakers applies,
    // and the wait's MarkWaiting no longer applies if a waker came first
    public long WaitEpoch
    {
        get
        {
            lock (_lock)
                return _waitEpoch;
        }
    }

    // the subflow is at a wait. it no longer counts as running, which may signal the waiters of WaitForAllSuspended.
    // nothing changes unless expectedEpoch is the current WaitEpoch
    public void MarkWaiting(long expectedEpoch)
    {
        lock (_lock)
        {
            if (expectedEpoch != _waitEpoch)
                return;

            _currentStatus = Waiting;
        }

        _subflowExecutions.SignalIfAllSuspended();
    }

    // the subflow runs again after a wait, which starts a new WaitEpoch
    public void MarkExecuting()
    {
        lock (_lock)
        {
            if (_currentStatus != Executing)
                _waitEpoch++;

            _currentStatus = Executing;
        }
    }

    // for a waker: it resolves the wait, which starts a new WaitEpoch. nothing changes unless expectedEpoch is the current WaitEpoch.
    // a subflow that is not waiting yet stays Executing, and as its epoch has moved on, its MarkWaiting for the wait no longer applies
    public void MarkReady(long expectedEpoch)
    {
        lock (_lock)
        {
            if (expectedEpoch != _waitEpoch)
                return;

            _waitEpoch++;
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

    // for a subflow that is Syncing: the sync it waits for has completed, so it is ready, as after any other wait (see SubflowExecutions.SyncCompleted)
    internal void MarkSynced()
    {
        lock (_lock)
            _currentStatus = Ready;
    }

    // ends a wait begun with MarkWaiting or WaitForSync: returns with the subflow Executing, at once unless a suspension holds it, then once it is released
    private async Task ResumeAfterWait()
    {
        Task released;
        lock (_lock)
        {
            // a subflow that is already Executing, e.g. as a release has handed it over, is not held again
            if (!_hostBridge.IsSuspensionRequested || _currentStatus == Executing)
            {
                MarkExecuting();
                return;
            }

            // the wait is over, so the subflow is ready, but held while a suspension is requested
            _currentStatus = Ready;
            released = _hostBridge.SuspensionReleased();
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
            if (!_hostBridge.IsSuspensionRequested)
            {
                // decided not held, and running, in one step: a suspension requested from now on counts this subflow as running
                MarkExecuting();
                return;
            }

            // held at once: a Ready subflow does not count as running while a suspension is requested, which may signal the waiters of WaitForAllSuspended
            _currentStatus = Ready;
            released = _hostBridge.SuspensionReleased();
            _subflowExecutions.SignalIfAllSuspended();
        }

        // the release that completes this has handed the subflow over (see SubflowExecutions.Release), so it is Executing
        await released;
    }

    // the caller counts as suspended while it waits, so a suspension can complete in the meantime.
    // epoch is the WaitEpoch taken before the task's wakers were set up. if a waker already came, the caller does not wait:
    // it stays running, even if a suspension is requested
    internal async Task<T> SuspendedWhile<T>(Task<T> task, long epoch)
    {
        lock (_lock)
            MarkWaiting(expectedEpoch: epoch);
        try
        {
            return await task;
        }
        finally
        {
            await ResumeAfterWait();
        }
    }

    // requests a sync and waits until the host has persisted one that contains every state written before this call.
    // the subflow is Syncing meanwhile. that counts as running unless a suspension is requested: the subflow cannot go on before the host
    // has synced, so the suspension can complete first, and the host can then take a snapshot with no subflow running.
    // if the sync completes during a suspension, the subflow is held until the suspension is released.
    // it never returns if the machine is disposed first, so the flow does not see the disposal
    public async Task WaitForSync()
    {
        Task synced;
        lock (_lock)
        {
            // Syncing and requested in one step: a sync that starts now covers either both or neither (see SubflowExecutions.SyncStarted),
            // and a host whose suspension this completes sees the request
            _currentStatus = Syncing;
            synced = _hostBridge.RequestSync();
            _subflowExecutions.SignalIfAllSuspended();
        }

        await synced;
        await ResumeAfterWait();
    }
}
