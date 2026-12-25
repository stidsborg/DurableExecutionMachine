using DurableExecutionMachine.Utils;

namespace DurableExecutionMachine.Runtime;

// connects the machine to its host: the signals between the two, in both directions.
// sync: a subflow requests a sync, which wakes the host, and waits until the host has persisted its current state.
// a delivery waits for the same syncs, without requesting one.
// the host calls SyncStarted before it snapshots the state and SyncCompleted once the snapshot is persisted.
// the host must call them alternately and never concurrently.
// quiescence: the host waits until no subflow is running.
// suspension: the host requests one, which holds the subflows whose wait is over until the host releases it.
// the bridge does not know the subflows: SubflowExecutions decides when none are running. the quiescence and suspension members are called
// with the SubflowExecutions' lock held, which guards their fields, so whether a suspension is requested and every subflow's status
// are read in one step. the bridge's own lock guards the sync fields, as a delivery waits for a sync without the SubflowExecutions' lock.
// RequestSync, SyncStarted and SyncCompleted are called with that lock held too, so the subflows waiting for a sync are the Syncing ones.
// the bridge does not know about disposal: the StateMachine stops passing on the host's calls, so whoever waits here never continues
internal sealed class HostBridge
{
    private readonly Lock _lock = new();
    // those waiting for a sync: for the next one, and for the one in progress, if any
    private readonly AsyncSignal _nextSync = new();
    private TaskCompletionSource? _syncing;

    // completed when a sync is requested, which wakes the host, see SyncRequested.
    // replaced by a new one when a sync starts, as that sync covers every request made so far
    private TaskCompletionSource _syncRequested = NewTcs();

    // the waiters of NextQuiescence
    private readonly AsyncSignal _quiescent = new();

    // whether a suspension is requested and not yet released
    private bool _suspensionRequested;
    // the waiters of SuspensionReleased
    private readonly AsyncSignal _suspensionReleased = new();

    // requests a sync, which wakes the host, and waits for it.
    // a sync already in progress may have snapshotted the state before this call, so wait for the next one.
    // both in one step: a sync started in between would cover the request, and the wait would be for a later one that nobody requested
    public Task RequestSync()
    {
        lock (_lock)
        {
            _syncRequested.TrySetResult();
            return _nextSync.Wait();
        }
    }

    // waits for the next sync, as RequestSync does, but without requesting one
    public Task NextSync()
    {
        lock (_lock)
            return _nextSync.Wait();
    }

    public bool IsSyncRequested
    {
        get
        {
            lock (_lock)
                return _syncRequested.Task.IsCompleted;
        }
    }

    // completes when a sync is requested, or at once if one already is
    public Task SyncRequested()
    {
        lock (_lock)
            return _syncRequested.Task;
    }

    public void SyncStarted()
    {
        lock (_lock)
        {
            _syncing = _nextSync.MoveNext();
            // the starting sync covers every request made so far
            if (_syncRequested.Task.IsCompleted)
                _syncRequested = NewTcs();
        }
    }

    public void SyncCompleted()
    {
        _syncing?.SetResult();
        _syncing = null;
    }

    // completes at the next SignalQuiescent
    public Task NextQuiescence() => _quiescent.Wait();

    // no subflow is running: the current waiters of NextQuiescence continue
    public void SignalQuiescent() => _quiescent.Notify();

    public bool IsSuspensionRequested => _suspensionRequested;

    // does nothing if a suspension is already requested
    public void RequestSuspension() => _suspensionRequested = true;

    // completes when the current suspension is released. called while a suspension is requested
    public Task SuspensionReleased() => _suspensionReleased.Wait();

    // releases the current suspension. called while a suspension is requested
    public void ReleaseSuspension()
    {
        _suspensionRequested = false;
        _suspensionReleased.Notify();
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
