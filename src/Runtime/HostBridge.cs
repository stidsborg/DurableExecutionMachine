namespace DurableExecutionMachine.Runtime;

// connects the machine to its host: the signals between the two, in both directions.
// sync: a subflow requests a sync, which wakes the host, and waits until the host has persisted its current state.
// a delivery waits for the same syncs, but outside the machine, so it is told when the bridge is disposed, while a subflow is not.
// the host calls SyncStarted before it snapshots the state and SyncCompleted once the snapshot is persisted.
// the host must call them alternately and never concurrently, and Dispose neither concurrently with them.
// quiescence: the host waits until no subflow is running.
// suspension: the host requests one, which holds the subflows whose wait is over until the host releases it.
// the bridge does not know the subflows: SubflowExecutions decides when none are running. the quiescence and suspension members are called
// with the SubflowExecutions' lock held, which guards their fields, so whether a suspension is requested and every subflow's status
// are read in one step. the bridge's own lock guards the sync fields
internal sealed class HostBridge
{
    private readonly Lock _lock = new();
    // those waiting for a sync: for the next one, and for the one in progress, if any
    private TaskCompletionSource _nextSync = NewTcs();
    private TaskCompletionSource? _syncing;

    // completed when a sync is requested, which wakes the host, see SyncRequested.
    // replaced by a new one when a sync starts, as that sync covers every request made so far
    private TaskCompletionSource _syncRequested = NewTcs();

    // the waiters of NextQuiescence. created by the first one. completed and dropped when signalled, so a later wait waits for the next quiescence
    private TaskCompletionSource? _quiescent;

    // completes when the current suspension is released. null while none is requested
    private TaskCompletionSource? _suspensionReleased;

    // set once the host gives up on the machine. written and read under the lock
    private bool _disposed;

    // requests a sync, which wakes the host, and waits for it. for the subflows: once disposed, the wait never ends.
    // a sync already in progress may have snapshotted the state before this call, so wait for the next one.
    // both in one step: a sync started in between would cover the request, and the wait would be for a later one that nobody requested
    public async Task RequestSync()
    {
        Task nextSync;
        lock (_lock)
        {
            _syncRequested.TrySetResult();
            nextSync = _nextSync.Task;
        }

        try
        {
            await nextSync;
        }
        catch (ObjectDisposedException)
        {
            // the flow does not see the disposal, so wait for something that never completes
            await NewTcs().Task;
        }
    }

    // waits for the next sync, as RequestSync does, but without requesting one. for the deliveries: once disposed, the wait fails
    public Task NextSync()
    {
        lock (_lock)
            return _nextSync.Task;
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
            ObjectDisposedException.ThrowIf(_disposed, this);
            _syncing = _nextSync;
            _nextSync = NewTcs();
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
    public Task NextQuiescence()
    {
        _quiescent ??= NewTcs();
        return _quiescent.Task;
    }

    // no subflow is running: the current waiters of NextQuiescence continue
    public void SignalQuiescent()
    {
        _quiescent?.SetResult();
        _quiescent = null;
    }

    public bool IsSuspensionRequested => _suspensionReleased is not null;

    // does nothing if a suspension is already requested
    public void RequestSuspension() => _suspensionReleased ??= NewTcs();

    // completes when the current suspension is released. called while a suspension is requested
    public Task SuspensionReleased() => _suspensionReleased!.Task;

    // releases the current suspension. called while a suspension is requested
    public void ReleaseSuspension()
    {
        _suspensionReleased!.SetResult();
        _suspensionReleased = null;
    }

    // no sync can start or complete any more. the deliveries waiting for one fail, as does every later one, since _nextSync stays failed.
    // the subflows waiting for one never continue, see RequestSync
    public void Dispose()
    {
        lock (_lock)
        {
            if (_disposed)
                return;

            _disposed = true;
            var disposed = new ObjectDisposedException(nameof(HostBridge));
            _syncing?.SetException(disposed);
            // dropped, so a late SyncCompleted does nothing
            _syncing = null;
            _nextSync.SetException(disposed);
        }
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
