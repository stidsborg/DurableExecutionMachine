namespace DurableExecutionMachine.Runtime;

// connects the machine to its host: the signals between the two, in both directions.
// sync: a subflow requests a sync, which wakes the host, and waits until the host has persisted its current state.
// the host calls SyncStarted before it snapshots the state and SyncCompleted once the snapshot is persisted.
// the host must call them alternately and never concurrently, and Dispose neither concurrently with them.
// quiescence: the host waits until no subflow is running.
// ready: the host waits until a waiting subflow's wait is over, so the machine has something to run again.
// suspension: the host requests one, which holds the subflows whose wait is over until the host releases it.
// the bridge does not know the subflows: SubflowExecutions decides when none are running. the quiescence, ready and suspension members are called
// with the SubflowExecutions' lock held, so whether a suspension is requested and every subflow's status are read in one step.
// the bridge's own lock is taken inside that one, never the other way around, so the two cannot deadlock
internal sealed class HostBridge
{
    private readonly Lock _lock = new();
    private readonly SyncSlot _nextSync = new();
    private TaskCompletionSource? _syncing;

    // wakes the host when a sync is requested, see SyncRequested.
    // replaced by a new one when a sync starts, as that sync covers every request made so far
    private TaskCompletionSource _syncRequested = NewTcs();

    // true exactly while _syncRequested is completed. written under the lock, read without it
    private volatile bool _isSyncRequested;
    public bool IsSyncRequested => _isSyncRequested;

    // the waiters of NextQuiescence. created by the first one. completed and dropped when signalled, so a later wait waits for the next quiescence
    private TaskCompletionSource? _quiescent;

    // the waiters of NextReady. created by the first one. completed and dropped when signalled, so a later wait waits for the next ready subflow
    private TaskCompletionSource? _ready;

    private bool _isSuspensionRequested;
    // completes when the current suspension is released. while none is requested, it is the next suspension's
    private TaskCompletionSource _suspensionReleased = NewTcs();

    // set once the host gives up on the machine. written and read under the lock
    private bool _disposed;

    // requests a sync, which wakes the host, and waits for it, see NextSync.
    // both in one step: a sync started in between would cover the request, and the wait would be for a later one that nobody requested
    public Task RequestSync()
    {
        lock (_lock)
        {
            if (_disposed)
                return Disposed();

            _syncRequested.TrySetResult();
            _isSyncRequested = true;
            return _nextSync.Wait();
        }
    }

    // waits for the next sync without requesting one.
    // a sync already in progress may have snapshotted the state before this call, so wait for the next one
    public Task NextSync()
    {
        lock (_lock)
            return _disposed ? Disposed() : _nextSync.Wait();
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
            _syncing = _nextSync.Take();
            // the starting sync covers every request made so far
            if (_syncRequested.Task.IsCompleted)
                _syncRequested = NewTcs();
            _isSyncRequested = false;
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
        lock (_lock)
        {
            _quiescent ??= NewTcs();
            return _quiescent.Task;
        }
    }

    // no subflow is running: the current waiters of NextQuiescence continue
    public void SignalQuiescent()
    {
        lock (_lock)
        {
            _quiescent?.SetResult();
            _quiescent = null;
        }
    }

    // completes at the next SignalReady
    public Task NextReady()
    {
        lock (_lock)
        {
            _ready ??= NewTcs();
            return _ready.Task;
        }
    }

    // a waiting subflow's wait is over: the current waiters of NextReady continue
    public void SignalReady()
    {
        lock (_lock)
        {
            _ready?.SetResult();
            _ready = null;
        }
    }

    public bool IsSuspensionRequested
    {
        get
        {
            lock (_lock)
                return _isSuspensionRequested;
        }
    }

    public void RequestSuspension()
    {
        lock (_lock)
            _isSuspensionRequested = true;
    }

    // completes when the current suspension is released
    public Task SuspensionReleased()
    {
        lock (_lock)
            return _suspensionReleased.Task;
    }

    // releases the current suspension: its task completes, and the next suspension gets a new one. called while a suspension is requested
    public void ReleaseSuspension()
    {
        lock (_lock)
        {
            _isSuspensionRequested = false;
            var released = _suspensionReleased;
            _suspensionReleased = NewTcs();
            released.SetResult();
        }
    }

    // fails the sync in progress, if any, and the next one, so everyone waiting for a sync is told at once. every later wait fails too
    public void Dispose()
    {
        TaskCompletionSource? syncing;
        TaskCompletionSource next;
        lock (_lock)
        {
            if (_disposed)
                return;

            _disposed = true;
            // no sync can start any more, so none is requested
            if (_syncRequested.Task.IsCompleted)
                _syncRequested = NewTcs();
            _isSyncRequested = false;
            syncing = _syncing;
            _syncing = null;
            next = _nextSync.Take();
        }

        var disposed = new ObjectDisposedException(nameof(HostBridge));
        syncing?.SetException(disposed);
        next.SetException(disposed);
    }

    private Task Disposed() => Task.FromException(new ObjectDisposedException(nameof(HostBridge)));

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
