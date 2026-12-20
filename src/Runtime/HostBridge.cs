namespace DurableExecutionMachine.Runtime;

// connects the machine to its host: a subflow requests a sync, which wakes the host, and waits until the host has persisted its current state.
// the host calls SyncStarted before it snapshots the state and SyncCompleted once the snapshot is persisted.
// the host must call them alternately and never concurrently, and Dispose neither concurrently with them
internal sealed class HostBridge
{
    private readonly Lock _lock = new();
    private readonly SyncSlot _nextSync = new();
    private TaskCompletionSource? _syncing;

    // wakes the host when a sync is requested, see SyncRequested.
    // replaced by a new one when a sync starts, as that sync covers every request made so far
    private TaskCompletionSource _requested = NewTcs();

    // true exactly while _requested is completed. written under the lock, read without it
    private volatile bool _isRequested;
    public bool IsSyncRequested => _isRequested;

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

            _requested.TrySetResult();
            _isRequested = true;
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
            return _requested.Task;
    }

    public void SyncStarted()
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _syncing = _nextSync.Take();
            // the starting sync covers every request made so far
            if (_requested.Task.IsCompleted)
                _requested = NewTcs();
            _isRequested = false;
        }
    }

    public void SyncCompleted()
    {
        _syncing?.SetResult();
        _syncing = null;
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
            if (_requested.Task.IsCompleted)
                _requested = NewTcs();
            _isRequested = false;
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
