namespace DurableExecutionMachine.Runtime;

// holds the completion of the next sync, i.e. one that has not started yet.
// Wait joins it. Take, called when a sync starts, hands it to that sync and replaces it,
// so later waiters wait for the sync after. the slot never completes it: the taker does, once the sync is persisted
internal sealed class SyncSlot
{
    private TaskCompletionSource _waitingTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _lock = new();

    public Task Wait()
    {
        lock (_lock)
            return _waitingTcs.Task;
    }

    public TaskCompletionSource Take()
    {
        TaskCompletionSource tcs;
        lock (_lock)
        {
            tcs = _waitingTcs;
            _waitingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        return tcs;
    }
}