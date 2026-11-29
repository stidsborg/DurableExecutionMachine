namespace DurableExecutionMachine.Runtime;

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