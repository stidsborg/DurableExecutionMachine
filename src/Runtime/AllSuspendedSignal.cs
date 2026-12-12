namespace DurableExecutionMachine.Runtime;

// the waiters for the next time no subflow is running. it does not know the subflows: the SubflowExecutions it belongs to
// decides when none are running and signals. every caller holds that SubflowExecutions' lock
internal sealed class AllSuspendedSignal
{
    // created by the first waiter. completed and dropped when signalled, so a later wait waits for the next time none are running
    private TaskCompletionSource? _allSuspended;

    // completes at the next Signal
    public Task Wait()
    {
        _allSuspended ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return _allSuspended.Task;
    }

    // no subflow is running: the current waiters continue
    public void Signal()
    {
        _allSuspended?.TrySetResult();
        _allSuspended = null;
    }
}
