namespace DurableExecutionMachine.Utils;

// a signal that is given repeatedly: Wait waits for the next one only, so a waiter never sees an earlier one.
// not thread-safe: its owner calls it with a lock held. the waiters continue asynchronously, so never inside that lock
internal sealed class AsyncSignal
{
    private TaskCompletionSource _next = NewTcs();

    // completes at the next signal
    public Task Wait() => _next.Task;

    // signals the current waiters. a later Wait waits for the signal after
    public void Notify() => MoveNext().SetResult();

    // as Notify, but the signalling is left to the caller: the current waiters continue once it completes the returned source
    public TaskCompletionSource MoveNext()
    {
        var current = _next;
        _next = NewTcs();
        return current;
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
