namespace DurableExecutionMachine.Runtime;

// the suspensions the host requests, one after another: each has a task that completes when it is lifted (Release).
// a subflow it holds waits for that task. every caller holds the lock of the SubflowExecutions it belongs to,
// so whether a suspension is requested and every subflow's status are read in one step
internal sealed class SuspensionBarrier
{
    // completes when the current suspension is lifted. while none is requested, it is the next suspension's
    private TaskCompletionSource _released = NewTcs();

    public bool IsRequested { get; private set; }

    public void Request() => IsRequested = true;

    // completes when the current suspension is lifted
    public Task Released() => _released.Task;

    // lifts the current suspension: its task completes, and the next suspension gets a new one. called while a suspension is requested
    public void Release()
    {
        IsRequested = false;
        var released = _released;
        _released = NewTcs();
        released.SetResult();
    }

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
