namespace DurableExecutionMachine.Runtime;

// the subflows (logical threads) currently in scope, by their id: from the time they start until they complete.
// the subflow executing the current code is in an AsyncLocal, so Context methods such as Delay and Capture can find it
public class SubflowExecutions
{
    private readonly Dictionary<Guid, SubflowExecution> _executions = new();
    // the one lock of the state machine's subflows: it guards the subflows in scope, every subflow's status and the barrier's state,
    // so a status change and the barrier's reading of all statuses happen one at a time
    internal Lock Lock { get; } = new();
    // shared by all the subflows of the state machine
    private readonly SyncBarrier _syncBarrier;
    // shared by all the subflows of the state machine
    private readonly SyncFlag _suspensionFlag;
    // shared by all the subflows of the state machine
    private readonly SuspensionBarrier _suspensionBarrier;

    internal SubflowExecutions(SyncFlag suspensionFlag, SyncBarrier syncBarrier, SuspensionBarrier suspensionBarrier)
    {
        _suspensionFlag = suspensionFlag;
        _syncBarrier = syncBarrier;
        _suspensionBarrier = suspensionBarrier;
    }
    
    private readonly AsyncLocal<SubflowExecution?> _current = new();
    public SubflowExecution Current => _current.Value ?? throw new InvalidOperationException("No subflow is executing");

    // starts the subflow and makes it current. the caller is already running, so a suspension cannot complete before the new subflow is counted
    public SubflowExecution Started()
    {
        var execution = new SubflowExecution(this, _syncBarrier, _suspensionFlag, _suspensionBarrier);
        lock (Lock)
            _executions.Add(execution.Id, execution);

        _current.Value = execution;
        return execution;
    }
    
    // the subflow has completed. removing it only lowers the barrier's Running, so checking afterwards cannot miss the moment none are running
    public void Completed(SubflowExecution execution)
    {
        lock (Lock)
            if (!_executions.Remove(execution.Id))
                throw new InvalidOperationException($"Subflow '{execution.Id}' is not in scope");

        _suspensionBarrier.CompleteIfAllSuspended();
    }
    
    // the subflows in scope
    public int Total
    {
        get
        {
            lock (Lock)
                return _executions.Count;
        }
    }

    // the subflows in scope whose status matches. each status is read once, so a subflow is counted at most once even if it changes meanwhile
    public int Count(Func<SubflowExecutionStatus, bool> predicate)
    {
        lock (Lock)
            return _executions.Values.Count(execution => predicate(execution.CurrentStatus));
    }

    // the subflows in scope with the status
    public IReadOnlyList<SubflowExecution> WithStatus(SubflowExecutionStatus status)
    {
        lock (Lock)
            return _executions.Values.Where(execution => execution.CurrentStatus == status).ToList();
    }

    public IReadOnlyDictionary<Guid, SubflowExecutionStatus> GetStatuses()
    {
        lock (Lock)
            return _executions.ToDictionary(kv => kv.Key, kv => kv.Value.CurrentStatus);
    }
}
