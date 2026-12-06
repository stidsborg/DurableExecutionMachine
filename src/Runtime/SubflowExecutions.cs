namespace DurableExecutionMachine.Runtime;

// the subflows (logical threads) currently in scope, by their id: from the time they start until they complete.
// the subflow executing the current code is in an AsyncLocal, so Context methods such as Delay and Capture can find it
public class SubflowExecutions
{
    private readonly Dictionary<Guid, SubflowExecution> _executions = new();
    private readonly Lock _lock = new();
    // the next sync, shared by all the subflows of the state machine
    private readonly SyncSlot _syncSlot = new();
    // shared by all the subflows of the state machine
    private readonly SyncFlag _suspensionFlag;

    public SubflowExecutions(SyncFlag suspensionFlag) => _suspensionFlag = suspensionFlag;
    
    private readonly AsyncLocal<SubflowExecution?> _current = new();
    public SubflowExecution Current => _current.Value ?? throw new InvalidOperationException("No subflow is executing");

    public SubflowExecution Started()
    {
        var execution = new SubflowExecution(_syncSlot, _suspensionFlag);
        lock (_lock)
            _executions.Add(execution.Id, execution);

        _current.Value = execution;
        return execution;
    }
    
    public void Completed(SubflowExecution execution)
    {
        lock (_lock)
            if (!_executions.Remove(execution.Id))
                throw new InvalidOperationException($"Subflow '{execution.Id}' is not in scope");
    }
    
    // the subflows in scope
    public int Total
    {
        get
        {
            lock (_lock)
                return _executions.Count;
        }
    }

    // the subflows in scope whose status matches. each status is read once, so a subflow is counted at most once even if it changes meanwhile
    public int Count(Func<SubflowExecutionStatus, bool> predicate)
    {
        lock (_lock)
            return _executions.Values.Count(execution => predicate(execution.CurrentStatus));
    }

    // the subflows in scope with the status
    public IReadOnlyList<SubflowExecution> WithStatus(SubflowExecutionStatus status)
    {
        lock (_lock)
            return _executions.Values.Where(execution => execution.CurrentStatus == status).ToList();
    }

    public IReadOnlyDictionary<Guid, SubflowExecutionStatus> GetStatuses()
    {
        lock (_lock)
            return _executions.ToDictionary(kv => kv.Key, kv => kv.Value.CurrentStatus);
    }
}
