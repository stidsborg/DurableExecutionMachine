using static DurableExecutionMachine.Runtime.SubflowExecutionStatus;

namespace DurableExecutionMachine.Runtime;

// the subflows (logical threads) currently in scope, by their id: from the time they start until they complete.
// the subflow executing the current code is in an AsyncLocal, so Context methods such as Delay and Capture can find it.
// counts the subflows (Total) and the stopped ones (Running is Total minus those), both as their statuses say.
// a subflow at a wait is Waiting until its wait is over, then Ready until it runs again (Executing).
// a subflow that waits for a sync is Syncing until the sync has completed, then Ready as after a wait.
// a Ready subflow is stopped only while a suspension holds it, otherwise it is about to run.
// a Syncing subflow is likewise stopped only while a suspension is requested, otherwise it holds back quiescence until the host syncs.
// a suspension is complete when none are running
public class SubflowExecutions
{
    private readonly Dictionary<Guid, SubflowExecution> _executions = new();
    // the one lock of the state machine's subflows: it guards the subflows in scope, every subflow's status and the suspension,
    // so a status change and the reading of all statuses happen one at a time
    internal Lock Lock { get; } = new();
    // shared by all the subflows of the state machine. tells the host when none are running (see SignalIfAllSuspended),
    // and knows whether the host has requested a suspension. a held subflow waits for its release (see SubflowExecution.ResumeAfterWait)
    private readonly HostBridge _hostBridge;
    // shared by all the subflows of the state machine
    private readonly TimeoutsManager _timeoutsManager;
    // the subflows waiting for the sync in progress, if any
    private IReadOnlyList<SubflowExecution> _coveredBySync = [];

    internal SubflowExecutions(TimeoutsManager timeoutsManager, HostBridge hostBridge)
    {
        _timeoutsManager = timeoutsManager;
        _hostBridge = hostBridge;
    }

    private readonly AsyncLocal<SubflowExecution?> _current = new();
    public SubflowExecution Current => _current.Value ?? throw new InvalidOperationException("No subflow is executing");

    // starts the subflow and makes it current. the caller is already running, so a suspension cannot complete before the new subflow is counted
    public SubflowExecution Started()
    {
        var execution = new SubflowExecution(subflowExecutions: this, _hostBridge, _timeoutsManager);
        lock (Lock)
            _executions.Add(execution.Id, execution);

        _current.Value = execution;
        return execution;
    }

    // the subflow has completed. removing it only lowers Running, so checking afterwards cannot miss the moment none are running
    public void Completed(SubflowExecution execution)
    {
        lock (Lock)
            if (!_executions.Remove(execution.Id))
                throw new InvalidOperationException($"Subflow '{execution.Id}' is not in scope");

        SignalIfAllSuspended();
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

    // subflows that are not stopped. never more than Total
    internal int Running
    {
        get
        {
            lock (Lock)
            {
                var held = _hostBridge.IsSuspensionRequested;
                return Count(status => status != Waiting && !(held && status is Ready or Syncing));
            }
        }
    }

    // true when no subflow is running, i.e. when WaitForAllSuspended would complete at once
    internal bool AllSuspended => Running == 0;

    // called whenever Running may have dropped to zero: a subflow has stopped running by changing its own status, i.e. to Waiting
    // (see SubflowExecution.MarkWaiting), or to Ready or Syncing while a suspension is requested (see SubflowExecution.SuspendIfNeeded
    // and WaitForSync), a subflow has completed, or a suspension has been requested, which stops the Ready and Syncing subflows.
    // all of these only lower Running, so checking afterwards cannot miss the moment none are running.
    // may be called with the lock held, so this takes the lock again, which is fine as the lock is reentrant
    internal void SignalIfAllSuspended()
    {
        lock (Lock)
            if (Running == 0)
                _hostBridge.SignalQuiescent();
    }

    // Ready subflows are held from now on, so they no longer count as running, and neither do the Syncing ones
    internal void RequestSuspension()
    {
        lock (Lock)
        {
            _hostBridge.RequestSuspension();
            SignalIfAllSuspended();
        }
    }

    // hands every Ready subflow over, then lifts the suspension, which lets the held subflows continue.
    // a handed over subflow runs to its next wait, even if a suspension is requested again before its continuation runs.
    // a Waiting or Syncing subflow is not touched, so a later suspension can hold it once its wait is over
    internal void Release()
    {
        lock (Lock)
        {
            if (!_hostBridge.IsSuspensionRequested)
                return;

            foreach (var subflow in WithStatus(Ready))
                subflow.MarkExecuting();

            _hostBridge.ReleaseSuspension();
        }
    }

    // the starting sync covers the subflows that are Syncing now. one that becomes Syncing later waits for the next sync
    internal void SyncStarted()
    {
        lock (Lock)
        {
            _coveredBySync = WithStatus(Syncing);
            _hostBridge.SyncStarted();
        }
    }

    // the covered subflows are ready before their waits complete, so a release that comes before their continuations run hands them over
    internal void SyncCompleted()
    {
        lock (Lock)
        {
            foreach (var subflow in _coveredBySync)
                subflow.MarkSynced();

            _coveredBySync = [];
            _hostBridge.SyncCompleted();
        }
    }

    internal Task WaitForAllSuspended()
    {
        lock (Lock)
        {
            if (Running == 0)
                return Task.CompletedTask;

            return _hostBridge.NextQuiescence();
        }
    }
}
