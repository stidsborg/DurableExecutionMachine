using DurableExecutionMachine.Utils;

namespace DurableExecutionMachine.Runtime;

internal class TimeoutsManager : IDisposable
{
    private readonly Lock _lock = new();
    private readonly Dictionary<ExecutionScopeId, RegisteredTimeout> _timeouts = new();
    private readonly Timer _timer;
    // the timeout the timer is set for: the earliest registered one, or null when the timer is stopped
    private DateTime? _nextWakeUp;
    private bool _disposed;
    
    // version is the subflow's Version taken before its wakers were set up (see SubflowExecution.Version)
    private record RegisteredTimeout(DateTime Timeout, SubflowExecution Subflow, long Version, Action Callback);

    public TimeoutsManager()
        => _timer = new Timer(
            _ => NotifyExpiredTimeouts(),
            state: null, 
            dueTime: Timeout.InfiniteTimeSpan, 
            period: Timeout.InfiniteTimeSpan
        );

    public DateTime? MinimumTimeout
    {
        get
        {
            lock (_lock)
                return _timeouts.Count != 0
                    ? _timeouts.Values.Select(t => t.Timeout).Min()
                    : null;
        }
    }
    
    public void NotifyExpiredTimeouts()
    {
        var now = DateTime.UtcNow;
        List<RegisteredTimeout> expired;
        lock (_lock)
        {
            if (_disposed)
                return;
            
            expired = new List<RegisteredTimeout>();
            foreach (var (id, registeredTimeout) in _timeouts.ToList())
                if (registeredTimeout.Timeout <= now)
                {
                    // ready and removed in one step, so a snapshot sees the timeout or the ready subflow (see States.Serialize).
                    // ready before the callback completes the wait, so the subflow is never seen waiting with its timeout fired
                    registeredTimeout.Subflow.MarkReady(expectedVersion: registeredTimeout.Version);
                    _timeouts.Remove(id);
                    expired.Add(registeredTimeout);
                }

            ScheduleNextWakeUp();
        }

        foreach (var registeredTimeout in expired)
            registeredTimeout.Callback();
    }
    
    public void CancelTimeout(ExecutionScopeId id)
    {
        lock (_lock)
        {
            // the timer is moved only when it is set for the removed timeout, so most cancellations do not look at the other timeouts
            if (_timeouts.Remove(id, out var removed) && removed.Timeout == _nextWakeUp)
                ScheduleNextWakeUp();
        }
    }
    
    // when the timeout fires, the subflow is marked ready with expectedVersion: version, and then callback completes the wait
    public void RegisterTimeout(ExecutionScopeId id, DateTime timeout, SubflowExecution subflow, long version, Action callback)
    {
        lock (_lock)
        {
            if (_nextWakeUp is null || timeout < _nextWakeUp)
                ScheduleWakeUp(timeout);

            _timeouts[id] = new RegisteredTimeout(timeout, subflow, version, callback);
        }
    }

    private void ScheduleNextWakeUp()
        => ScheduleWakeUp(_timeouts.Values.Min(t => (DateTime?) t.Timeout));

    // null stops the timer
    private void ScheduleWakeUp(DateTime? timeout)
    {
        // the timer is disposed, and changing it would throw
        if (_disposed)
            return;
        
        _nextWakeUp = timeout;
        var delay = timeout is { } wakeUpAt
            ? (wakeUpAt - DateTime.UtcNow).ZeroIfNegative().CapAtOneDay()
            : Timeout.InfiniteTimeSpan;
        
        _timer.Change(dueTime: delay, period: Timeout.InfiniteTimeSpan);
    }

    public void Dispose()
    {
        lock (_lock)
            _disposed = true;

        _timer.Dispose();
    }
}
