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
    
    private record RegisteredTimeout(DateTime Timeout, Action Callback);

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
        List<KeyValuePair<ExecutionScopeId, RegisteredTimeout>> expired;
        lock (_lock)
        {
            if (_disposed)
                return;

            expired = _timeouts.Where(kv => kv.Value.Timeout <= now).ToList();
            // the timer is set again below, so a callback that cancels its timeout need not do it
            _nextWakeUp = null;
        }

        foreach (var (_, registeredTimeout) in expired)
            registeredTimeout.Callback();

        lock (_lock)
        {
            // removed only now that the callbacks have marked the subflows ready, so a snapshot sees the timeout or the ready subflow (see Messages.Resolve).
            // a callback removes its own timeout, unless the wait was resolved before the timeout was registered
            foreach (var (id, _) in expired)
                _timeouts.Remove(id);

            ScheduleNextWakeUp();
        }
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
    
    // callback runs when the timeout fires, outside the lock. it marks the subflow ready before it returns, as the timeout is removed after it.
    // it may run more than once, if the expired timeouts are notified again before the timeout is removed
    public void RegisterTimeout(ExecutionScopeId id, DateTime timeout, Action callback)
    {
        lock (_lock)
        {
            if (_nextWakeUp is null || timeout < _nextWakeUp)
                ScheduleWakeUp(timeout);

            _timeouts[id] = new RegisteredTimeout(timeout, callback);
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
