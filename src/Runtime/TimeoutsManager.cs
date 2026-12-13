using DurableExecutionMachine.Utils;

namespace DurableExecutionMachine.Runtime;

internal class TimeoutsManager : IDisposable
{
    private readonly Lock _lock = new();
    private readonly Dictionary<ExecutionScopeId, RegisteredTimeout> _timeouts = new();
    private readonly Timer _timer;
    // the timeout the timer is set for: the earliest one that has not fired, or null when the timer is stopped
    private DateTime? _nextWakeUp;
    private bool _disposed;
    
    // a fired timeout stays registered until its callback has run, which marks the subflow ready, so it counts in MinimumTimeout until then, but it does not fire again
    private record RegisteredTimeout(DateTime Timeout, Action Callback)
    {
        public bool Fired { get; set; }
    }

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
        List<(ExecutionScopeId Id, RegisteredTimeout Timeout)> expired;
        lock (_lock)
        {
            if (_disposed)
                return;
            
            expired = new List<(ExecutionScopeId, RegisteredTimeout)>();
            foreach (var (id, registeredTimeout) in _timeouts)
                if (!registeredTimeout.Fired && registeredTimeout.Timeout <= now)
                {
                    registeredTimeout.Fired = true;
                    expired.Add((id, registeredTimeout));
                }

            ScheduleNextWakeUp();
        }

        foreach (var (_, registeredTimeout) in expired)
            registeredTimeout.Callback();

        // removed once its callback has marked the subflow ready, so a snapshot sees the timeout or the ready subflow (see States.Serialize)
        lock (_lock)
            foreach (var (id, registeredTimeout) in expired)
                // unless it was cancelled meanwhile, and another timeout registered under its id
                if (_timeouts.TryGetValue(id, out var current) && ReferenceEquals(current, registeredTimeout))
                    _timeouts.Remove(id);
    }
    
    public void CancelTimeout(ExecutionScopeId id)
    {
        lock (_lock)
        {
            // the timer is moved only when it is set for the removed timeout, so most cancellations do not look at the other timeouts
            if (_timeouts.Remove(id, out var removed) && !removed.Fired && removed.Timeout == _nextWakeUp)
                ScheduleNextWakeUp();
        }
    }
    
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
        => ScheduleWakeUp(_timeouts.Values.Where(t => !t.Fired).Min(t => (DateTime?) t.Timeout));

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
