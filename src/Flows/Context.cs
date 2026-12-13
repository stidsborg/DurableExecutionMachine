using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Flows;

public class Context
{
    private readonly States _states;
    private readonly Messages _messages;
    private readonly SubflowExecutions _subflowExecutions;
    private readonly UtcNow _utcNow;
    
    internal ExecutionScope Scope { get; }
    internal Messages Messages => _messages;
    
    internal Context(ExecutionScope scope, States states, Messages messages, SubflowExecutions subflowExecutions, UtcNow utcNow)
    {
        _states = states;
        Scope = scope;
        _messages = messages;
        _subflowExecutions = subflowExecutions;
        _utcNow = utcNow;
    }

    public Task<T> Capture<T>(Func<Task<T>> work, bool flush = true)
        => Capture(Scope.GetNextId(), work, flush);

    private Task<T> Capture<T>(ExecutionScopeId id, Func<Task<T>> work, bool flush)
    {
        async Task<T> ExecuteWork()
        {
            Scope.SetParent(id);

            var prevResult = _states.Deserialize(id, out var hasPrevResult);
            if (hasPrevResult)
                return prevResult is FatalWorkflowException fatal ? throw fatal.ToThrown() : (T)prevResult!;

            try
            {
                var result = await work();
                if (result == null)
                    _states.SetNull(id, removeDescendants: true);
                else
                    _states.SetState(id, result, result.GetType(), removeDescendants: true);

                if (flush)
                    await _subflowExecutions.Current.WaitForSync();
                 
                return result;
            }
            catch (FatalWorkflowException e)
            {
                _states.SetException(id, e, removeDescendants: true);
                throw;
            }
            catch (Exception e)
            {
                // a cancellation is stored like any other failure, but thrown as the cancellation it is (see ToThrown)
                var workflowException = FatalWorkflowException.CreateNonGeneric(e);
                _states.SetException(id, workflowException, removeDescendants: true);
                if (e.GetType() == typeof(OperationCanceledException))
                    throw;
                throw workflowException;
            }
        }
        
        return ExecuteWork();
    }
    
    public Task<T> Capture<T>(Func<T> work, bool flush = true)
        => Capture(() => Task.FromResult(work()), flush);
    
    // cancellationToken is meant for a token handed out by WhenAny, so a losing child stops waiting. its cancellation is not stored:
    // on replay the stored winner cancels the losers again. any other token would make a replay take a different path
    public async Task Delay(TimeSpan delay, CancellationToken cancellationToken = default)
    {
        var timeoutId = Scope.GetNextId();
        cancellationToken.ThrowIfCancellationRequested();

        if (!_states.TryGet(timeoutId, out DateTime timeoutAt))
        {
            timeoutAt = _utcNow() + delay;
            _states.SetState(timeoutId, timeoutAt, typeof(DateTime), removeDescendants: false);           
        }

        var subflow = _subflowExecutions.Current;
        // taken before the wakers are set up, so a waker that comes before the subflow is waiting still counts (see SubflowExecution.Version)
        var version = subflow.Version;
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var cancellation = cancellationToken.Register(() =>
        {
            // ready before the wait completes, so the subflow is never seen waiting with its wait cancelled
            subflow.MarkReady(expectedVersion: version);
            tcs.TrySetException(new OperationCanceledException(cancellationToken));
        });
        _states.TimeoutsManager.RegisterTimeout(timeoutId, timeoutAt, callback: () =>
        {
            // ready before the wait completes, so the subflow is never seen waiting with its timeout fired
            subflow.MarkReady(expectedVersion: version);
            tcs.TrySetResult();
            // removed once the subflow is ready, so a snapshot sees the timeout or the ready subflow (see States.Serialize)
            _states.TimeoutsManager.CancelTimeout(timeoutId);
        });
        try
        {
            await subflow.SuspendUntil(tcs.Task, version);
        }
        finally
        {
            // a fired timeout has removed itself. this removes it when the wait was cancelled
            _states.TimeoutsManager.CancelTimeout(timeoutId);
        }
    }
    
    // runs subTask as a subflow of its own, with its result captured: SubflowExecutions counts it from here until it completes.
    // it runs concurrently only because the caller starts several before awaiting them.
    // async, so the new subflow is current only within it and its caller's is back once it returns
    private async Task<T> RunSubflow<T>(Func<Task<T>> subTask, bool flush)
    {
        var subflow = _subflowExecutions.Started();
        try
        {
            return await Capture(async () =>
            {
                await subflow.SuspendIfNeeded();
                return await subTask();
            }, flush);
        }
        finally
        {
            _subflowExecutions.Completed(subflow);
        }
    }

    // children get positional ids, so they must come in the same order on every run. a list rather than any enumerable, so a set or
    // lazy query can't be passed straight in and the caller has to fix the order when it materialises one
    public Task<T[]> WhenAll<T>(IReadOnlyList<Func<Task<T>>> children, bool flush = true)
    {
        var parentId = Scope.GetNextId();
        return Capture(parentId, async () =>
        {
            var tasks = children
                .Select(child => RunSubflow(child, flush))
                .ToArray();

            // the parent counts as suspended while it waits, so a sync can complete while the children are parked
            return await _subflowExecutions.Current.SuspendedWhile(Task.WhenAll(tasks));
        }, flush);
    }

    // the first child to finish wins, whether it succeeds or fails. the others are cancelled and still joined, so a child must pass
    // its token to its waits or the join blocks until they complete. cancellationToken is the token of an outer WhenAny, if any.
    // as in WhenAll, children must come in the same order on every run
    public Task<T> WhenAny<T>(
        IReadOnlyList<Func<CancellationToken, Task<T>>> children, 
        bool flush = true, 
        CancellationToken cancellationToken = default)
    {
        var childArray = children.ToArray();

        // checked before the capture, so the mistake is thrown on every run instead of being stored as the flow's failure
        if (childArray.Length == 0)
            throw new ArgumentException("WhenAny needs at least one child", nameof(children));

        var id = Scope.GetNextId();
        return Capture(id, async () =>
        {
            var winnerIndexId = Scope.GetNextId();
            var hasWinner = _states.TryGet(winnerIndexId, out int winnerIndex);

            // linked, so cancelling an outer WhenAny reaches this one's children, but not the other way round
            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

            // on replay the winner is already known, so the losers start cancelled and stop at their next wait
            if (hasWinner)
                await cancellation.CancelAsync();

            var tasks = childArray
                .Select(child => RunSubflow(() => child(cancellation.Token), flush))
                .ToArray();
            
            if (!hasWinner)
            {
                var first = await _subflowExecutions.Current.SuspendedWhile(Task.WhenAny(tasks));
                winnerIndex = Array.IndexOf(tasks, first);

                // stored before the losers are cancelled, so a restart during the join cancels them again
                _states.SetState(winnerIndexId, winnerIndex, typeof(int), removeDescendants: false);
            }

            await cancellation.CancelAsync();
            try
            {
                await _subflowExecutions.Current.SuspendedWhile(Task.WhenAll(tasks));
            }
            catch
            {
                // the losers' results and exceptions are thrown away
            }

            return await tasks[winnerIndex];
        }, flush);
    }

    // without a timeout the flow waits until a matching message arrives, so the result is never null.
    // cancellationToken is meant for a token handed out by WhenAny, as for Delay
    public async Task<TMessage> Message<TMessage>(CancellationToken cancellationToken = default) where TMessage : class
        => (await WaitForMessage<TMessage>(filter: null, timeout: null, cancellationToken))!;

    public async Task<TMessage> Message<TMessage>(Func<TMessage, bool> filter, CancellationToken cancellationToken = default) where TMessage : class
        => (await WaitForMessage(filter, timeout: null, cancellationToken))!;

    // with a timeout the result is null when no matching message arrives in time
    public Task<TMessage?> Message<TMessage>(TimeSpan timeout, CancellationToken cancellationToken = default) where TMessage : class
        => WaitForMessage<TMessage>(filter: null, timeout, cancellationToken);

    public Task<TMessage?> Message<TMessage>(Func<TMessage, bool> filter, TimeSpan timeout, CancellationToken cancellationToken = default) where TMessage : class
        => WaitForMessage(filter, timeout, cancellationToken);

    private async Task<TMessage?> WaitForMessage<TMessage>(Func<TMessage, bool>? filter, TimeSpan? timeout, CancellationToken cancellationToken) where TMessage : class
    {
        var messageId = Scope.GetNextId();
        var timeoutId = messageId.CreateChild(0);
        
        if (_states.TryGet(messageId, out TMessage? existingMessage))
            return existingMessage;

        return (TMessage?) await _messages.Subscribe(
            msg => msg is TMessage t && (filter == null || filter(t)),
            messageId,
            timeoutId,
            timeout == null ? null : _utcNow().Add(timeout.Value),
            cancellationToken
        );
    }
}
