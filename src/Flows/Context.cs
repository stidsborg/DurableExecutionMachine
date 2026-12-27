using System.Collections;
using System.Diagnostics.CodeAnalysis;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;
using DurableExecutionMachine.Utils;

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
                    _states.SetState(id, result, TypeToStore(result), removeDescendants: true);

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
            finally
            {
                // for a failure as for a result: it is stored by now, and the flow does not see it before it is synced
                if (flush)
                    await _subflowExecutions.Current.WaitForSync();
            }
        }
        
        return ExecuteWork();
    }
    
    // the runtime type, so a value captured as a base type is restored as what it was. but a sequence captured as e.g. IReadOnlyList<int> is stored
    // as that: its runtime type might be one that cannot be deserialized, such as the compiler's own type for [1, 2, 3] or that of a LINQ query
    private static Type TypeToStore<T>([DisallowNull] T result)
    {
        var isCollectionInterface = typeof(T).IsInterface
            && typeof(T).Namespace == typeof(IEnumerable<>).Namespace
            && typeof(T).IsAssignableTo(typeof(IEnumerable));

        return isCollectionInterface ? typeof(T) : result.GetType();
    }

    public Task<T> Capture<T>(Func<T> work, bool flush = true)
        => Capture(() => Task.FromResult(work()), flush);

    // without this overload, work that returns a Task without a result matches Func<T> with T = Task: it is not awaited, and the task itself is stored
    public Task Capture(Func<Task> work, bool flush = true)
        => Capture<object?>(async () =>
        {
            await work();
            return null; // stored as completed, without going through the serializer
        }, flush);
    
    // cancellationToken is meant for a token handed out by WhenAny, so a losing child stops waiting. its cancellation is not stored:
    // on replay the stored winner cancels the losers again. any other token would make a replay take a different path.
    // a wait for a message that no message matches, so only its timeout or a cancellation ends it.
    // flush as for Message: in a WhenAny, a delay that fired but is not synced can be cancelled instead after a restart
    public Task Delay(TimeSpan delay, CancellationToken cancellationToken = default, bool flush = true)
        => Message<object>(_ => false, delay, cancellationToken, flush);
    
    // runs subTask as a subflow of its own, with its result captured: SubflowExecutions counts it from here until it completes.
    // it runs concurrently only because the caller starts several before awaiting them.
    // async, so the new subflow is current only within it and its caller's is back once it returns.
    // beforeCompleted runs while the subflow still counts, so a parent it marks ready is so before the subflow is gone
    private async Task<T> RunSubflow<T>(Func<Task<T>> subTask, bool flush, Action beforeCompleted)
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
            beforeCompleted();
            _subflowExecutions.Completed(subflow);
        }
    }

    // children get positional ids, so they must come in the same order on every run. a list rather than any enumerable, so a set or
    // lazy query can't be passed straight in and the caller has to fix the order when it materialises one
    public Task<T[]> WhenAll<T>(IReadOnlyList<Func<Task<T>>> children, bool flush = true)
    {
        return Capture(async () =>
        {
            // no child would mark the parent ready, so there is nothing to wait for
            if (children.Count == 0)
                return [];

            var parent = _subflowExecutions.Current;
            // taken before the children start, as the last of them to complete is the waker of the parent's wait (see SubflowExecution.WaitEpoch)
            var epoch = parent.WaitEpoch;
            var remaining = children.Count;

            var tasks = children
                .Select(child =>
                    RunSubflow(
                        child,
                        flush,
                        beforeCompleted: () =>
                        {
                            // the children may complete at the same time, on different threads
                            if (Interlocked.Decrement(ref remaining) == 0)
                                parent.MarkReady(expectedEpoch: epoch);
                        }
                    )
                )
                .ToArray();

            // the parent counts as suspended while it waits, so a sync can complete while the children are parked
            return await parent.SuspendedWhile(Task.WhenAll(tasks), epoch);
        }, flush);
    }

    // the first child to finish wins, whether it succeeds or fails. the others are cancelled and still joined, so a child must pass
    // its token to its waits or the join blocks until they complete. cancellationToken is the token of an outer WhenAny, if any.
    // as in WhenAll, children must come in the same order on every run.
    // a child that finishes without waiting wins before the children after it start, so they start cancelled, as on replay
    public Task<T> WhenAny<T>(
        IReadOnlyList<Func<CancellationToken, Task<T>>> children, 
        bool flush = true, 
        CancellationToken cancellationToken = default)
    {
        var childArray = children.ToArray();

        // checked before the capture, so the mistake is thrown on every run instead of being stored as the flow's failure
        if (childArray.Length == 0)
            throw new ArgumentException("WhenAny needs at least one child", nameof(children));

        return Capture(async () =>
        {
            var winnerIndexId = Scope.GetNextId();
            var hasWinner = _states.TryGet(winnerIndexId, out int winnerIndex);

            // linked, so cancelling an outer WhenAny reaches this one's children, but not the other way round
            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

            // on replay the winner is already known, so the losers start cancelled and stop at their next wait without a stored result
            if (hasWinner)
                await cancellation.CancelAsync();

            var parent = _subflowExecutions.Current;
            // taken before the children start, as in WhenAll
            var epoch = parent.WaitEpoch;
            var remaining = childArray.Length;

            var tasks = childArray
                .Select((child, index) =>
                    RunSubflow(
                        () => child(cancellation.Token),
                        flush,
                        beforeCompleted: () =>
                        {
                            // the children may complete at the same time, on different threads
                            if (!Interlocked.Exchange(ref hasWinner, true))
                            {
                                winnerIndex = index;
                                // stored before the losers are cancelled, so a restart during the join cancels them again
                                _states.SetState(winnerIndexId, index, typeof(int), removeDescendants: false);
                                // not CancelAsync, which returns before the token's callbacks have run: they mark the losers ready, which must happen while the winner still counts.
                                // callbacks the flow registered on the token may throw, after all of them have run. thrown away like the losers' other exceptions
                                Safe.Try(() => cancellation.Cancel());
                            }

                            if (Interlocked.Decrement(ref remaining) == 0)
                                parent.MarkReady(expectedEpoch: epoch);
                        }
                    )
                )
                .ToArray();

            try
            {
                // the only wait of the parent: the winner cancels the losers itself, so the parent need not run until all have completed
                await parent.SuspendedWhile(Task.WhenAll(tasks), epoch);
            }
            catch
            {
                // the losers' results and exceptions are thrown away
            }

            return await tasks[winnerIndex];
        }, flush);
    }

    // without a timeout the flow waits until a matching message arrives, so the result is never null.
    // cancellationToken is meant for a token handed out by WhenAny, as for Delay.
    // with flush the message or timeout is synced before the flow sees it, so a restart cannot give the flow another one
    public async Task<TMessage> Message<TMessage>(CancellationToken cancellationToken = default, bool flush = true) where TMessage : class
        => (await WaitForMessage<TMessage>(filter: null, timeout: null, cancellationToken, flush))!;

    public async Task<TMessage> Message<TMessage>(Func<TMessage, bool> filter, CancellationToken cancellationToken = default, bool flush = true) where TMessage : class
        => (await WaitForMessage(filter, timeout: null, cancellationToken, flush))!;

    // with a timeout the result is null when no matching message arrives in time
    public Task<TMessage?> Message<TMessage>(TimeSpan timeout, CancellationToken cancellationToken = default, bool flush = true) where TMessage : class
        => WaitForMessage<TMessage>(filter: null, timeout, cancellationToken, flush);

    public Task<TMessage?> Message<TMessage>(Func<TMessage, bool> filter, TimeSpan timeout, CancellationToken cancellationToken = default, bool flush = true) where TMessage : class
        => WaitForMessage(filter, timeout, cancellationToken, flush);

    private async Task<TMessage?> WaitForMessage<TMessage>(Func<TMessage, bool>? filter, TimeSpan? timeout, CancellationToken cancellationToken, bool flush) where TMessage : class
    {
        var messageId = Scope.GetNextId();
        var timeoutId = messageId.CreateChild(0);
        
        if (_states.TryGet(messageId, out TMessage? existingMessage))
            return existingMessage;

        var message = (TMessage?) await _messages.Subscribe(
            msg => msg is TMessage t && (filter == null || filter(t)),
            messageId,
            timeoutId,
            timeout == null ? null : _utcNow().Add(timeout.Value),
            cancellationToken
        );

        // not reached by a cancellation, which must not sync: it is not stored, so on replay the wait is cancelled again,
        // and a host that reloads the machine at each sync would never get past it
        if (flush)
            await _subflowExecutions.Current.WaitForSync();

        return message;
    }
}
