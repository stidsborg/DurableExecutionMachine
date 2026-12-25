# Invariants

Properties the runtime keeps, and the rules its own code must follow to keep them.
[ASSUMPTIONS.md](ASSUMPTIONS.md) lists what the machine requires of flow code; this lists what a change to the runtime must not break.

## A subflow is a logical thread with at most one outstanding wait

A `SubflowExecution` has one status, and that status describes one wait at a time. Work that waits for several things
at once runs in several subflows: `Context.WhenAll` and `Context.WhenAny` run each child in a subflow of its own.
The rules below rely on this; flow code that breaks it is covered in ASSUMPTIONS.md.

## A wait's wakers mark the subflow Ready before they complete the wait

A waker is a callback that resolves a wait: a message delivery, a timeout, a cancellation or, for the join of
`Context.WhenAll` and `Context.WhenAny`, the last child to complete. A wait is set up in this order:

1. Read the subflow's `WaitEpoch` while it is Executing, before any waker is set up.
2. Set up the wakers. Each one keeps that epoch.
3. Wait through `SuspendedWhile`, passing the epoch.

Each waker calls `MarkReady(expectedEpoch: epoch)` before it completes the wait's task. A delivery, a timeout and a
cancellation all do so in `Messages.Resolve`, the only way a wait for a message ends. The last child of a join makes the
call before the child is removed from `SubflowExecutions`, so the parent or the child always counts as running.
This gives:

- The subflow is never seen Waiting once its wait is resolved: the waker makes it Ready first. So the host never
  treats the machine as quiescent, or snapshots it as waiting, while it is about to run.
- Only the first waker applies. In `Messages.Resolve` it removes the subscription, so the others return before they
  reach `MarkReady`. `MarkReady` also moves the epoch on, so a second call for the same wait would change nothing.
- A waker that comes before the subflow is Waiting leaves it Executing, and as the epoch has moved on, the wait's
  `MarkWaiting` changes nothing either. The subflow keeps running and is not held by a suspension. If this keeps
  happening, a suspension could wait a long time for the subflow; that is accepted as an edge case.
- A late waker changes nothing. The wait resumes only once a waker has completed its task, so the epoch has moved on
  before the subflow can set up its next wait. Removing a waker does not stop a call that is already under way
  (`TimeoutsManager` calls a fired timeout's callback outside its lock), which is why this matters.

The parent of a `Context.WhenAny` does not wait for the winner, only for the join. The first child to complete stores
itself as the winner and cancels the losers, before it is removed from `SubflowExecutions`. The cancellation marks the
losers' waits Ready before it returns, so here too a subflow that is about to run always counts as running.

## A sync marks the subflows it covers Ready before it completes

A subflow that waits for a sync is Syncing. It becomes so and requests the sync in one step under the
`SubflowExecutions` lock, and `SubflowExecutions.SyncStarted` takes the Syncing subflows under the same lock. So a sync
covers exactly the subflows that wait for it, and one that becomes Syncing while a sync is in progress waits for the next.

`SubflowExecutions.SyncCompleted` marks the covered subflows Ready before their waits complete. From then on they are
like any other subflow whose wait is over: a suspension holds them, and a release hands them over, even before their
continuations have run.

While a suspension is requested a Syncing subflow does not count as running, as it cannot go on until the host syncs.
Otherwise it does, so the host does not treat the machine as quiescent while a sync is outstanding.

## The epoch only moves forward

`WaitEpoch` goes up when a waker resolves the wait (`MarkReady` with the current epoch) and when the subflow runs again
after a wait (`MarkExecuting` on a subflow that is not Executing). It never goes down, so an epoch kept for one wait
never matches a later one.

## Wakers find their wait by id, and ids are never reused

The epoch guards only the status change. Wakers also find what they remove by id: a timeout by its `timeoutId`
(`TimeoutsManager.CancelTimeout`), and a subscription by its message id (`Messages`). A waker that runs after its wait
is over finds its registration gone and changes nothing, but only because no later wait registers under the same id.

This is safe only because the ids from `Scope.GetNextId()` are never reused within a machine. A loop scope that reuses
ids across iterations must revisit this, as a late waker from one iteration could remove the next iteration's
subscription or timeout.

## A message is in exactly one place: the inbox or the wait it was handed to

A delivered message is stored in the inbox scope until a subscription takes it. Moving it stores it at the
subscription's message id and removes it from the inbox in one `States.Lock`, so every flush or serialization sees it
in exactly one of the two places. A snapshot with it in neither would lose it; one with it in both would, after a
restart, put it back in the inbox (`Messages.Initialize`), from where it could be handed to a second wait.

The choice of subscription is made under `Messages`' lock, which also removes the subscription and the inbox entry, so
two deliveries running at once cannot hand the same message to two waits. A delivery, a timeout and a cancellation each
remove the subscription under that lock before they write the wait's result (`Messages.Resolve`), so only one of them
writes it.

## A snapshot never misses a wake-up that is due

`States.Serialize` gives `ResumeAt` as now if any subflow is Ready or Syncing, and otherwise as the earliest registered
timeout. A Syncing subflow only waits for a snapshot to be persisted, so from the snapshot it can run on at once.
`Messages.Resolve` stores a wait's result, marks its subflow Ready and removes its timeout in one `States.Lock`, which
`Serialize` also takes. So a snapshot sees either the timeout or the Ready subflow, and never the result without the
Ready subflow.

`TimeoutsManager` therefore leaves a fired timeout registered until its callback, which calls `Messages.Resolve`, has
run. Removing it earlier would be outside that lock, and a snapshot could see neither.

## A stored result takes precedence over cancellation

Every durable step looks up its stored result before it looks at its cancellation token: `Capture` reads its state
before it runs `work`, and `WaitForMessage` returns a stored message before it subscribes. On replay of a
`Context.WhenAny` the losers' token is cancelled from the start, so this order is what makes them replay exactly as far
as they got in the original run and stop at their first wait without a stored result, where the original run would
have stopped them too. A step that checked the token first would throw at a wait the loser had already passed, and the
replay would take a different path.
