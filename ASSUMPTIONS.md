# Assumptions

Requirements the machine places on flow code and callers that the type system does not enforce.

## Captured results and delivered messages are immutable

A value returned from `Context.Capture` or passed to `Messages.Deliver` must not be mutated afterwards.

`States` serializes lazily: it keeps a reference to the value and only serializes it when it is first needed
(on flush, or when read back). Values that are overwritten or removed before that are never serialized,
and a serialized value is reused by every later flush.

If a value is mutated after it was handed over, the persisted bytes reflect the value as it was at its
first serialization — not as it was when it was captured or delivered.

## Captured values must round-trip through the serializer

Values are serialized with the `ISerializer` given to `StateMachineFactory`, by default `System.Text.Json`, using their
runtime type (`result.GetType()`). The type is stored by name and resolved with `Type.GetType` on deserialization.

A result captured as a collection interface, e.g. `IReadOnlyList<int>`, is stored as that interface instead, so on replay
it can be another collection than the one that was captured.

A captured LINQ query is run by the serializer and again each time the flow enumerates it. If it does not give the same
elements each time, the flow sees other elements than those stored, so capture it with `ToList()`.

The state does not record which serializer wrote it, so it must be deserialized with the same one.

Because serialization is lazy, a value that cannot be serialized fails on the next sync, where the host's
`StartSync` or `Serialize` call throws (or when read back), not inside the `Capture`/`Deliver` call that handed it over.

## Flows must issue durable calls in a deterministic order

Ids for `Capture`, `Delay` and `WhenAll` are positional (e.g. `0.1.1`): they are assigned by call order within
the current scope. A replaying flow must make the same calls in the same order to find its stored results.

Concurrent durable work must go through `Context.WhenAll`. Starting `Capture`/`Delay` calls concurrently by other
means (e.g. `Task.WhenAll` over helpers that share the context) makes their ids depend on scheduling and breaks replay.

Changing a flow's code — e.g. inserting a `Capture` before an existing one — shifts the ids of later calls and
breaks replay of executions that are already in flight. This is a known and accepted limitation.

## With `flush: false`, the flow can act on something a restart changes

By default (`flush: true`), `Context.Capture`, `Context.Message` and `Context.Delay` return only once the host has
persisted their result. With `flush: false` they return at once. Until a later sync, a restart can then change the
result: a capture runs again, a wait gets another message or times out, and in a `Context.WhenAny` a delay that had
fired is cancelled instead. If the flow has already caused an external effect based on the first result, that effect
belongs to a path the flow no longer takes.

A sync persists the whole machine, so of several waits in a row only the last one needs `flush: true`. Effects that
the host commits together with the state, such as messages sent through its outbox, do not need it at all.

Two things are not synced before the flow sees them:

- The parameter the flow is started with.
- A cancellation from `Context.WhenAny`, which is not stored. A losing child that catches it and causes an external
  effect can do so before the winner is persisted.

## An external effect comes after the last wait of its capture

A capture without a stored result runs again on every replay, also while it waits. An external effect that comes
before a `Context.Message` or `Context.Delay` in the same capture is then repeated each time the machine is resumed
during that wait. Place it after the capture's last wait, or in a capture of its own. This also applies to the children
of `Context.WhenAll` and `Context.WhenAny`, as each child is a capture.

An effect can still be repeated once if the machine stops before the result is persisted.

## A subflow waits for one thing at a time

Flow code must await each `Context.Message` and `Context.Delay` before it starts the next one in the same subflow.
Waiting for several at once, e.g. `Task.WhenAll` or `Task.WhenAny` over them, is really several logical threads, so it
must go through `Context.WhenAll` or `Context.WhenAny`, which run each child in a subflow of its own.

A subflow has one status, which tracks one wait (see [INVARIANTS.md](INVARIANTS.md)). With two waits outstanding, the
first to end makes the subflow count as running, although it is still waiting for the other one, and the other one's
wake-up is ignored. The machine then does not become quiescent, so the host cannot suspend it, until the other wait
ends as well.

## A scope must not complete while anything started inside it is still running

A `Capture`, a `Parallel` or the flow itself must not complete while a `Parallel` subflow, a `Context.Message` or a
`Context.Delay` started inside it is still running or waiting.

A running subflow can only be restarted by replaying the code that started it. When a `Capture` or `Parallel`
completes, its result is stored and its descendants are removed, and on replay its code is skipped. Anything still
running inside it is then lost when the machine restarts, and its later writes end up under a parent whose
descendants have already been removed.

Only `Context.WhenAny` cancels waits: it cancels the children that lose and waits for them to finish. A wait abandoned
any other way stays subscribed and takes the next matching message, so a later `Context.Message` never sees it. An
abandoned wait is also a second wait in its subflow (see above): when it ends, it makes the subflow count as running,
even if the subflow is waiting for something else by then, and the machine does not become quiescent until that wait
ends as well.

`Task.WhenAny` over `Context.Message` or `Context.Delay` calls breaks this rule, as the losing wait is never awaited
again. Use `Context.WhenAny` instead. To wait for a message or a deadline, `Context.Message`'s `timeout` parameter is
simpler.

## Cancellation stops durable waits, not captures

When `Context.WhenAny` cancels a child, every `Context.Message` and `Context.Delay` under it, including inside nested
`Context.WhenAll` and `Context.WhenAny` calls, throws an `OperationCanceledException`, and so does any later one. A
`Context.Capture` that is running is not interrupted: it runs to the end, so a side effect is never cut off halfway,
and the join waits for it. The token passed to a child is the same one, for work of the flow's own that should stop
early.

The `OperationCanceledException` passes through every `Context.Capture` it leaves as a cancellation, so the flow can
catch it as usual. Each of those captures stores it like any other exception and throws it as a cancellation again on
replay. A child that had not been stopped before a restart starts cancelled on replay: its stored steps replay as
before, and it throws at its first wait without a stored result (see [INVARIANTS.md](INVARIANTS.md)).

On replay the token is cancelled earlier than it was in the original run, so flow code must not choose a path by
reading the token itself, e.g. `token.IsCancellationRequested`, between durable steps. Only the machine's own waits
look at it in a way that replays the same.

## Choices that depend on timing must be captured

When several tasks have already completed, `Task.WhenAny` returns the first of them in argument order. On replay,
stored results complete immediately, so a choice that depended on which task finished first in the original run can
turn out differently. Wrap such a choice in a `Context.Capture`, so it is stored and read back on replay:

```csharp
var first = await ctx.Capture(async () => await Task.WhenAny(a, b) == a ? "a" : "b");
```

`Context.WhenAny` stores which child won, so it needs no extra `Context.Capture`.

As in .NET, the branches that lose a `Task.WhenAny` keep running. The enclosing scope must still not complete before
they have.
