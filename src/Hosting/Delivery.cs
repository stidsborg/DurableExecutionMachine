namespace DurableExecutionMachine.Hosting;

/// <summary>
/// A message that has been delivered to a machine, but is not necessarily persisted yet (see <see cref="StateMachine{TFlow,TParam,TResult}.DeliverMessage"/>).
/// </summary>
/// <param name="Synced">
/// Completes when a sync that started after the delivery completes, so the caller may then release what the message depends on (e.g. ack it).
/// The delivery does not request a sync: the caller may ignore this task and persist the state itself.
/// It fails with an <see cref="ObjectDisposedException"/> if the machine is disposed before that sync completes. The message might still have been
/// persisted, so the caller should not ack it but deliver it again to a resumed machine, with an idempotency key to have it ignored if it was.
/// </param>
public record Delivery(Task Synced);
