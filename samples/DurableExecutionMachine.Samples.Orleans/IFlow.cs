namespace OrleansFlows;

/// <summary>
/// How a flow is called. Each flow type has an interface of its own that extends this one, so a caller names the flow it means,
/// also when two flow types start with the same message. The grain's key is the flow's id.
/// If the flow throws during a call, the call fails with a <see cref="FlowFailedException"/>.
/// </summary>
public interface IFlow<TStart> : IGrainWithStringKey where TStart : notnull
{
    /// <summary>Starts the flow. Does nothing if it has been started already, so a caller can safely retry.</summary>
    Task Start(TStart message);

    /// <summary>
    /// Delivers a message for the flow to wait for with <c>ctx.Message</c>. Ignored if the flow has completed.
    /// Orleans does not give a call an id, so a caller that retries must pass the same idempotency key, or the flow may see the message twice.
    /// </summary>
    Task Deliver(object message, string? idempotencyKey = null);
}
