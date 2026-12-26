namespace DurableExecutionMachine.Serialization;

/// <summary>
/// Serializes the flow's values in the machine's state: its parameter, captured results and messages.
/// Besides the flow's types it must handle arrays of them, as the result of a <c>WhenAll</c> is one.
/// The machine stores the type next to the bytes and passes it to <see cref="Deserialize"/>.
/// A null, an exception and the machine's own values, such as timeouts and idempotency keys, are not passed to the serializer.
/// It is called concurrently, so it must be thread-safe.
/// </summary>
public interface ISerializer
{
    byte[] Serialize(object value, Type type);
    object Deserialize(byte[] bytes, Type type);
}
