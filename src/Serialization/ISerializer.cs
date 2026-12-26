namespace DurableExecutionMachine.Serialization;

/// <summary>
/// Serializes each value in the machine's state: the flow's parameter, captured results and messages.
/// The machine's own values go through it too, so besides the flow's types it must handle <see cref="int"/>, <see cref="long"/>,
/// <see cref="string"/> and arrays of the flow's types (the result of a <c>WhenAll</c>).
/// The type is a collection interface, e.g. <see cref="IReadOnlyList{T}"/>, when a value is captured as one.
/// The machine stores the type next to the bytes and passes it to <see cref="Deserialize"/>. A null and an exception are not passed to the serializer.
/// It is called concurrently, so it must be thread-safe.
/// </summary>
public interface ISerializer
{
    byte[] Serialize(object value, Type type);
    object Deserialize(byte[] bytes, Type type);
}
