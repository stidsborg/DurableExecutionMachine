using MessagePack;

namespace DurableExecutionMachine.Serialization;

/// <summary>
/// Serializes values as MessagePack. The flow's types need no attributes: members are then stored by name.
/// </summary>
public class MsgPackSerializer : ISerializer
{
    // DotNetOptimized, as the default format changes a DateTime that is not UTC, so a replay would see another value than the first run.
    // the validations are off so that, as with JSON, a state can still be read after a member is added to a flow's type,
    // and a null in a non-nullable member does not fail the sync
    private static readonly MessagePackSerializerOptions Options = new(
        new MessagePackFormatterResolver(MessagePackFormatterFactory.DotNetOptimized.WithContractless())
        {
            ValidateRequiredMembers = false,
            ValidateNullableAnnotations = false
        });

    public byte[] Serialize(object value, Type type) => MessagePackSerializer.Serialize(type, value, Options);
    public object Deserialize(byte[] bytes, Type type) => MessagePackSerializer.Deserialize(type, bytes, Options)!;
}
