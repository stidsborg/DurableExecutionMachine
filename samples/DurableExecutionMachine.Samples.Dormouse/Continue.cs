using System.Text;
using Wolverine;
using Wolverine.Persistence.Sagas;
using Wolverine.Util;

namespace Dormouse;

/// <summary>
/// Sent by a flow to itself when a turn ends at a sync point, so the next turn runs on from the committed state,
/// and scheduled when a turn ends while the flow waits with a timeout, so a turn runs when the timeout expires.
/// It is published with the turn's message context, so it is committed together with the state, and it does not carry the state:
/// that is the saga's, and a copy here could overwrite progress made by a message handled in between.
/// </summary>
/// <typeparam name="T1">The message that starts the flow, as Wolverine does not start if two flow types handle the same message.</typeparam>
/// <param name="WakeUpAt">The ticks of the time it is scheduled for, so the flow recognizes it, or null when it is sent at once.</param>
/// <remarks>
/// It writes itself to bytes (<see cref="ISerializable"/>), so Wolverine uses its own binary serializer for it on every route,
/// whatever serializer the application configures.
/// It is a <see cref="TimeoutMessage"/> as Wolverine ignores one that arrives after the flow has completed. Its delay is not used.
/// </remarks>
public sealed record Continue<T1>([property: SagaIdentity] string FlowId, long? WakeUpAt = null)
    : TimeoutMessage(DelayTime: TimeSpan.Zero), ISerializable where T1 : notnull
{
    public byte[] Write() => Encoding.UTF8.GetBytes($"{WakeUpAt}|{FlowId}");

    public static object Read(byte[] bytes)
    {
        // split at the first separator only, as the flow's id may contain one
        var parts = Encoding.UTF8.GetString(bytes).Split('|', count: 2);
        return new Continue<T1>(parts[1], WakeUpAt: parts[0] == "" ? null : long.Parse(parts[0]));
    }
}

/// <summary>
/// Names a <see cref="Continue{T1}"/> on the wire after the message that starts the flow. Wolverine's own name for it leaves out the namespace,
/// so flows with start messages of the same type name would get each other's.
/// </summary>
public sealed class ContinueNaming : IMessageTypeNaming
{
    public bool TryDetermineName(Type messageType, out string messageTypeName)
    {
        var isContinue = messageType.IsGenericType && messageType.GetGenericTypeDefinition() == typeof(Continue<>);
        messageTypeName = isContinue ? $"dormouse-continue.{messageType.GetGenericArguments()[0].ToMessageTypeName()}" : "";
        return isContinue;
    }
}
