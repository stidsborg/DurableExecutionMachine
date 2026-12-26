using System.Text;
using Wolverine;
using Wolverine.Persistence.Sagas;

namespace Dormouse;

/// <summary>
/// Sent by a flow to itself when a turn ends at a sync point, so the next turn runs on from the committed state,
/// and scheduled when a turn ends while the flow waits with a timeout, so a turn runs when the timeout expires.
/// It is published with the turn's message context, so it is committed together with the state, and it does not carry the state:
/// that is the saga's, and a copy here could overwrite progress made by a message handled in between.
/// </summary>
/// <typeparam name="T1">
/// The message that starts the flow, so each flow type has a Continue of its own. The start messages of two flows must not have the same type name,
/// also not in different namespaces: Wolverine leaves the namespace out of the name of a Continue, so one of the flows would not be woken up.
/// </typeparam>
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
