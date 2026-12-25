using System.Text;
using Wolverine;
using Wolverine.Attributes;
using Wolverine.Persistence.Sagas;

namespace Dormouse;

/// <summary>
/// Sent by a flow to itself when a turn ends at a sync point, so the next turn runs on from the committed state,
/// and scheduled when a turn ends while the flow waits with a timeout, so a turn runs when the timeout expires.
/// It is published with the turn's message context, so it is committed together with the state, and it does not carry the state:
/// that is the saga's, and a copy here could overwrite progress made by a message handled in between.
/// </summary>
/// <param name="WakeUpAt">The ticks of the time it is scheduled for, so the flow recognizes it, or null when it is sent at once.</param>
/// <remarks>
/// It writes itself to bytes (<see cref="ISerializable"/>), so Wolverine uses its own binary serializer for it on every route,
/// whatever serializer the application configures. The identity keeps its name on the wire stable when the type is renamed or moved.
/// </remarks>
[MessageIdentity("dormouse-continue")]
public sealed record Continue([property: SagaIdentity] string FlowId, long? WakeUpAt = null) : ISerializable
{
    public byte[] Write() => Encoding.UTF8.GetBytes($"{WakeUpAt}|{FlowId}");

    public static object Read(byte[] bytes)
    {
        // split at the first separator only, as the flow's id may contain one
        var parts = Encoding.UTF8.GetString(bytes).Split('|', count: 2);
        return new Continue(parts[1], WakeUpAt: parts[0] == "" ? null : long.Parse(parts[0]));
    }
}
