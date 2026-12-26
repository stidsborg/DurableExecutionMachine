using System.Reflection;
using JasperFx.Core.Reflection;
using Wolverine;
using Wolverine.Persistence.Sagas;
using Wolverine.Util;

namespace Dormouse;

public static class FlowExtensions
{
    /// <summary>Handles the messages the flows send that would otherwise be in an in-memory queue (see <see cref="Flow{T1}.Publish{T}"/>).</summary>
    public const string OutgoingQueue = "flows-outgoing";

    /// <summary>
    /// Gives the messages handled by the flows in the assembly queues of their own, and leaves the rest of the application as it is.
    /// The queues are durable, so Wolverine stores a message together with the flow's state. A queue is in memory by default, also when
    /// the state is stored in a database: a crash would then lose the <see cref="Continue{T1}"/>, and the flow would not be woken up.
    /// They handle the messages of a flow one at a time, as two of its turns must not overlap, and different flows at the same time.
    /// This holds within one node. With several, the saga storage must reject the second commit, so Wolverine can retry the message.
    /// </summary>
    /// <remarks>
    /// A message a flow sends to a message broker is only stored with the state if the application makes the outbox of that endpoint durable.
    /// The messages the flows handle must not match another publishing rule, e.g. PublishAllMessages: Wolverine then sends them by both rules,
    /// and the flow receives them twice.
    /// </remarks>
    public static void UseFlows(this WolverineOptions opts, Assembly assembly)
    {
        WolverineMessageNaming.InsertFirst<ContinueNaming>();

        opts.LocalQueue(OutgoingQueue).UseDurableInbox();

        opts.MessagePartitioning.PublishToPartitionedLocalMessaging("flows", 4, queues =>
        {
            queues.ConfigureQueues(queue => queue.UseDurableInbox());

            foreach (var flow in assembly.ExportedTypes.Where(type => !type.IsAbstract && type.Closes(typeof(Flow<>))))
            foreach (var message in MessagesOf(flow))
            {
                queues.Message(message);
                opts.MessagePartitioning.ByMessage(message, IdOf(message, flow));
            }
        });
    }

    private static IEnumerable<Type> MessagesOf(Type flow)
        => flow.GetMethods()
            .Where(method => method.Name is nameof(Flow<>.StartOrHandle) or nameof(Flow<>.Handle))
            .Select(method => method.GetParameters()[0].ParameterType);

    // the property Wolverine finds the saga by. without one, Wolverine could not tell that two messages are for the same flow
    private static PropertyInfo IdOf(Type message, Type flow)
        => SagaChain.DetermineSagaIdMember(message, flow) as PropertyInfo
           ?? throw new InvalidOperationException($"'{message}' has no property with the id of the flow '{flow}': mark it with [SagaIdentity]");
}
