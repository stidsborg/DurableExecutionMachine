namespace DurableExecutionMachine.Hosting;

/// <summary>
/// When the host should resume a machine from its snapshot, if nothing else resumes it first, e.g. a message.
/// </summary>
public union Resume(Resume.Immediately, Resume.At, Resume.NotScheduled)
{
    /// <summary>
    /// Some subflow can continue without a wake-up. If the snapshot was taken while the flow ran or waited for a sync, the machine in memory
    /// continues by itself, so the host resumes from the snapshot only if that machine is lost.
    /// </summary>
    public sealed record Immediately;

    /// <summary>
    /// Every subflow is waiting, and <paramref name="Timeout"/> is the earliest timeout (in UTC) among them.
    /// </summary>
    public sealed record At(DateTime Timeout);

    /// <summary>
    /// There is no time to resume at: only a message can wake the machine, or the flow has completed.
    /// </summary>
    public sealed record NotScheduled;
}
