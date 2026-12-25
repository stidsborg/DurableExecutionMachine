namespace DurableExecutionMachine.Hosting;

/// <summary>
/// A snapshot of the machine for the host to persist.
/// <see cref="ResumeAt"/> is when the host should resume the persisted machine: now, unless every subflow is waiting.
/// Then it is the earliest timeout the machine waits for, or null when only a message can wake it.
/// It is for when the machine the snapshot was taken of is gone: while that one still runs, resuming the persisted one would run the flow twice.
/// </summary>
public record SerializedStateMachine(byte[] States, DateTime? ResumeAt);
