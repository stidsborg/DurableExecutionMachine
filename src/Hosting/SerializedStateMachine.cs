namespace DurableExecutionMachine.Hosting;

/// <summary>
/// A snapshot of the machine for the host to persist.
/// <see cref="ResumeAt"/> is when the host should resume the persisted machine: now, when a subflow is ready to run or waits for a sync,
/// otherwise the earliest timeout the machine waits for, or null when only a message can wake it.
/// </summary>
public record SerializedStateMachine(byte[] States, DateTime? ResumeAt);
