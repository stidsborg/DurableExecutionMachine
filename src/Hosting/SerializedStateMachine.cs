namespace DurableExecutionMachine.Hosting;

/// <summary>
/// A snapshot of the machine for the host to persist.
/// <see cref="ResumeAt"/> is when the host should resume the persisted machine: now, unless every subflow is waiting,
/// otherwise the earliest timeout the machine waits for, or null when only a message can wake it or the flow has completed.
/// A snapshot taken while the flow runs or waits for a sync therefore says now, so the host persists another once the machine is quiescent.
/// </summary>
public record SerializedStateMachine(byte[] States, DateTime? ResumeAt);
