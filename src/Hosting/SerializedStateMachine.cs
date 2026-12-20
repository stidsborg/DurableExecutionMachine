namespace DurableExecutionMachine.Hosting;

/// <summary>
/// A snapshot of the machine for the host to persist.
/// <see cref="Resume"/> is when the host should resume the persisted machine.
/// A snapshot taken while the flow runs or waits for a sync says <see cref="Hosting.Resume.Immediately"/>, so the host persists another once the machine is quiescent.
/// </summary>
public record SerializedStateMachine(byte[] States, Resume Resume);
