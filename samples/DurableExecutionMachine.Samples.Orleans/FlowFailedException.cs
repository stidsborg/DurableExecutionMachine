namespace OrleansFlows;

/// <summary>
/// The flow threw. It has ended and is not run again, unlike when a call fails for another reason, which can be retried.
/// The machine's own exception is not passed on, as Orleans cannot serialize it.
/// </summary>
[GenerateSerializer]
public class FlowFailedException(string message) : Exception(message);
