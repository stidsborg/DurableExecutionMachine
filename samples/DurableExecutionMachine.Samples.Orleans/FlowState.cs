namespace OrleansFlows;

/// <summary>What Orleans stores for a flow.</summary>
[GenerateSerializer]
public class FlowState
{
    // the serialized machine, or null if the flow has not been started or has completed
    [Id(0)] public byte[]? Machine { get; set; }

    // kept after the flow has completed, so starting it again does not run it again
    [Id(1)] public bool Completed { get; set; }
}
