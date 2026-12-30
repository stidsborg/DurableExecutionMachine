namespace OrleansFlows;

[GenerateSerializer]
public record StartOrder(string Item);

[GenerateSerializer]
public record OrderShipped(string TrackingNumber);
