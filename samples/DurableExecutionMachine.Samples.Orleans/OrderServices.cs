using Microsoft.Extensions.Logging;

namespace OrleansFlows;

/// <summary>Stands in for the services the order flow calls. In an application these could also be other grains.</summary>
public class OrderServices(ILogger<OrderServices> logger)
{
    public Task<decimal> TakePayment(string orderId)
    {
        logger.LogInformation("Order {Id}: taking the payment", orderId);
        return Task.FromResult(49.95m);
    }

    // the reply comes later, as an OrderShipped delivered to the flow
    public Task RequestShipment(string orderId, string item) => Log("Order {Id}: requesting shipment of {Item}", orderId, item);

    public Task RefundPayment(string orderId, decimal amount) => Log("Order {Id}: refunding {Amount} EUR", orderId, amount);

    public Task CancelOrder(string orderId) => Log("Order {Id}: cancelled", orderId);

    public Task SendReceipt(string orderId, string trackingNumber) => Log("Order {Id}: complete, sending the receipt with {TrackingNumber}", orderId, trackingNumber);

    private Task Log(string message, params object[] args)
    {
        logger.LogInformation(message, args);
        return Task.CompletedTask;
    }
}
