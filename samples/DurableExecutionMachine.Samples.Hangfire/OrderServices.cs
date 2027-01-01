using Microsoft.Extensions.Logging;

namespace HangfireFlows;

/// <summary>Stands in for the services the order flow calls.</summary>
public class OrderServices(ILogger<OrderServices> logger)
{
    public Task<decimal> TakePayment(string orderId)
    {
        logger.LogInformation("Order {Id}: taking the payment", orderId);
        return Task.FromResult(49.95m);
    }

    public Task RequestShipment(string orderId, string item) => Log("Order {Id}: requesting shipment of {Item}", orderId, item);

    // a kettle is never shipped
    public Task<string?> FindShipment(string orderId, string item)
    {
        logger.LogInformation("Order {Id}: asking if it is shipped", orderId);
        return Task.FromResult(item == "Kettle" ? null : "TRACK-123");
    }

    public Task RefundPayment(string orderId, decimal amount) => Log("Order {Id}: refunding {Amount} EUR", orderId, amount);

    public Task CancelOrder(string orderId) => Log("Order {Id}: cancelled", orderId);

    public Task SendReceipt(string orderId, string trackingNumber) => Log("Order {Id}: complete, sending the receipt with {TrackingNumber}", orderId, trackingNumber);

    private Task Log(string message, params object[] args)
    {
        logger.LogInformation(message, args);
        return Task.CompletedTask;
    }
}
