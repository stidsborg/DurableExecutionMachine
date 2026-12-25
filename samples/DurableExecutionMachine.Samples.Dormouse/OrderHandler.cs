using Dormouse.Messages;
using Microsoft.Extensions.Logging;

namespace Dormouse;

/// <summary>
/// Ordinary Wolverine handlers, outside of the flow, for the messages the flow publishes. They stand in for the payment and shipping services.
/// Wolverine publishes a returned message, so it is the reply the flow waits for.
/// </summary>
public static class OrderHandler
{
    public static PaymentReceived Handle(RequestPayment command, ILogger<OrderFlow> logger)
    {
        logger.LogInformation("Order {Id}: taking the payment", command.OrderId);
        return new PaymentReceived(command.OrderId, 49.95m);
    }

    // a kettle is never shipped: no message is published for null, so the flow times out
    public static OrderShipped? Handle(ShipOrder command, ILogger<OrderFlow> logger)
    {
        logger.LogInformation("Order {Id}: shipping {Item}", command.OrderId, command.Item);
        return command.Item == "Kettle" ? null : new OrderShipped(command.OrderId, "TRACK-123");
    }

    public static void Handle(RefundPayment command, ILogger<OrderFlow> logger)
        => logger.LogInformation("Order {Id}: refunding {Amount} EUR", command.OrderId, command.Amount);

    public static void Handle(CancelOrder command, ILogger<OrderFlow> logger)
        => logger.LogInformation("Order {Id}: cancelled", command.OrderId);

    public static void Handle(OrderCompleted completed, ILogger<OrderFlow> logger)
        => logger.LogInformation("Order {Id}: complete, sending the receipt", completed.OrderId);
}
