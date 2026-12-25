using Dormouse.Messages;
using DurableExecutionMachine.Flows;

namespace Dormouse;

/// <summary>
/// The order saga written as straight-line code: the order is paid and then shipped.
/// If the payment or the shipment takes too long, what was done so far is undone and the order is cancelled.
/// Run is replayed from the start on every message, and the captures make its side effects happen once.
/// </summary>
public class OrderFlow : Flow<StartOrder, PaymentReceived, OrderShipped>
{
    protected override async Task Run(StartOrder start, Context ctx)
    {
        var orderId = start.OrderId;

        await Publish(ctx, new RequestPayment(orderId));
        if (await ctx.Message<PaymentReceived>(timeout: TimeSpan.FromSeconds(5)) is not { } payment)
        {
            await Publish(ctx, new CancelOrder(orderId));
            return;
        }

        await Publish(ctx, new ShipOrder(orderId, start.Item));
        if (await ctx.Message<OrderShipped>(timeout: TimeSpan.FromSeconds(5)) is null)
        {
            await Publish(ctx, new RefundPayment(orderId, payment.Amount));
            await Publish(ctx, new CancelOrder(orderId));
            return;
        }

        await Publish(ctx, new OrderCompleted(orderId));
    }

    // published from a capture, as a message published outside of one would be published again on every replay
    private Task Publish<T>(Context ctx, T message)
        => ctx.Capture(async () => await Bus.PublishAsync(message));
}
