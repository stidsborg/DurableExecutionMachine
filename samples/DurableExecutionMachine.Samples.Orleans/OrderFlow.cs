using DurableExecutionMachine.Flows;

namespace OrleansFlows;

public interface IOrderFlow : IFlow<StartOrder>;

/// <summary>
/// The order saga written as straight-line code: the order is paid and then shipped.
/// If the shipment takes too long, what was done so far is undone and the order is cancelled.
/// Run is replayed from the start in every turn, and the captures make its side effects happen once.
/// </summary>
public class OrderFlow(OrderServices services) : Flow<StartOrder>, IOrderFlow
{
    protected override async Task Run(StartOrder start, Context ctx)
    {
        var orderId = this.GetPrimaryKeyString();

        var amount = await ctx.Capture(() => services.TakePayment(orderId));
        await ctx.Capture(() => services.RequestShipment(orderId, start.Item));

        if (await ctx.Message<OrderShipped>(timeout: TimeSpan.FromSeconds(5)) is not { } shipped)
        {
            await ctx.Capture(() => services.RefundPayment(orderId, amount));
            await ctx.Capture(() => services.CancelOrder(orderId));
            return;
        }

        await ctx.Capture(() => services.SendReceipt(orderId, shipped.TrackingNumber));
    }
}
