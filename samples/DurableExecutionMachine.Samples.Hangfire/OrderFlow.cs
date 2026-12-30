using DurableExecutionMachine.Flows;

namespace HangfireFlows;

/// <summary>
/// The order saga written as straight-line code: the order is paid and then shipped.
/// If the shipment takes too long, what was done so far is undone and the order is cancelled.
/// Run is replayed from the start in every run of the job, and the captures make its side effects happen once.
/// </summary>
public class OrderFlow(OrderServices services) : Flow<StartOrder>
{
    protected override async Task Run(StartOrder start, Context ctx)
    {
        var (orderId, item) = start;

        var amount = await ctx.Capture(() => services.TakePayment(orderId));
        await ctx.Capture(() => services.RequestShipment(orderId, item));

        // a job cannot be told that the order is shipped, so it asks. it is not running in between
        for (var i = 0; i < 3; i++)
        {
            await ctx.Delay(TimeSpan.FromSeconds(1));
            if (await ctx.Capture(() => services.FindShipment(orderId, item)) is { } trackingNumber)
            {
                await ctx.Capture(() => services.SendReceipt(orderId, trackingNumber));
                return;
            }
        }

        await ctx.Capture(() => services.RefundPayment(orderId, amount));
        await ctx.Capture(() => services.CancelOrder(orderId));
    }
}
