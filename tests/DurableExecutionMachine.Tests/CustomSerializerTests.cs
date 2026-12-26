using System.Text;
using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Serialization;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class CustomSerializerTests
{
    [TestMethod]
    public async Task ValuesRoundTrip_ThroughTheSerializerGivenToTheFactory()
    {
        var factory = new StateMachineFactory<int, string>(new PlainTextSerializer());
        var captures = 0;
        async Task<string> Run(int param, Context ctx)
        {
            var captured = await ctx.Capture(() => { captures++; return "captured"; });
            await ctx.Capture(async () => { captures++; await Task.Yield(); }); // no result, so nothing for the serializer to handle
            var message = await ctx.Message<string>();
            return $"{param} {captured} {message}";
        }

        var first = factory.New(Run);
        first.Start(param: 7);
        await TestHost.RunUntilQuiescent(first);
        var bytes = first.StartSync().States;
        first.Dispose();

        // as JSON the string would be in quotes
        var text = Encoding.UTF8.GetString(bytes);
        StringAssert.Contains(text, "<captured>");
        Assert.IsFalse(text.Contains("\"captured\""));

        var resumed = factory.Deserialize(Run, bytes);
        resumed.Resume();
        resumed.DeliverMessage("message");
        await TestHost.RunUntilQuiescent(resumed);

        Assert.AreEqual("7 captured message", resumed.Completion());
        Assert.AreEqual(2, captures);
    }

    [TestMethod]
    public async Task TheMachinesOwnValues_AreNotPassedToTheSerializer()
    {
        var factory = new StateMachineFactory<Order, string>(new OrderSerializer());
        async Task<string> Run(Order param, Context ctx)
        {
            var message = await ctx.Message<Order>();
            var winner = await ctx.WhenAny<Order?>([
                _ => ctx.Capture<Order?>(() => new Order("winner")),
                // ignores its token, so the WhenAny waits for it after the winner is stored
                _ => ctx.Message<Order>(timeout: TimeSpan.FromDays(1))
            ]);
            return $"{param.Id} {message.Id} {winner!.Id}";
        }

        // the state holds a message id, an idempotency key, a timeout and the index of the winner
        var first = factory.New(Run);
        first.Start(new Order("param"));
        first.DeliverMessage(new Order("message"), idempotencyKey: "key");
        await TestHost.RunUntilQuiescent(first);
        var bytes = first.StartSync().States;
        first.Dispose();

        var resumed = factory.Deserialize(Run, bytes);
        resumed.Resume();
        resumed.DeliverMessage(new Order("duplicate"), idempotencyKey: "key");
        Assert.AreEqual(StateMachineStatus.Quiescent, await TestHost.RunUntilQuiescent(resumed));

        resumed.DeliverMessage(new Order("last"), idempotencyKey: "another key");
        await TestHost.RunUntilQuiescent(resumed);

        Assert.AreEqual("param message winner", resumed.Completion());
    }

    private record Order(string Id);

    // fails for any other type
    private class OrderSerializer : ISerializer
    {
        public byte[] Serialize(object value, Type type) => Encoding.UTF8.GetBytes(((Order) value).Id);
        public object Deserialize(byte[] bytes, Type type)
            => type == typeof(Order) ? new Order(Encoding.UTF8.GetString(bytes)) : throw new NotSupportedException(type.FullName);
    }

    // not JSON: writes a value as <value>
    private class PlainTextSerializer : ISerializer
    {
        public byte[] Serialize(object value, Type type) => Encoding.UTF8.GetBytes($"<{value}>");
        public object Deserialize(byte[] bytes, Type type) => Convert.ChangeType(Encoding.UTF8.GetString(bytes)[1..^1], type);
    }
}
