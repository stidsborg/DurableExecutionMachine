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

    // not JSON: writes a value as <value>
    private class PlainTextSerializer : ISerializer
    {
        public byte[] Serialize(object value, Type type) => Encoding.UTF8.GetBytes($"<{value}>");
        public object Deserialize(byte[] bytes, Type type) => Convert.ChangeType(Encoding.UTF8.GetString(bytes)[1..^1], type);
    }
}
