using System.Text;
using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Serialization;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class MsgPackSerializerTests
{
    [TestMethod]
    public async Task FlowResumesWithTheSameValues()
    {
        var factory = new StateMachineFactory<Order, string>(new MsgPackSerializer());
        var captures = 0;
        var seen = new List<string>();
        async Task<string> Run(Order order, Context ctx)
        {
            var at = await ctx.Capture(() => { captures++; return DateTime.Now; });
            var numbers = await ctx.Capture<IReadOnlyList<int>>(() => { captures++; return [1, 2, 3]; });
            var lines = await ctx.WhenAll<Line>([
                () => ctx.Capture(() => { captures++; return new Line("a", 1.50m); }),
                () => ctx.Capture(() => { captures++; return new Line("b", 2m); })
            ]);
            seen.Add($"{order} {at:O} {at.Kind} {string.Join(",", numbers)} {string.Join<Line>(",", lines)}");

            var approval = await ctx.Message<Approval>(TimeSpan.FromDays(1));
            return $"{order.Id} approved by {approval?.By}";
        }

        var first = factory.New(Run);
        first.Start(new Order("order-1", Quantity: 2));
        await TestHost.RunUntilQuiescent(first);
        var bytes = first.StartSync().States;
        first.Dispose();
        Assert.IsFalse(Encoding.UTF8.GetString(bytes).Contains("\"order-1\"")); // as JSON the string would be in quotes

        var resumed = factory.Deserialize(Run, bytes);
        resumed.Resume();
        resumed.DeliverMessage(new Approval("Peter"));
        await TestHost.RunUntilQuiescent(resumed);

        Assert.AreEqual("order-1 approved by Peter", resumed.Completion());
        Assert.AreEqual(4, captures);
        Assert.HasCount(2, seen);
        Assert.AreEqual(seen[0], seen[1]);
    }

    [TestMethod]
    [DataRow(DateTimeKind.Local)]
    [DataRow(DateTimeKind.Utc)]
    [DataRow(DateTimeKind.Unspecified)]
    public void DateTimeKeepsItsTicksAndKind(DateTimeKind kind)
    {
        var value = new DateTime(2026, 12, 27, 8, 30, 0, kind).AddTicks(1234567);

        var restored = RoundTrip<DateTime>(value);

        Assert.AreEqual(value.Ticks, restored.Ticks);
        Assert.AreEqual(kind, restored.Kind);
    }

    [TestMethod]
    public void StateCanBeRead_AfterAMemberIsAddedToTheType()
        => Assert.AreEqual(new OrderWithNote("order-1", Quantity: 2, Note: null), RoundTrip<OrderWithNote>(new Order("order-1", Quantity: 2)));

    [TestMethod]
    public void NullInANonNullableMemberRoundTrips()
        => Assert.AreEqual(new Order(null!, Quantity: 2), RoundTrip<Order>(new Order(null!, Quantity: 2)));

    private static T RoundTrip<T>(object value)
    {
        var serializer = new MsgPackSerializer();
        return (T)serializer.Deserialize(serializer.Serialize(value, value.GetType()), typeof(T));
    }

    private record Order(string Id, int Quantity);
    private record OrderWithNote(string Id, int Quantity, string? Note);
    private record Line(string Product, decimal Price);
    private record Approval(string By);
}
