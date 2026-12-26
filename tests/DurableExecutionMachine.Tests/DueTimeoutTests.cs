using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

// a machine that is resumed after the timeout its flow waits with has passed
[TestClass]
public class DueTimeoutTests
{
    [TestMethod]
    public async Task Resume_WithADueTimeout_RunsTheFlowOn_BeforeASuspensionCompletes()
    {
        using var stm = Factory.Deserialize(Flow, await PersistUntilTheTimeoutIsDue());

        stm.Resume();
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(StateMachineStatus.Completed, stm.Status, "the flow does not wait for the timer");
        Assert.AreEqual("timed out", stm.Completion());
    }

    [TestMethod]
    public async Task Resume_WithADueTimeout_AndADeliveredMessage_PrefersTheMessage()
    {
        using var stm = Factory.Deserialize(Flow, await PersistUntilTheTimeoutIsDue());

        stm.DeliverMessage("hello");
        stm.Resume();
        await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.AreEqual(StateMachineStatus.Completed, stm.Status);
        Assert.AreEqual("hello", stm.Completion());
    }

    private static readonly StateMachineFactory<LambdaFlow<string, string>, string, string> Factory = new();

    private static readonly LambdaFlow<string, string> Flow = new(
        async (_, ctx) => await ctx.Message<string>(timeout: TimeSpan.FromMilliseconds(500)) ?? "timed out"
    );

    private static async Task<byte[]> PersistUntilTheTimeoutIsDue()
    {
        SerializedStateMachine snapshot;
        using (var stm = Factory.New(Flow))
        {
            stm.Start("param");
            await stm.Suspend().WaitAsync(TimeSpan.FromSeconds(5));
            snapshot = stm.Serialize();
        }

        Assert.IsNotNull(snapshot.ResumeAt);
        while (snapshot.ResumeAt >= DateTime.UtcNow)
            await Task.Delay(10);

        return snapshot.States;
    }
}
