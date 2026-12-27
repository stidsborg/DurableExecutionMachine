using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using DurableExecutionMachine.Runtime;
using DurableExecutionMachine.Storage;

namespace DurableExecutionMachine.Tests;

// with flush, which is the default, Message and Delay return only once their result is synced
[TestClass]
public class MessageFlushTests
{
    [TestMethod]
    public async Task Message_ReturnsTheMessage_OnlyAfterASync()
    {
        using var stm = Start(ctx => ctx.Message<string>());
        stm.DeliverMessage("hello");

        await AssertCompletesOnlyAfterASync(stm, syncedResult: "hello");
        Assert.AreEqual("hello", stm.Completion());
    }

    [TestMethod]
    public async Task Message_ReturnsItsTimeout_OnlyAfterASync()
    {
        using var stm = Start(async ctx => await ctx.Message<string>(timeout: TimeSpan.Zero) ?? "timed out");

        await AssertCompletesOnlyAfterASync(stm, syncedResult: null);
        Assert.AreEqual("timed out", stm.Completion());
    }

    [TestMethod]
    public async Task Delay_Returns_OnlyAfterASync()
    {
        using var stm = Start(async ctx =>
        {
            await ctx.Delay(TimeSpan.Zero);
            return "done";
        });

        await AssertCompletesOnlyAfterASync(stm, syncedResult: null);
    }

    [TestMethod]
    public async Task MessageAndDelay_ReturnWithoutASync_WhenFlushIsFalse()
    {
        using var stm = Start(async ctx =>
        {
            await ctx.Delay(TimeSpan.Zero, flush: false);
            return await ctx.Message<string>(flush: false);
        });
        stm.DeliverMessage("hello");

        await AssertCompletesWithoutASync(stm);
    }

    [TestMethod]
    public async Task AStoredMessage_IsReturnedWithoutASync_OnReplay()
    {
        var factory = new StateMachineFactory<string, string>();
        Task<string> Run(string param, Context ctx) => ctx.Message<string>();

        using var first = factory.New(Run);
        first.Start("param");
        first.DeliverMessage("hello");
        await first.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));

        using var resumed = factory.Deserialize(Run, first.StartSync().States);
        resumed.Resume();

        await AssertCompletesWithoutASync(resumed);
        Assert.AreEqual("hello", resumed.Completion());
    }

    // it is not stored, so on replay the wait is cancelled again. were it synced, a host that reloads the machine at each sync would never get past it
    [TestMethod]
    public async Task ACancelledWait_EndsWithoutASync()
    {
        using var stm = Start(ctx => ctx.WhenAny(
            [
                ct => ctx.Message<string>(ct),
                async ct => { await ctx.Delay(TimeSpan.FromHours(1), ct); return "loser"; },
                _ => Task.FromResult("winner")
            ],
            flush: false
        ));

        await AssertCompletesWithoutASync(stm);
        Assert.AreEqual("winner", stm.Completion());
    }

    private static StateMachine<string, string> Start(Func<Context, Task<string>> flow)
    {
        var stm = new StateMachineFactory<string, string>().New((_, ctx) => flow(ctx));
        stm.Start("param");
        return stm;
    }

    private static async Task AssertCompletesOnlyAfterASync(StateMachine<string, string> stm, string? syncedResult)
    {
        var requested = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(new StatusAndSync(StateMachineStatus.Running, IsSyncRequested: true), requested);

        var synced = States.DeserializeToDictionary(stm.StartSync().States);
        Assert.AreEqual(syncedResult, synced[new ExecutionScopeId("0")]);
        Assert.AreNotEqual(StateMachineStatus.Completed, stm.Status, "the flow waits until the sync completes");

        stm.CompleteSync();
        await AssertCompletesWithoutASync(stm);
    }

    private static async Task AssertCompletesWithoutASync(StateMachine<string, string> stm)
    {
        var result = await stm.NextQuiescenceOrSync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.AreEqual(new StatusAndSync(StateMachineStatus.Completed, IsSyncRequested: false), result);
    }
}
