using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Tests;

[TestClass]
public class QuiescenceTests
{
    [TestMethod]
    public async Task Quiescence_WaitsForRunningCapture_AndCompletesWhenFlowWaitsForMessage()
    {
        var gates = new Gates();
        var stm = NewStateMachine(gates, waitForMessageFirst: false);
        stm.Start("param");
        await gates.InCapture.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var quiescence = stm.Quiescence();
        Assert.IsFalse(quiescence.IsCompleted, "the capture is still running");

        gates.ReleaseCapture.SetResult();
        await quiescence.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(stm.IsCompleted, "the flow should be waiting for the message");
    }

    [TestMethod]
    public async Task Quiescence_CanBeAwaitedAgain_AfterTheFlowRunsAgain()
    {
        var gates = new Gates();
        var stm = NewStateMachine(gates, waitForMessageFirst: true);
        stm.Start("param");
        await stm.Quiescence().WaitAsync(TimeSpan.FromSeconds(5));

        stm.DeliverMessage("hello");
        await gates.InCapture.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var quiescence = stm.Quiescence();
        Assert.IsFalse(quiescence.IsCompleted, "the capture is still running");

        gates.ReleaseCapture.SetResult();
        await quiescence.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(stm.IsCompleted, "the flow should be waiting for the second message");
    }

    private sealed class Gates
    {
        public TaskCompletionSource InCapture { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseCapture { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private static StateMachine<LambdaFlow<string, string>, string, string> NewStateMachine(Gates gates, bool waitForMessageFirst)
        => TestHost.NewStateMachine<string, string>(
            async (_, ctx) =>
            {
                if (waitForMessageFirst)
                    await ctx.Message<string>();

                await ctx.Capture(async () =>
                {
                    gates.InCapture.SetResult();
                    await gates.ReleaseCapture.Task;
                    return 1;
                }, flush: false);

                return await ctx.Message<string>();
            }
        );
}
