using System.Collections.Concurrent;
using DurableExecutionMachine.Flows;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.TestingHost;
using OrleansFlows;

namespace DurableExecutionMachine.Tests;

// the flow adapter of the Orleans sample, in a silo with in-memory storage and reminders
[TestClass]
public class OrleansFlowTests
{
    [TestMethod]
    public async Task Flow_RunsOnFromItsStoredSteps_WhenAMessageIsDelivered()
    {
        await using var cluster = await StartCluster();
        var steps = Steps(cluster);
        var flow = cluster.Client.GetGrain<IApprovalFlow>("1");

        await flow.Start(new RequestApproval(Timeout: TimeSpan.FromMinutes(10)));
        CollectionAssert.AreEqual(new[] { "requested" }, steps.ToArray());

        await flow.Deliver(new Approval("Alice"));
        CollectionAssert.AreEqual(new[] { "requested", "approved by Alice" }, steps.ToArray(), "the first step is not repeated");
    }

    [TestMethod]
    public async Task Flow_IsWokenUpByItsReminder_WhenATimeoutExpires()
    {
        await using var cluster = await StartCluster();
        var steps = Steps(cluster);

        await cluster.Client.GetGrain<IApprovalFlow>("1").Start(new RequestApproval(Timeout: TimeSpan.FromSeconds(2)));

        for (var i = 0; i < 100 && steps.Count < 2; i++)
            await Task.Delay(100);
        CollectionAssert.AreEqual(new[] { "requested", "timed out" }, steps.ToArray());
    }

    [TestMethod]
    public async Task Flow_RunsOnce_WhenItIsCalledAgain()
    {
        await using var cluster = await StartCluster();
        var steps = Steps(cluster);
        var flow = cluster.Client.GetGrain<IApprovalFlow>("1");
        var request = new RequestApproval(Timeout: TimeSpan.FromMinutes(10));

        await flow.Start(request);
        await flow.Start(request);
        await flow.Deliver(new Approval("Alice"));
        // the flow has completed
        await flow.Start(request);
        await flow.Deliver(new Approval("Bob"));

        CollectionAssert.AreEqual(new[] { "requested", "approved by Alice" }, steps.ToArray());
    }

    [TestMethod]
    public async Task Caller_GetsTheException_WhenTheFlowThrows()
    {
        await using var cluster = await StartCluster();
        var flow = cluster.Client.GetGrain<IApprovalFlow>("1");
        await flow.Start(new RequestApproval(Timeout: TimeSpan.FromMinutes(10)));

        var exception = await Assert.ThrowsExactlyAsync<FlowFailedException>(() => flow.Deliver(new Approval(By: "")));

        StringAssert.Contains(exception.Message, "The approver has no name");
    }

    private static async Task<InProcessTestCluster> StartCluster()
    {
        var builder = new InProcessTestClusterBuilder(initialSilosCount: 1);
        builder.ConfigureSilo((_, silo) =>
        {
            silo.Services.AddSingleton<ConcurrentQueue<string>>();
            silo.AddMemoryGrainStorageAsDefault().UseInMemoryReminderService();
        });

        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    // the steps the flows have run
    private static ConcurrentQueue<string> Steps(InProcessTestCluster cluster)
        => cluster.GetSiloServiceProvider().GetRequiredService<ConcurrentQueue<string>>();
}

[GenerateSerializer]
public record RequestApproval(TimeSpan Timeout);

[GenerateSerializer]
public record Approval(string By);

public interface IApprovalFlow : IFlow<RequestApproval>;

public class ApprovalFlow(ConcurrentQueue<string> steps) : OrleansFlows.Flow<RequestApproval>, IApprovalFlow
{
    protected override async Task Run(RequestApproval request, Context ctx)
    {
        await ctx.Capture(() => Step("requested"));
        var approval = await ctx.Message<Approval>(request.Timeout);
        if (approval?.By == "")
            throw new InvalidOperationException("The approver has no name");

        await ctx.Capture(() => Step(approval is null ? "timed out" : $"approved by {approval.By}"));
    }

    private Task Step(string step)
    {
        steps.Enqueue(step);
        return Task.CompletedTask;
    }
}
