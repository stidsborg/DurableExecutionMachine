using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using DurableExecutionMachine.Flows;
using Hangfire;
using Hangfire.Common;
using Hangfire.InMemory;
using Hangfire.Server;
using Hangfire.States;
using Hangfire.Storage;
using HangfireFlows;

namespace DurableExecutionMachine.Tests;

// the flow adapter of the Hangfire sample. it runs in a Hangfire server with in-memory storage, unless a test says otherwise
[TestClass]
public class HangfireFlowTests
{
    [TestMethod]
    public async Task Job_IsScheduledWhileItsFlowWaits_AndRunsOnFromItsStoredSteps()
    {
        using var storage = new InMemoryStorage();
        var steps = new Steps();
        using var server = StartServer(storage, steps);

        var jobId = Enqueue<DelayFlow>(storage);

        await WaitFor(() => State(storage, jobId) == ScheduledState.StateName);
        CollectionAssert.AreEqual(new[] { "before" }, steps.Taken);

        await WaitFor(() => State(storage, jobId) == SucceededState.StateName);
        CollectionAssert.AreEqual(new[] { "before", "after" }, steps.Taken, "the first step is not repeated");
    }

    [TestMethod]
    public async Task Job_RunsOnFromItsStoredSteps_WhenItsServerIsStopped()
    {
        using var storage = new InMemoryStorage();
        var steps = new Steps();
        var jobId = "";
        using (var server = StartServer(storage, steps))
        {
            jobId = Enqueue<TwoStepFlow>(storage);
            await steps.FirstStarted.Task;
            server.SendStop();
            // the step ends while the server is stopping
            await Task.Delay(200);
            steps.EndFirst.SetResult();
        }

        CollectionAssert.AreEqual(new[] { "first" }, steps.Taken, "a server that is stopping does not start another step");

        using var otherServer = StartServer(storage, steps);
        await WaitFor(() => State(storage, jobId) == SucceededState.StateName);
        CollectionAssert.AreEqual(new[] { "first", "second" }, steps.Taken, "the step that ended during the stop is not repeated");
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task Job_StopsAtItsNextSync_WhenItIsDeleted(bool serverIsStopping)
    {
        using var storage = new InMemoryStorage();
        var steps = new Steps();
        using var server = StartServer(storage, steps);

        var jobId = Enqueue<TwoStepFlow>(storage);
        await steps.FirstStarted.Task;
        new BackgroundJobClient(storage).Delete(jobId);
        if (serverIsStopping)
        {
            server.SendStop();
            await Task.Delay(200);
        }
        steps.EndFirst.SetResult();

        await Task.Delay(500);
        CollectionAssert.AreEqual(new[] { "first" }, steps.Taken);
        Assert.AreEqual(DeletedState.StateName, State(storage, jobId));
        using var connection = storage.GetConnection();
        Assert.IsNull(connection.GetJobParameter(jobId, "Machine"), "a worker that has lost the job does not save its progress");
    }

    // calls the job directly, as worker A, so that worker B can take the job over at the worst moment: when A has checked that the job is its own
    // and is about to save
    [TestMethod]
    public async Task Job_DoesNotOverwriteTheProgressOfAnotherWorker_WhenItIsTakenOverDuringASave()
    {
        using var storage = new InMemoryStorage();
        var client = new BackgroundJobClient(storage);
        var jobId = Enqueue<TwoStepFlow>(storage);
        client.ChangeState(jobId, ProcessedBy("A"));

        Task? takeover = null;
        using var connection = storage.GetConnection();
        var connectionOfA = DispatchProxy.Create<IStorageConnection, InterceptedConnection>();
        var intercepted = (InterceptedConnection)connectionOfA;
        intercepted.Connection = connection;
        intercepted.BeforeSave = () =>
        {
            if (takeover is not null)
                return;

            takeover = Task.Run(() =>
            {
                client.ChangeState(jobId, ProcessedBy("B"));
                using var connectionOfB = storage.GetConnection();
                connectionOfB.SetJobParameter(jobId, "Machine", "saved by B");
            });
            // it only ends in time if nothing keeps B out while A saves
            takeover.Wait(TimeSpan.FromSeconds(1));
        };

        var steps = new Steps();
        steps.EndFirst.SetResult();
        var job = new BackgroundJob(jobId, Job.FromExpression<TwoStepFlow>(flow => flow.Execute("start", null!)), DateTime.UtcNow);
        try
        {
            await new TwoStepFlow(steps).Execute("start", new PerformContext(storage, connectionOfA, job, new JobCancellationToken(false)));
        }
        catch (JobAbortedException)
        {
            // A has found out that it lost the job
        }

        await takeover!;
        Assert.AreEqual("saved by B", connection.GetJobParameter(jobId, "Machine"));
    }

    [TestMethod]
    public async Task Job_FailsWithoutARetry_WhenTheFlowThrows()
    {
        using var storage = new InMemoryStorage();
        using var server = StartServer(storage, new Steps());

        var jobId = Enqueue<ThrowingFlow>(storage);

        await WaitFor(() => State(storage, jobId) == FailedState.StateName);
        StringAssert.Contains(FailureMessage(storage, jobId), "The flow is broken");
    }

    [TestMethod]
    public async Task Job_FailsWithoutARetry_WhenTheFlowWaitsForAMessage()
    {
        using var storage = new InMemoryStorage();
        using var server = StartServer(storage, new Steps());

        var jobId = Enqueue<MessageFlow>(storage);

        await WaitFor(() => State(storage, jobId) == FailedState.StateName);
        StringAssert.Contains(FailureMessage(storage, jobId), "a job cannot be sent a message");
    }

    [TestMethod]
    public async Task Job_StartsItsRetryCountOver_WhenItsFlowWaits()
    {
        using var storage = new InMemoryStorage();
        var jobId = Enqueue<DelayFlow>(storage);
        using var connection = storage.GetConnection();
        // as if earlier runs had failed
        connection.SetJobParameter(jobId, "RetryCount", "3");

        using var server = StartServer(storage, new Steps());

        await WaitFor(() => State(storage, jobId) == ScheduledState.StateName);
        Assert.AreEqual("0", connection.GetJobParameter(jobId, "RetryCount"));
    }

    // the sample stores its jobs in a file, so it runs in a process of its own that is killed
    [TestMethod]
    [Timeout(60_000)]
    public async Task Job_RunsOnFromItsStoredSteps_WhenItsProcessIsKilled()
    {
        var database = Path.Combine(Path.GetTempPath(), $"{Guid.NewGuid()}.db");
        var output = new List<string>();

        using (var process = StartSample(database))
        {
            // the payment is saved by then, as the next step has started
            while (await process.StandardOutput.ReadLineAsync() is { } line)
            {
                output.Add(line);
                if (line.Contains("Order order-1: requesting shipment"))
                    break;
            }

            process.Kill();
            await process.WaitForExitAsync();
        }

        using (var process = StartSample(database))
        {
            output.AddRange((await process.StandardOutput.ReadToEndAsync()).Split('\n'));
            await process.WaitForExitAsync();
        }

        var all = string.Join('\n', output);
        Assert.AreEqual(1, output.Count(line => line.Contains("Order order-1: taking the payment")), all);
        Assert.AreEqual(1, output.Count(line => line.Contains("Order order-1: complete")), all);
        Assert.AreEqual(1, output.Count(line => line.Contains("Order order-2: cancelled")), all);
    }

    private static Process StartSample(string database)
    {
        var sample = typeof(OrderFlow).Assembly.Location;
        return Process.Start(new ProcessStartInfo("dotnet", [sample, database]) { RedirectStandardOutput = true })!;
    }

    private static BackgroundJobServer StartServer(JobStorage storage, Steps steps)
        => new(
            new BackgroundJobServerOptions
            {
                Activator = new StepsActivator(steps),
                WorkerCount = 1,
                SchedulePollingInterval = TimeSpan.FromMilliseconds(100),
                // a job is told at once that its server is stopping
                StopTimeout = TimeSpan.Zero
            },
            storage
        );

    private static string Enqueue<TFlow>(JobStorage storage) where TFlow : Flow<string>
        => new BackgroundJobClient(storage).Enqueue<TFlow>(flow => flow.Execute("start", null!));

    // Hangfire's constructor is internal
    private static IState ProcessedBy(string worker)
        => (IState)Activator.CreateInstance(typeof(ProcessingState), BindingFlags.Instance | BindingFlags.NonPublic, null, ["server", worker], null)!;

    private static string? State(JobStorage storage, string jobId)
    {
        using var connection = storage.GetConnection();
        return connection.GetStateData(jobId)?.Name;
    }

    private static string FailureMessage(JobStorage storage, string jobId)
    {
        using var connection = storage.GetConnection();
        return connection.GetStateData(jobId).Data["ExceptionMessage"];
    }

    private static async Task WaitFor(Func<bool> condition)
    {
        for (var i = 0; i < 100 && !condition(); i++)
            await Task.Delay(100);
        Assert.IsTrue(condition());
    }

    // the steps the flows have taken, and how a test holds the first one
    public class Steps
    {
        private readonly ConcurrentQueue<string> _taken = new();
        public string[] Taken => _taken.ToArray();
        public TaskCompletionSource FirstStarted { get; } = new();
        public TaskCompletionSource EndFirst { get; } = new();

        public Task Take(string step)
        {
            _taken.Enqueue(step);
            return Task.CompletedTask;
        }
    }

    // calls back right before the machine is saved
    public class InterceptedConnection : DispatchProxy
    {
        public IStorageConnection Connection { get; set; } = null!;
        public Action BeforeSave { get; set; } = null!;

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (method!.Name == nameof(IStorageConnection.SetJobParameter) && args![1] is "Machine")
                BeforeSave();

            return method.Invoke(Connection, BindingFlags.DoNotWrapExceptions, null, args, null);
        }
    }

    private class StepsActivator(Steps steps) : JobActivator
    {
        public override object ActivateJob(Type jobType) => Activator.CreateInstance(jobType, steps)!;
    }

    public class DelayFlow(Steps steps) : Flow<string>
    {
        protected override async Task Run(string start, Context ctx)
        {
            await ctx.Capture(() => steps.Take("before"));
            await ctx.Delay(TimeSpan.FromSeconds(1));
            await ctx.Capture(() => steps.Take("after"));
        }
    }

    public class TwoStepFlow(Steps steps) : Flow<string>
    {
        protected override async Task Run(string start, Context ctx)
        {
            await ctx.Capture(async () =>
            {
                await steps.Take("first");
                steps.FirstStarted.TrySetResult();
                await steps.EndFirst.Task;
            });
            await ctx.Capture(() => steps.Take("second"));
        }
    }

    public class ThrowingFlow(Steps steps) : Flow<string>
    {
        protected override Task Run(string start, Context ctx)
            => ctx.Capture(async () =>
            {
                await steps.Take("throw");
                throw new InvalidOperationException("The flow is broken");
            });
    }

    public class MessageFlow(Steps steps) : Flow<string>
    {
        protected override async Task Run(string start, Context ctx)
        {
            await ctx.Message<string>();
            await steps.Take("message");
        }
    }
}
