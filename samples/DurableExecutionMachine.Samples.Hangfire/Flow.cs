using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using Hangfire;
using Hangfire.Server;
using Hangfire.States;
using Hangfire.Storage;

namespace HangfireFlows;

/// <summary>
/// A Hangfire job whose Run method is a durable execution.
/// Hangfire owns the durability: the machine's serialized bytes are a parameter of the job, which is saved each time the flow asks for a sync.
/// A job that is run again, e.g. because its server crashed, is the same job with the same parameters, so it runs on from the bytes saved last.
/// When every part of the flow waits, the run ends and the job is scheduled for when the wait is over,
/// so a flow that waits does not take up a worker.
/// </summary>
/// <remarks>
/// A job cannot be sent a message, so the flow can wait for a time (<c>ctx.Delay</c>), but not for a message.
/// A flow that throws has ended: its job fails and is not retried, as the failure is stored and a replay would only throw it again.
/// A step that should be retried does so inside its capture. Hangfire retries the job when anything else fails, e.g. saving the machine.
/// </remarks>
[AutomaticRetry(ExceptOn = [typeof(FatalWorkflowException), typeof(NotSupportedException)])]
public abstract class Flow<TStart> where TStart : notnull
{
    private const string MachineParameter = "Machine";

    private static StateMachineFactory<TStart, Unit> Factory { get; } = new();

    protected abstract Task Run(TStart start, Context ctx);

    /// <summary>The job's method. Enqueue it with null for <paramref name="job"/>, which Hangfire replaces when it runs the job.</summary>
    public async Task Execute(TStart start, PerformContext job)
    {
        var worker = CurrentWorker(job);
        // ends the run if the job was lost before the id was read, as it could then be another worker's
        job.CancellationToken.ThrowIfCancellationRequested();
        var saved = job.GetJobParameter<byte[]?>(MachineParameter);
        // the machine only lives for the run. disposing it stops its timer
        using var stm = saved is null ? Factory.New(RunFlow) : Factory.Deserialize(RunFlow, saved);
        if (saved is null)
            stm.Start(start);
        else
            stm.Resume();

        while (true)
        {
            var (status, isSyncRequested) = await stm.NextQuiescenceOrSync();
            // the server is stopping, so no new step is started. the job runs on from here in another run
            if (job.CancellationToken.ShutdownToken.IsCancellationRequested)
                break;

            if (isSyncRequested)
            {
                Save(job, worker, stm.StartSync().States);
                stm.CompleteSync();
            }
            else if (status != StateMachineStatus.Running)
                break;
        }

        // the parts of the flow still running go on to their next wait or sync first, so what they have done is saved and not repeated
        await stm.Suspend();

        if (stm.IsCompleted)
        {
            // throws if the flow did, which fails the job
            stm.Completion();
            return;
        }

        var (machine, resumeAt) = stm.Serialize();
        if (resumeAt is not { } at)
            throw new NotSupportedException("The flow waits for a message without a timeout, but a job cannot be sent a message, so the wait would never end");

        Save(job, worker, machine);
        // the run went well. Hangfire itself never starts the count over, so the failures of a long flow would add up until it is not retried
        job.SetJobParameter("RetryCount", 0);
        var waiting = new ScheduledState(at) { Reason = "The flow is waiting" };
        new BackgroundJobClient(job.Storage).ChangeState(job.BackgroundJob.Id, waiting, ProcessingState.StateName);
        // tells the worker that the job already has its next state
        throw new JobAbortedException();
    }

    private static void Save(PerformContext job, string? worker, byte[] machine)
    {
        // Hangfire gives a job to another worker only under this lock, so that cannot happen between the check and the write
        using var _ = job.Connection.AcquireDistributedJobLock(job.BackgroundJob.Id, TimeSpan.FromSeconds(15));

        // the job is no longer this worker's: it has been deleted, or Hangfire took the worker for dead and gave the job to another one,
        // whose progress must not be overwritten. the job's cancellation token does not tell when the server is stopping
        if (CurrentWorker(job) != worker)
            throw new JobAbortedException();

        job.SetJobParameter(MachineParameter, machine);
    }

    // null if no worker is processing the job
    private static string? CurrentWorker(PerformContext job)
        => job.Connection.GetStateData(job.BackgroundJob.Id)?.Data.TryGetValue("WorkerId", out var worker) == true ? worker : null;

    private async Task<Unit> RunFlow(TStart start, Context ctx)
    {
        await Run(start, ctx);
        return new Unit();
    }
}
