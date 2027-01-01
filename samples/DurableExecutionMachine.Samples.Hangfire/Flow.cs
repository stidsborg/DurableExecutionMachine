using DurableExecutionMachine.Flows;
using DurableExecutionMachine.Hosting;
using Hangfire;
using Hangfire.Server;
using Hangfire.States;

namespace HangfireFlows;

/// <summary>
/// A Hangfire job whose Run method is a durable execution.
/// Hangfire owns the durability: the machine's serialized bytes are a parameter of the job, which is saved each time the flow asks for a sync.
/// A job that is run again, e.g. because its server crashed, is the same job with the same parameters, so it runs on from the bytes saved last.
/// When every part of the flow waits, the run ends and the job is scheduled for when the wait is over,
/// so a flow that waits does not take up a worker.
/// </summary>
/// <remarks>
/// The guarantees are Hangfire's. A step runs at least once, so it must be safe to repeat: a crash or a restart can repeat the steps that were running.
/// If the job is given to another worker while the first one still runs it, e.g. because the run takes longer than the storage's invisibility timeout,
/// steps that were saved can be repeated too.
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
            if (isSyncRequested)
            {
                Save(job, stm.StartSync().States);
                stm.CompleteSync();
            }
            else if (status != StateMachineStatus.Running)
                break;
        }

        // a timeout that expires from here on does not run the flow, as what it did would not be saved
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

        Save(job, machine);
        var waiting = new ScheduledState(at) { Reason = "The flow is waiting" };
        new BackgroundJobClient(job.Storage).ChangeState(job.BackgroundJob.Id, waiting, ProcessingState.StateName);
        // tells the worker that the job already has its next state
        throw new JobAbortedException();
    }

    private static void Save(PerformContext job, byte[] machine)
    {
        job.SetJobParameter(MachineParameter, machine);
        // ends the run if the server is stopping, which puts the job back in its queue, or if the job is no longer this worker's
        job.CancellationToken.ThrowIfCancellationRequested();
    }

    private async Task<Unit> RunFlow(TStart start, Context ctx)
    {
        await Run(start, ctx);
        return new Unit();
    }
}
