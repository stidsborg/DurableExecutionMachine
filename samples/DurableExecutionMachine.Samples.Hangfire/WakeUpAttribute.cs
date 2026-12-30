using Hangfire.Common;
using Hangfire.Server;
using Hangfire.States;

namespace HangfireFlows;

/// <summary>
/// Schedules the job of a flow that waits. Hangfire asks its filters for the job's next state when a run has returned,
/// which would otherwise be succeeded.
/// </summary>
public class WakeUpAttribute : JobFilterAttribute, IElectStateFilter
{
    private const string Key = "WakeUpAt";

    // the items of a run are passed on to the filters when it has returned
    internal static void WakeUpAt(DateTime at, PerformContext job) => job.Items[Key] = at;

    public void OnStateElection(ElectStateContext context)
    {
        if (context.CandidateState is SucceededState && context.CustomData?.TryGetValue(Key, out var value) == true && value is DateTime at)
            // Hangfire rounds the time down to a whole second. the flow would still be waiting then, so it is set a second later
            context.CandidateState = new ScheduledState(at.AddSeconds(1)) { Reason = "The flow is waiting" };
    }
}
