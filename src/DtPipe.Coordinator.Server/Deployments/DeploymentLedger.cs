using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Runs;

namespace DtPipe.Coordinator.Server.Deployments;

/// <summary>
/// What the deployments and the run queue share, and the one lock that guards it: the deployments by pipeline, the
/// pipeline deployed last, and the runs, each in exactly one of two lists until it finishes - waiting to be sent, then
/// sent (waiting on its deployment's gate, then running). A decision that reads both sides, a deployment refused while a
/// run of its pipeline is queued, a run accepted only on a deployment that is not failed, is taken under <see cref="Lock"/>.
/// </summary>
internal sealed class DeploymentLedger
{
    public readonly object Lock = new();
    public readonly Dictionary<string, Deployment> Deployments = new(StringComparer.Ordinal);
    public readonly List<Ticket> Queued = [];
    public readonly List<Ticket> Sent = [];
    public string? LastDeployed;

    /// <summary>The runs in flight, oldest first, then the waiting ones in the order they came. The caller holds <see cref="Lock"/>.</summary>
    public IEnumerable<Ticket> Active() =>
        Sent.Where(t => t.Running).OrderBy(t => t.View.StartedAt)
            .Concat(Sent.Where(t => !t.Running).Concat(Queued).OrderBy(t => t.View.QueuedAt));

    /// <summary>Refuses a deployment change while a run of the pipeline is queued or in flight. The caller holds <see cref="Lock"/>.</summary>
    public void ThrowIfBusy(string pipelineId)
    {
        if (Sent.Concat(Queued).Any(t => t.View.PipelineId == pipelineId))
            throw new ConflictException($"A run of '{pipelineId}' is queued or in flight.");
    }
}

/// <summary>
/// A deployment: a plan fixed by hand (<see cref="Armed"/> null, in memory only) or a library pipeline armed at a commit
/// (<see cref="Armed"/>, persisted), whose plan is computed at each launch. <see cref="Plan"/> is the fixed plan, or the last plan
/// computed for an armed deployment (null until one is).
/// </summary>
internal sealed class Deployment
{
    public required string PipelineId;
    public DistributionPlan? Plan;
    public ArmedDeployment? Armed;
    /// <summary>The armed job's text, read from the library once.</summary>
    public string? Job;
    public required string Origin;
    public required DateTimeOffset DeployedAt;
    public DeploymentState State = DeploymentState.Deploying;
    public string? Message;
    public readonly SemaphoreSlim Gate = new(1, 1);

    /// <summary>What the pages and runs call the plan deployed: the fixed plan's id, or the pipeline at its armed commit.</summary>
    public string PlanId => Armed is { } armed ? $"{PipelineId}@{armed.Commit[..Math.Min(8, armed.Commit.Length)]}" : Plan!.Id;
}

internal sealed class Ticket(RunView view)
{
    public RunView View = view;
    public readonly CancellationTokenSource Cancel = new();
    /// <summary>The resource claim it holds, from when it is sent until it finishes.</summary>
    public RunDispatch.ResourceClaim Claim = new("", new HashSet<string>(), new HashSet<string>());
    /// <summary>The data nodes it holds, from when it is sent until it finishes.</summary>
    public IReadOnlySet<string> Held => Claim.DataNodes;
    /// <summary>
    /// The values that key its cursors: <c>CursorKeeper.LaunchKey</c> when it is queued, <c>CursorKeeper.RunKey</c> once its plan is
    /// made. Changed under the ledger's lock only.
    /// </summary>
    public IReadOnlyDictionary<string, string> CursorKey = CursorKeeper.NoKey;
    public bool Running => View.State == RunState.Running;
}
