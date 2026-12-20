using System.Text.Json.Serialization;
using DtPipe.Coordinator;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Coordinator.Server.Stores;
using TransportR.Hub;

namespace DtPipe.Coordinator.Server.Deployments;

/// <summary>A request the server refuses in its current state (HTTP 409).</summary>
public sealed class ConflictException(string message) : Exception(message);

/// <summary><paramref name="Replicas"/>: how many replicas of the node could run the fragment now, which is what a run needs.</summary>
public sealed record DeployedFragment(string Name, string Node, string Version, int? Replicas = null);

public sealed record DeploymentView(
    string PipelineId, string PlanId, string Origin, [property: JsonConverter(typeof(WireEnumConverter<DeploymentState>))] DeploymentState State,
    DateTimeOffset DeployedAt, string? Message,
    IReadOnlyList<DeployedFragment> Fragments, int Edges, int Queued, string? RunningRunId,
    string? Commit = null, IReadOnlyList<string>? Nodes = null);

/// <summary>
/// What the routes see of deployments and runs. A deployment is the coordinator's: a library pipeline armed at a commit, or a
/// plan fixed by hand (<see cref="DeployAsync"/>), where it came from, and a state (<see cref="DeploymentService"/>); nothing of it is left on a node. A run is queued, sent to the orchestrator and
/// journaled (<see cref="RunQueue"/>); several pipelines may be deployed at once, their fragments told apart by name
/// (<c>&lt;pipeline&gt;@&lt;node&gt;</c>). Fault injection on a deployed fragment is <see cref="FaultInjection"/>'s.
/// The three share one <see cref="DeploymentLedger"/> and its lock; this class composes them and decides nothing.
/// </summary>
public sealed class DeploymentManager
{
    private readonly DeploymentService _deployments;
    private readonly RunQueue _runs;
    private readonly FaultInjection _faults;
    private readonly LaunchPlanner _planner;

    /// <summary>The kept cursors of the library's pipelines.</summary>
    public CursorKeeper Cursors { get; }

    public DeploymentManager(
        NodeInventory inventory, INodeLink link, IRunOrchestrator orchestrator, ReplicaAdmission admission,
        IFlowControlService flowControl, RightsStore rights, EventBus bus, RunJournal journal,
        AutoPlacer placer, BrickCatalog bricks, BindingVerifier verifier, IJobSource jobs, IDeploymentStore store, ILogger<DeploymentManager> logger,
        CursorKeeper? cursors = null, CoordinatorServerOptions? options = null)
    {
        var ledger = new DeploymentLedger();
        var planner = new LaunchPlanner(placer, bricks, inventory, admission, rights);
        _planner = planner;
        _deployments = new DeploymentService(
            ledger, inventory, link, admission, new PlanRegistry(flowControl), planner, verifier, new DeploymentStore(store, logger), jobs, bus, logger);
        Cursors = cursors ?? new CursorKeeper(new MemoryCursorStore(), bricks, Microsoft.Extensions.Logging.Abstractions.NullLogger<CursorKeeper>.Instance);
        _runs = new RunQueue(ledger, _deployments, planner, inventory, orchestrator, bus, journal, Cursors, logger,
            options?.MaxRunsPerDataNode ?? CoordinatorServerOptions.DefaultMaxRunsPerDataNode);
        _faults = new FaultInjection(ledger, inventory, link);
    }

    /// <summary>The plan fixed by hand and deployed last: what a run naming no pipeline runs.</summary>
    public DistributionPlan? ActivePlan => _deployments.ActivePlan;

    /// <summary>
    /// Forgets the entry of <paramref name="key"/> of a kept cursor on behalf of <paramref name="by"/>, or every entry of the alias when the key is
    /// empty; false when there was none. Refused while a run that reads what it forgets is queued or in flight.
    /// </summary>
    public bool ResetCursor(string pipelineId, string alias, IReadOnlyDictionary<string, string> key, string by) => _runs.ResetCursor(pipelineId, alias, key, by);

    /// <summary>
    /// Sets the value of the entry of <paramref name="key"/> of a cursor, which must be the parameters that key it, in full. Refused while a
    /// run that reads that entry is queued or in flight.
    /// </summary>
    public Task<CursorRecord> SetCursorAsync(string pipelineId, string alias, IReadOnlyDictionary<string, string> key, string? type, string value, string by, CancellationToken ct = default) =>
        _runs.SetCursorAsync(pipelineId, alias, key, type, value, by, ct);

    /// <summary>The oldest run in flight, else the next waiting, else the last finished: of one pipeline, or of any.</summary>
    public RunView? CurrentRun(string? pipelineId = null) => _runs.CurrentRun(pipelineId);

    /// <summary>The runs in flight, oldest first, then the waiting ones in the order they came.</summary>
    public IReadOnlyList<RunView> Queue => _runs.Queue;

    /// <summary>The deployments, each fragment with the number of replicas that could run it now.</summary>
    public Task<IReadOnlyList<DeploymentView>> DeploymentsAsync() => _deployments.DeploymentsAsync();

    /// <summary>The plan id a pipeline is deployed from, or null when it is not deployed.</summary>
    public string? DeployedPlanId(string pipelineId) => _deployments.DeployedPlanId(pipelineId);

    public DistributionPlan? PlanOf(string pipelineId) => _deployments.PlanOf(pipelineId);

    /// <summary>The plan a launch of <paramref name="yaml"/> under <paramref name="bindings"/> would make now, runner included. Nothing is kept.</summary>
    public Task<Launch> PlanLaunchAsync(string pipelineId, string yaml, IReadOnlyDictionary<string, DtPipe.Jobs.Coordinator.Binding> bindings, CancellationToken ct) =>
        _planner.ChooseAsync(pipelineId, yaml, bindings, ct);

    /// <summary>Every library pipeline that is armed, with where its deployment stands.</summary>
    public IReadOnlyList<(ArmedDeployment Armed, DeploymentState State, string? Message)> Armed() => _deployments.ArmedDeployments();

    /// <summary>For each fragment of <paramref name="plan"/>, the replicas that could run it now; null when a node of the plan has no usable identity. Reserves nothing.</summary>
    public Task<IReadOnlyDictionary<string, FragmentEligibility>?> EligibilityOfAsync(DistributionPlan plan) => _planner.EligibilityOfAsync(plan);

    /// <summary>What a library pipeline is armed with, or null when it is not armed.</summary>
    public ArmedDeployment? ArmedOf(string pipelineId) => _deployments.ArmedOf(pipelineId);

    /// <summary>Deploys a plan fixed by hand, which no route of the product's host makes.</summary>
    public Task DeployAsync(DistributionPlan plan, string origin, CancellationToken ct) => _deployments.DeployAsync(plan, origin, ct);

    /// <summary>Arms a library pipeline at a commit (see <see cref="DeploymentService.ArmAsync"/>).</summary>
    public Task ArmAsync(ArmedDeployment armed, string job, CancellationToken ct) => _deployments.ArmAsync(armed, job, ct);

    public Task UndeployAsync(string pipelineId, CancellationToken ct) => _deployments.UndeployAsync(pipelineId, ct);

    /// <summary>Queues a run of <paramref name="pipelineId"/>, or of the plan deployed last when it is null, launched by <paramref name="by"/>.</summary>
    public RunView Enqueue(string? pipelineId, string? by = null, IReadOnlyDictionary<string, string>? parameters = null) =>
        _runs.Enqueue(pipelineId, by, parameters);
    /// <summary>Queues a run for a caller that may ask twice (see <see cref="RunQueue.Launch"/>).</summary>
    public LaunchedRun Launch(string pipelineId, string by, string? idempotencyKey, IReadOnlyDictionary<string, string>? parameters = null) =>
        _runs.Launch(pipelineId, by, idempotencyKey, parameters);
    /// <summary>A page of the runs waiting, in flight and over, and how many answer the filters (see <see cref="RunQueue.Page"/>).</summary>
    public (IReadOnlyList<RunView> Runs, int Total) RunPage(string? pipelineId, int limit, RunState? state) => _runs.Page(pipelineId, limit, state);

    /// <summary>The run <paramref name="runId"/>, in flight, waiting or journaled, or null.</summary>
    public RunView? FindRun(string runId) => _runs.Find(runId);

    /// <summary>
    /// Cancels a run in flight or still waiting. With no id, the one in flight: several in flight must
    /// be named, and none leaves everything as it is.
    /// </summary>
    public void Cancel(string? runId = null) => _runs.Cancel(runId);

    /// <summary>
    /// Fault injection: ends the child of the fragment's run on every replica of its node. How many it ended. The product's host maps
    /// no route to it.
    /// </summary>
    public Task<int> KillAsync(string fragmentName, CancellationToken ct) => _faults.KillAsync(fragmentName, ct);
}
