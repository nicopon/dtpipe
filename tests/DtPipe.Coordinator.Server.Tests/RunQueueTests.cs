using System.Collections.Concurrent;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Coordinator.Server.Stores;
using DtPipe.Jobs.Coordinator;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using TransportR.Hub;
using Xunit;
using DtPipe.Tests.Shared;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// What the deployments and the run queue do between them, with a scripted orchestrator whose runs the test ends and a
/// scripted node link: the order runs start in, what cancels them, what a deployment in progress holds back, the words a
/// state is written with, and the events the pages read. Three nodes: <c>n</c> and <c>m</c> carry data, <c>r</c> is a runner.
/// </summary>
public sealed class RunQueueTests : IDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private sealed class Replicas : INodeLink
    {
        public TaskCompletionSource<FragmentCheck>? CheckGate { get; set; }
        public FragmentCheck Answer { get; set; } = new(true);
        public ConcurrentQueue<(ReplicaKey Replica, string Fragment)> Killed { get; } = new();

        /// <summary>How many children a replica says it ended.</summary>
        public int Ended { get; set; } = 1;

        public Task<FragmentCheck> CheckAsync(ReplicaKey replica, FragmentSpec spec, CancellationToken ct) =>
            CheckGate is { } gate ? gate.Task : Task.FromResult(Answer);

        public Task<int> KillAsync(ReplicaKey replica, string fragment, CancellationToken ct)
        {
            Killed.Enqueue((replica, fragment));
            return Task.FromResult(Ended);
        }

        public Task<LaunchResult> LaunchAsync(ReplicaKey replica, LaunchRequest request, CancellationToken ct) => throw new NotSupportedException();
        public Task<bool> WireAsync(ReplicaKey replica, string runId, string fragment, string alias, string transferId, CancellationToken ct) => throw new NotSupportedException();
        public Task<bool> CancelAsync(ReplicaKey replica, string runId, string fragment, CancellationToken ct) => throw new NotSupportedException();
    }

    /// <summary>An orchestrator whose runs end when the test says so, or when their token is cancelled, as the real one's do.</summary>
    private sealed class ScriptedRuns : IRunOrchestrator
    {
        public ConcurrentQueue<RunSpec> Specs { get; } = new();
        public ConcurrentDictionary<string, TaskCompletionSource<RunResult>> Ends { get; } = new();
        public Func<RunSpec, Exception?> Fails { get; set; } = _ => null;

        /// <summary>Runs ignore their token and end only when the test says so, as a run whose teardown is still under way does.</summary>
        public bool IgnoreToken { get; set; }

        public Task<RunResult> RunAsync(RunSpec spec, CancellationToken ct = default)
        {
            Specs.Enqueue(spec);
            if (Fails(spec) is { } failure) return Task.FromException<RunResult>(failure);
            var end = Ends.GetOrAdd(spec.RunId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
            if (!IgnoreToken) ct.Register(() => end.TrySetResult(Result(RunOutcome.Cancelled)));
            return end.Task;
        }

        public Task<ExitedAck> OnExitedAsync(ReplicaKey replica, FragmentExit exit) => throw new NotSupportedException();

        public void End(string runId, RunOutcome outcome) =>
            Ends.GetOrAdd(runId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult(Result(outcome));

        public void End(string runId, RunResult result) =>
            Ends.GetOrAdd(runId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult(result);

        public bool Saw(string runId) => Specs.Any(s => s.RunId == runId);
    }

    private static RunResult Result(RunOutcome outcome) =>
        new(outcome, null, [], new Dictionary<string, FragmentExitReport>(), []);

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "queue-" + Guid.NewGuid().ToString("N"));
    private readonly RightsStore _rights;
    private readonly ReplicaRegistry _registry = new();
    private readonly InMemoryStateStore _state = new();
    private readonly NodeInventory _inventory;
    private readonly Replicas _link = new();
    private readonly ScriptedRuns _runs = new();
    private readonly FakeJobs _jobs = new();
    private readonly CoordinatorServerOptions _options;
    private readonly FailingRunStore _store;
    private readonly RunJournal _journal;
    private readonly EventBus _bus = new();
    private readonly DeploymentManager _deployments;
    private readonly ConcurrentDictionary<string, List<string>> _connectionsOf = new();
    private int _connections;

    public RunQueueTests()
    {
        Directory.CreateDirectory(_dir);
        var seed = Path.Combine(_dir, "seed.json");
        File.WriteAllText(seed, """
            { "matrix": {}, "identities": [
              { "clientId": "node-n", "name": "n", "description": "", "groups": ["crm"] },
              { "clientId": "node-m", "name": "m", "description": "", "groups": ["crm"] },
              { "clientId": "node-r", "name": "r", "description": "", "groups": ["crm"] } ] }
            """);
        var options = _options = new CoordinatorServerOptions
        {
            StateDir = Path.Combine(_dir, "state"), Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret", RightsSeed = seed,
        };
        _rights = MemoryRightsStore.Rights(options);
        _inventory = new NodeInventory(_registry);
        _store = new FailingRunStore(MemoryRunStore.At(options.StateDir));
        _journal = new RunJournal(_store, NullLogger<RunJournal>.Instance);
        _deployments = TestDeployments.Create(
            _inventory, _link, _runs, new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, _bus,
            _journal, options, _jobs);
    }

    public void Dispose() { if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true); }

    private static readonly FragmentUnit[] Units = [new("src", FragmentUnitKind.SourceSend, "src")];

    private static BrickInfo Brick() => TestBricks.Announced("src", BrickKind.Source, """{"input":"sqlite:a"}""", "source");

    /// <summary>One replica of the node <paramref name="name"/>, its TransportR client registered under the node's subject.</summary>
    private async Task<ReplicaKey> ReplicaAsync(string name, NodeRole role = NodeRole.Data, BrickInfo[]? bricks = null, string[]? capabilities = null)
    {
        var client = Guid.NewGuid();
        var subject = "node-" + name;
        await _state.SaveClientAsync(new ClientRegistration(client, "data-" + name, ["crm"], null, null, DateTime.UtcNow, Subject: subject));
        var announcement = new NodeAnnouncement(
            name, "", [], role, role == NodeRole.Data ? bricks ?? [Brick()] : [],
            Capabilities: capabilities, InstanceId: Guid.NewGuid(), DataPlaneClientId: client);
        var connection = $"c-{name}-{Interlocked.Increment(ref _connections)}";
        _connectionsOf.GetOrAdd(name, _ => []).Add(connection);
        var key = _registry.Announce(connection, subject, announcement, ["crm"], () => { });
        _inventory.Announced(name, subject, announcement, ["crm"]);
        return key;
    }

    private static DistributionPlan DataPlan(string pipeline, string node)
    {
        var fragment = new PlannedFragment(
            $"{pipeline}@{node}", node, ["crm"], "", FragmentJob.VersionOf(Units, FragmentJob.VersionsOver([Brick()])), [], ["src"], FragmentForm.Bricks, Composition: Units);
        return new DistributionPlan("plan-" + pipeline, pipeline, [], [fragment], [], [], [], null);
    }

    private static DistributionPlan RunnerPlan(string pipeline)
    {
        const string yaml = "x:\n  input: generate:1\n";
        var fragment = new PlannedFragment($"{pipeline}@r", "r", ["crm"], yaml, FragmentJob.VersionOf(yaml), [], ["x"], FragmentForm.Job);
        return new DistributionPlan("plan-" + pipeline, pipeline, [], [fragment], [], [], [], null);
    }

    private Task DeployAsync(DistributionPlan plan) => _deployments.DeployAsync(plan, "test", CancellationToken.None);

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(10);
        }
    }

    private Task RunningAsync(string runId) =>
        UntilAsync(() => _deployments.Queue.Any(r => r.RunId == runId && r.State == RunState.Running), $"{runId} to run");

    private Task FinishedAsync(string runId) =>
        UntilAsync(() => _journal.List().Any(r => r.RunId == runId), $"{runId} to be journaled");

    private RunView Journaled(string runId) => _journal.List().Single(r => r.RunId == runId);

    [Fact]
    public async Task A_Run_Is_Refused_While_Nothing_Is_Deployed_Or_Its_Pipeline_Is_Not()
    {
        var none = Assert.Throws<ConflictException>(() => _deployments.Enqueue(null));
        Assert.Equal("Deploy a plan first.", none.Message);

        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var absent = Assert.Throws<ConflictException>(() => _deployments.Enqueue("q"));
        Assert.Equal("'q' is not deployed.", absent.Message);
    }

    [Fact]
    public async Task A_Run_Goes_Through_The_Orchestrator_And_Is_Journaled_With_The_Word_Of_Its_Outcome()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));

        var queued = _deployments.Enqueue(null);
        Assert.Equal(RunState.Queued, queued.State);
        await RunningAsync(queued.RunId);

        var spec = Assert.Single(_runs.Specs);
        Assert.Equal(queued.RunId, spec.RunId);
        var fragment = Assert.Single(spec.Fragments);
        Assert.Equal(("p@n", "node-n"), (fragment.Name, fragment.Node));
        Assert.Equal(["crm"], fragment.Groups);
        Assert.Equal(queued.RunId, _deployments.CurrentRun("p")!.RunId);
        var view = Assert.Single(await _deployments.DeploymentsAsync());
        Assert.Equal((0, queued.RunId), (view.Queued, view.RunningRunId));

        _runs.End(queued.RunId, RunOutcome.Succeeded);
        await FinishedAsync(queued.RunId);

        var done = Journaled(queued.RunId);
        Assert.Equal((RunState.Succeeded, "Outcome: Succeeded"), (done.State, done.Description));
        Assert.NotNull(done.FinishedAt);
        Assert.Empty(_deployments.Queue);
        Assert.Equal(queued.RunId, _deployments.CurrentRun("p")!.RunId);
    }

    [Fact]
    public async Task A_Fragment_Is_Launched_With_The_Default_Of_Each_Parameter_Its_Own_Bricks_Declare_And_Nothing_Else()
    {
        await ReplicaAsync("n");
        var plan = DataPlan("p", "n");
        await DeployAsync(plan with
        {
            Parameters = [new("region", "enum", ["EU", "US"], "EU"), new("since", "date", null, "2024-01-01")],
            Fragments = [plan.Fragments[0] with { ParameterNames = ["region"] }],
        });

        var run = _deployments.Enqueue(null);
        await RunningAsync(run.RunId);

        Assert.Equal(new Dictionary<string, string> { ["region"] = "EU" }, Assert.Single(Assert.Single(_runs.Specs).Fragments).Parameters);
        _runs.End(run.RunId, RunOutcome.Succeeded);
        await FinishedAsync(run.RunId);
    }

    private static DistributionPlan ParameterizedPlan(params ParameterInfo[] declared)
    {
        var plan = DataPlan("p", "n");
        return plan with { Parameters = declared, Fragments = [plan.Fragments[0] with { ParameterNames = declared.Select(p => p.Name).ToList() }] };
    }

    private static readonly ParameterInfo Region = new("region", "enum", ["EU", "US"], "EU");
    private static readonly ParameterInfo Since = new("since", "date", null, "2024-01-01");

    [Fact]
    public async Task A_Given_Value_Replaces_The_Default_By_Name_Reaches_The_Fragment_And_Is_Kept_With_The_Run()
    {
        await ReplicaAsync("n");
        await DeployAsync(ParameterizedPlan(Region, Since));

        var run = _deployments.Enqueue(null, null, new Dictionary<string, string> { ["region"] = "US" });
        await RunningAsync(run.RunId);
        _runs.End(run.RunId, RunOutcome.Succeeded);
        await FinishedAsync(run.RunId);

        Assert.Equal(new Dictionary<string, string> { ["region"] = "US", ["since"] = "2024-01-01" }, Assert.Single(Assert.Single(_runs.Specs).Fragments).Parameters);
        var done = Journaled(run.RunId);
        Assert.Equal(new Dictionary<string, string> { ["region"] = "US" }, done.Parameters);
        Assert.Equal(new Dictionary<string, string> { ["region"] = "US", ["since"] = "2024-01-01" }, Assert.Single(done.Plan!.Fragments).Parameters);
    }

    [Theory]
    [InlineData("zone", "x", "The run of 'p' is refused: 'p' declares no parameter 'zone' (it declares region, since).")]
    [InlineData("region", "AS", "The run of 'p' is refused: the value of 'region' is none of EU, US.")]
    [InlineData("since", "yesterday", "The run of 'p' is refused: the value of 'since' is not an ISO 8601 date (YYYY-MM-DD).")]
    public async Task A_Value_The_Plan_Does_Not_Admit_Refuses_The_Run_By_Its_Name_And_Launches_Nothing(string name, string value, string sentence)
    {
        await ReplicaAsync("n");
        await DeployAsync(ParameterizedPlan(Region, Since));

        var run = _deployments.Enqueue(null, null, new Dictionary<string, string> { [name] = value });
        await FinishedAsync(run.RunId);

        var refused = Journaled(run.RunId);
        Assert.Equal((RunState.Refused, sentence), (refused.State, refused.Refusal));
        Assert.Empty(_runs.Specs);
    }

    [Fact]
    public async Task A_Parameter_With_Neither_A_Value_Nor_A_Default_Refuses_The_Run_By_Its_Name()
    {
        await ReplicaAsync("n");
        await DeployAsync(ParameterizedPlan(new ParameterInfo("n", "integer")));

        var run = _deployments.Enqueue(null);
        await FinishedAsync(run.RunId);

        Assert.Equal("The run of 'p' is refused: the value of 'n' is missing: it declares no default and none was given.", Journaled(run.RunId).Refusal);
        Assert.Empty(_runs.Specs);
    }

    [Fact]
    public async Task A_Key_Replayed_With_Other_Values_Is_Refused_By_Its_Name_And_With_The_Same_Values_Answers_The_First_Run()
    {
        await ReplicaAsync("n");
        await DeployAsync(ParameterizedPlan(Region));

        var first = _deployments.Launch("p", "cron", "night-1", new Dictionary<string, string> { ["region"] = "US" });
        await RunningAsync(first.Run.RunId);
        var same = _deployments.Launch("p", "cron", "night-1", new Dictionary<string, string> { ["region"] = "US" });
        var other = Assert.Throws<ConflictException>(() => _deployments.Launch("p", "cron", "night-1", new Dictionary<string, string> { ["region"] = "EU" }));
        var none = Assert.Throws<ConflictException>(() => _deployments.Launch("p", "cron", "night-1"));

        Assert.Equal((first.Run.RunId, true), (same.Run.RunId, same.Replayed));
        Assert.Equal(
            "The key 'night-1' started a run of 'p' with region=US, not with region=EU: launch with another key to run with other values.", other.Message);
        Assert.Equal(
            "The key 'night-1' started a run of 'p' with region=US, not with no values: launch with another key to run with other values.", none.Message);
        Assert.Single(_runs.Specs);
        Assert.Single(_deployments.Queue);
        _runs.End(first.Run.RunId, RunOutcome.Succeeded);
        await FinishedAsync(first.Run.RunId);
    }

    /// <summary><c>region</c>, keeping a cursor for each of its values.</summary>
    private static readonly ParameterInfo KeyingRegion = Region with { Cursor = ParameterValues.CursorPerValue };

    private static BrickInfo KeyedSource() => Brick() with { Parameters = [KeyingRegion] };

    private static BrickInfo CursorSink() => TestBricks.Announced("snk", BrickKind.Sink, """{"output":"sqlite:b","cursor":"id"}""", "sink");

    /// <summary>The pipeline <c>p</c> on <c>n</c>: a source that declares <see cref="KeyingRegion"/> feeds a sink that tracks <c>id</c>.</summary>
    private async Task DeployKeyedCursorAsync()
    {
        await ReplicaAsync("n", bricks: [KeyedSource(), CursorSink()]);
        FragmentUnit[] units = [new("src", FragmentUnitKind.Source, "src"), new("snk", FragmentUnitKind.Sink, "snk", "src")];
        var fragment = new PlannedFragment(
            "p@n", "n", ["crm"], "", FragmentJob.VersionOf(units, FragmentJob.VersionsOver([KeyedSource(), CursorSink()])), [], ["src", "snk"],
            FragmentForm.Bricks, Composition: units, ParameterNames: ["region"]);
        UnitView[] views =
        [
            new("src", "src", new BranchView("src", "brick:n/src", null, [], [], null, [], [], []), [], "n", "n"),
            new("snk", "snk", new BranchView("snk", null, "brick:n/snk", ["src"], [], null, [], [], []), ["src"], "n", "n"),
        ];
        await DeployAsync(new DistributionPlan("plan-p", "p", views, [fragment], [], [], [], null, [KeyingRegion]));
    }

    /// <summary>A run that succeeded, its sink having tracked <paramref name="value"/>.</summary>
    private static RunResult Tracked(string value) => new(
        RunOutcome.Succeeded, null, [],
        new Dictionary<string, FragmentExitReport>
        {
            ["p@n"] = new("p@n", 0, null, null, new Dictionary<string, long>(), new Dictionary<string, CursorReport> { ["snk"] = new("id", "integer", value) }),
        },
        []);

    private static Dictionary<string, string> In(string region) => new() { ["region"] = region };

    private async Task<RunView> KeptAsync(string region, string value)
    {
        var run = _deployments.Enqueue(null, null, In(region));
        await RunningAsync(run.RunId);
        _runs.End(run.RunId, Tracked(value));
        await FinishedAsync(run.RunId);
        return Journaled(run.RunId);
    }

    [Fact]
    public async Task A_Launch_Beside_A_Run_Of_The_Same_Key_Is_Refused_Once_A_Cursor_Is_Kept_Under_It()
    {
        await DeployKeyedCursorAsync();
        await KeptAsync("EU", "42");

        var running = _deployments.Enqueue(null, null, In("EU"));
        await RunningAsync(running.RunId);
        var refused = Assert.Throws<ConflictException>(() => _deployments.Enqueue(null, null, In("EU")));

        Assert.Equal($"Run {running.RunId} of 'p' with region=EU is in flight and advances its cursor when it ends: launch again then.", refused.Message);
        Assert.Single(_deployments.Queue);
        _runs.End(running.RunId, Tracked("50"));
        await FinishedAsync(running.RunId);
    }

    [Fact]
    public async Task A_Launch_Of_Another_Key_Beside_A_Run_Is_Queued_And_Starts_Once_The_Run_Is_Over()
    {
        await DeployKeyedCursorAsync();
        await KeptAsync("EU", "42");
        var eu = _deployments.Enqueue(null, null, In("EU"));
        await RunningAsync(eu.RunId);

        var us = _deployments.Enqueue(null, null, In("US"));

        Assert.Equal(RunState.Queued, us.State);
        Assert.False(_runs.Saw(us.RunId));
        _runs.End(eu.RunId, Tracked("50"));
        await RunningAsync(us.RunId);
        Assert.Null(Assert.Single(_runs.Specs.Single(s => s.RunId == us.RunId).Fragments).Cursor);
        _runs.End(us.RunId, Tracked("7"));
        await FinishedAsync(us.RunId);
        Assert.Equal([("region=EU", "50"), ("region=US", "7")], _deployments.Cursors.Of("p").Select(c => (ParameterSets.Show(c.Key), c.Value)));
    }

    /// <summary>
    /// A run launched while its source announced no marker is keyed by nothing at the launch, and by <c>region</c> on the plan it starts
    /// with: it starts beside a run that waits under that key, and is refused then, before anything is launched.
    /// </summary>
    [Fact]
    public async Task A_Run_Whose_Key_Changed_Since_Its_Launch_Is_Refused_When_It_Starts_Beside_A_Run_Of_That_Key()
    {
        await DeployKeyedCursorAsync();
        await KeptAsync("EU", "42");
        await DeployAsync(DataPlan("q", "n"));
        var holding = _deployments.Enqueue("q");
        await RunningAsync(holding.RunId);

        await ReplicaAsync("n", bricks: [Brick() with { Parameters = [Region] }, CursorSink()]);
        var unkeyed = _deployments.Enqueue("p", null, In("EU"));
        await ReplicaAsync("n", bricks: [KeyedSource(), CursorSink()]);
        var keyed = _deployments.Enqueue("p", null, In("EU"));
        Assert.Equal((RunState.Queued, RunState.Queued), (unkeyed.State, keyed.State));
        _runs.End(holding.RunId, RunOutcome.Succeeded);
        await FinishedAsync(unkeyed.RunId);
        await RunningAsync(keyed.RunId);

        var refused = Journaled(unkeyed.RunId);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.Equal(
            $"The run of 'p' is refused: its bricks now key its cursors as another run's. Run {keyed.RunId} of 'p' with region=EU is waiting and advances its cursor when it ends: launch again then.",
            refused.Refusal);
        Assert.False(_runs.Saw(unkeyed.RunId));
        _runs.End(keyed.RunId, Tracked("50"));
        await FinishedAsync(keyed.RunId);
    }

    [Fact]
    public async Task A_Run_Names_Who_Launched_It_In_Flight_And_In_The_Journal()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));

        var run = _deployments.Enqueue("p", "ann@x.test");
        await RunningAsync(run.RunId);
        Assert.Equal("ann@x.test", _deployments.Queue.Single().LaunchedBy);
        _runs.End(run.RunId, RunOutcome.Succeeded);
        await FinishedAsync(run.RunId);

        var journaled = Journaled(run.RunId);
        Assert.Equal(("ann@x.test", null), (journaled.LaunchedBy, journaled.IdempotencyKey));
    }

    [Fact]
    public async Task A_Second_Request_With_The_Same_Key_Answers_The_First_Run_Whether_It_Waits_Runs_Or_Is_Over()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));

        var first = _deployments.Launch("p", "cron", "night-1");
        await RunningAsync(first.Run.RunId);
        var running = _deployments.Launch("p", "cron", "night-1");
        _runs.End(first.Run.RunId, RunOutcome.Succeeded);
        await FinishedAsync(first.Run.RunId);
        var over = _deployments.Launch("p", "cron", "night-1");

        Assert.False(first.Replayed);
        Assert.Equal((first.Run.RunId, true, first.Run.RunId, true), (running.Run.RunId, running.Replayed, over.Run.RunId, over.Replayed));
        Assert.Equal(RunState.Succeeded, over.Run.State);
        Assert.Equal(("cron", "night-1"), (over.Run.LaunchedBy, over.Run.IdempotencyKey));
        Assert.Single(_runs.Specs);
        Assert.Single(_journal.List());
    }

    [Fact]
    public async Task Requests_Racing_With_One_Key_Make_One_Run()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));

        var answers = await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(() => _deployments.Launch("p", "cron", "night-1"))));

        Assert.Single(answers.Select(a => a.Run.RunId).Distinct());
        Assert.Single(answers, a => !a.Replayed);
    }

    [Fact]
    public async Task A_Key_Belongs_To_The_Caller_That_Sent_It_And_A_Request_Without_One_Is_Never_A_Replay()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));

        var cron = _deployments.Launch("p", "cron", "k");
        var other = _deployments.Launch("p", "other", "k");
        var keyless = _deployments.Launch("p", "cron", null);
        var again = _deployments.Launch("p", "cron", null);

        Assert.Equal(4, new[] { cron, other, keyless, again }.Select(a => a.Run.RunId).Distinct().Count());
        Assert.All(new[] { cron, other, keyless, again }, a => Assert.False(a.Replayed));
    }

    [Fact]
    public async Task The_Same_Key_For_Another_Pipeline_Is_A_Conflict_And_Starts_Nothing()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        _deployments.Launch("p", "cron", "night-1");

        var refused = Assert.Throws<ConflictException>(() => _deployments.Launch("q", "cron", "night-1"));

        Assert.Contains("'p'", refused.Message);
        Assert.Single(_deployments.Queue);
    }

    [Fact]
    public async Task A_Key_Is_Answered_After_A_Restart_As_Long_As_The_Run_Is_Journaled()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var first = _deployments.Launch("p", "cron", "night-1");
        await RunningAsync(first.Run.RunId);
        _runs.End(first.Run.RunId, RunOutcome.Failed);
        await FinishedAsync(first.Run.RunId);

        var restarted = TestDeployments.Create(
            _inventory, _link, new ScriptedRuns(), new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, new EventBus(),
            MemoryRunStore.Journal(_options), _options, _jobs);
        var replay = restarted.Launch("p", "cron", "night-1");

        Assert.Equal((first.Run.RunId, true, RunState.Failed), (replay.Run.RunId, replay.Replayed, replay.Run.State));
        Assert.Empty(restarted.Queue);
    }

    [Fact]
    public async Task A_Restart_Ends_The_Runs_It_Interrupted_Keeps_Their_Keys_And_Never_Reuses_Their_Ids()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var running = _deployments.Launch("p", "cron", "night-1");
        await RunningAsync(running.Run.RunId);
        var waiting = _deployments.Launch("p", "cron", "night-2");
        Assert.Equal(RunState.Queued, waiting.Run.State);

        var journal = MemoryRunStore.Journal(_options);
        var restarted = TestDeployments.Create(
            _inventory, _link, new ScriptedRuns(), new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, new EventBus(),
            journal, _options, _jobs);

        Assert.Equal([RunState.Error, RunState.Error], new[] { running.Run.RunId, waiting.Run.RunId }.Select(id => journal.Find(r => r.RunId == id)!.State));
        Assert.Equal(running.Run.RunId, Assert.Single(journal.Owed).RunId);
        Assert.Equal(running.Run.RunId, restarted.Launch("p", "cron", "night-1").Run.RunId);
        Assert.Empty(restarted.Queue);
        Assert.True(int.Parse(journal.NextRunId().Split('-').Last()) > int.Parse(waiting.Run.RunId.Split('-').Last()));
    }

    [Fact]
    public async Task A_Launch_The_Store_Cannot_Journal_Is_Refused_And_Leaves_Nothing_In_The_Queue()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        _store.Down = true;

        Assert.Throws<StoreUnavailableException>(() => _deployments.Launch("p", "cron", "night-1"));
        Assert.Empty(_deployments.Queue);

        _store.Down = false;
        var launched = _deployments.Launch("p", "cron", "night-1");
        Assert.False(launched.Replayed);
    }

    [Fact]
    public async Task A_Cancelled_Waiting_Run_Still_Answers_Its_Key()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var running = _deployments.Enqueue("p");
        var waiting = _deployments.Launch("p", "cron", "night-1");
        await RunningAsync(running.RunId);

        _deployments.Cancel(waiting.Run.RunId);
        var replay = _deployments.Launch("p", "cron", "night-1");

        Assert.Equal((waiting.Run.RunId, true, RunState.Cancelled), (replay.Run.RunId, replay.Replayed, replay.Run.State));
        Assert.Single(_deployments.Queue);
    }

    [Fact]
    public async Task A_Run_Is_Found_Waiting_Running_And_Over()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var running = _deployments.Enqueue("p");
        var waiting = _deployments.Enqueue("p");
        await RunningAsync(running.RunId);

        Assert.Equal((RunState.Running, RunState.Queued), (_deployments.FindRun(running.RunId)!.State, _deployments.FindRun(waiting.RunId)!.State));
        _runs.End(running.RunId, RunOutcome.Succeeded);
        await FinishedAsync(running.RunId);
        Assert.Equal(RunState.Succeeded, _deployments.FindRun(running.RunId)!.State);
        Assert.Null(_deployments.FindRun("run-999"));
    }

    [Fact]
    public async Task A_Run_Whose_Fragment_Failed_Says_The_First_Line_Of_Its_Error_And_Keeps_Its_Verdict()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var run = _deployments.Enqueue("p");
        await RunningAsync(run.RunId);
        var report = new FragmentExitReport("p@n", 1, DtPipe.Coordinator.FaultOrigin.Local, "Conversion Error: could not convert 'boom'\n   at Reader.Next()", new Dictionary<string, long>());

        _runs.End(run.RunId, new RunResult(RunOutcome.Failed, "p@n", [], new Dictionary<string, FragmentExitReport> { ["p@n"] = report }, []));
        await FinishedAsync(run.RunId);

        var failed = Journaled(run.RunId);
        Assert.Equal("Conversion Error: could not convert 'boom'", failed.Reason);
        Assert.Equal((RunState.Failed, RunOutcome.Failed, "p@n"), (failed.State, failed.Result!.Outcome, failed.Result.Cause));
        Assert.Contains("\"reason\":\"Conversion Error", JsonSerializer.Serialize(failed, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
    }

    [Theory]
    [InlineData(RunOutcome.Failed, RunState.Failed)]
    [InlineData(RunOutcome.Cancelled, RunState.Cancelled)]
    public async Task The_State_Of_A_Finished_Run_Is_The_One_Of_Its_Outcome(RunOutcome outcome, RunState state)
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        var run = _deployments.Enqueue("p");
        await RunningAsync(run.RunId);

        _runs.End(run.RunId, outcome);
        await FinishedAsync(run.RunId);

        Assert.Equal(state, Journaled(run.RunId).State);
    }

    [Fact]
    public async Task A_Refusal_Of_Admission_Is_Refused_And_Any_Other_Failure_Is_An_Error()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        _runs.Fails = spec => spec.RunId.EndsWith('1')
            ? new NoEligibleReplicaException(new Dictionary<string, string> { ["p@n"] = "none" })
            : new InvalidOperationException("boom");

        var first = _deployments.Enqueue("p");
        await FinishedAsync(first.RunId);
        var second = _deployments.Enqueue("p");
        await FinishedAsync(second.RunId);

        var refused = Journaled(first.RunId);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.Contains("none", refused.Refusal);
        var error = Journaled(second.RunId);
        Assert.Equal((RunState.Error, "boom"), (error.State, error.Refusal));
    }

    [Fact]
    public async Task One_Run_At_A_Time_Per_Data_Node_In_The_Order_They_Came_And_A_Runner_Never_Counts()
    {
        await ReplicaAsync("n");
        await ReplicaAsync("m");
        await ReplicaAsync("r", NodeRole.Runner);
        await DeployAsync(DataPlan("p", "n"));
        await DeployAsync(DataPlan("q", "n"));
        await DeployAsync(DataPlan("s", "m"));
        await DeployAsync(RunnerPlan("t"));
        await DeployAsync(RunnerPlan("u"));

        var p = _deployments.Enqueue("p");
        var q = _deployments.Enqueue("q");
        var s = _deployments.Enqueue("s");
        var t = _deployments.Enqueue("t");
        var u = _deployments.Enqueue("u");
        await Task.WhenAll(RunningAsync(p.RunId), RunningAsync(s.RunId), RunningAsync(t.RunId), RunningAsync(u.RunId));

        Assert.False(_runs.Saw(q.RunId));
        Assert.Equal(RunState.Queued, _deployments.Queue.Single(r => r.RunId == q.RunId).State);
        Assert.Equal(q.RunId, _deployments.Queue.Last().RunId);
        var views = await _deployments.DeploymentsAsync();
        var waiting = views.Single(d => d.PipelineId == "q");
        Assert.Equal((1, (string?)null), (waiting.Queued, waiting.RunningRunId));
        var running = views.Single(d => d.PipelineId == "p");
        Assert.Equal((0, p.RunId), (running.Queued, running.RunningRunId));

        _runs.End(p.RunId, RunOutcome.Succeeded);
        await RunningAsync(q.RunId);
        foreach (var run in new[] { q, s, t, u }) _runs.End(run.RunId, RunOutcome.Succeeded);
        await Task.WhenAll(new[] { p, q, s, t, u }.Select(r => FinishedAsync(r.RunId)));
    }

    [Fact]
    public async Task A_Transport_Warning_During_A_Requested_Cancellation_Is_Information_And_Never_Moves_The_Verdict()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        _runs.IgnoreToken = true;
        var connection = _connectionsOf["n"].Single();
        var transport = new NodeLogLine("n", null, "Warning", "Session loop error", "TransportR.Client.Session");
        var other = transport with { Category = "DtPipe.PipelineNode.Hosting.NodeAgent" };

        var run = _deployments.Enqueue("p");
        await RunningAsync(run.RunId);
        Assert.NotNull(_registry.TryReserve(run.RunId, [("p@n", "node-n")], (_, _) => true));

        // Nobody asked for a cancellation: the same line stays a warning.
        Assert.Equal(transport, NodeChannelHub.Classified(transport, _inventory.IsWindingDown(connection)));

        _deployments.Cancel(run.RunId);
        var kept = NodeChannelHub.Classified(transport, _inventory.IsWindingDown(connection));
        Assert.Equal(("Information", transport.Category), (kept.Level, kept.Category));
        Assert.StartsWith(transport.Message, kept.Message);
        Assert.Equal(other, NodeChannelHub.Classified(other, _inventory.IsWindingDown(connection)));
        Assert.Equal(RunState.Running, _deployments.FindRun(run.RunId)!.State);

        // The run ends as its requester asked, and a transport line after it is a warning again.
        _runs.End(run.RunId, RunOutcome.Cancelled);
        await FinishedAsync(run.RunId);
        _registry.Release(run.RunId);
        Assert.Equal(RunState.Cancelled, Journaled(run.RunId).State);
        Assert.Equal(transport, NodeChannelHub.Classified(transport, _inventory.IsWindingDown(connection)));
    }

    [Fact]
    public async Task Cancel_With_No_Id_Cancels_The_Only_Run_In_Flight_And_Refuses_To_Guess_Among_Several()
    {
        await ReplicaAsync("n");
        await ReplicaAsync("m");
        await DeployAsync(DataPlan("p", "n"));
        await DeployAsync(DataPlan("s", "m"));

        _deployments.Cancel();
        Assert.Empty(_deployments.Queue);

        var p = _deployments.Enqueue("p");
        await RunningAsync(p.RunId);
        _deployments.Cancel();
        await FinishedAsync(p.RunId);
        Assert.Equal(RunState.Cancelled, Journaled(p.RunId).State);

        var again = _deployments.Enqueue("p");
        var s = _deployments.Enqueue("s");
        await Task.WhenAll(RunningAsync(again.RunId), RunningAsync(s.RunId));
        var ex = Assert.Throws<ConflictException>(() => _deployments.Cancel());
        Assert.Equal("2 runs are in flight: name the one to stop.", ex.Message);
        Assert.Equal(2, _deployments.Queue.Count(r => r.State == RunState.Running));

        _deployments.Cancel(s.RunId);
        await FinishedAsync(s.RunId);
        Assert.Equal(RunState.Cancelled, Journaled(s.RunId).State);
        _runs.End(again.RunId, RunOutcome.Succeeded);
        await FinishedAsync(again.RunId);
    }

    [Fact]
    public async Task A_Run_Cancelled_While_Queued_Never_Reaches_The_Orchestrator_And_Cannot_Be_Sent_Later()
    {
        await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));
        await DeployAsync(DataPlan("q", "n"));
        var p = _deployments.Enqueue("p");
        await RunningAsync(p.RunId);
        var q = _deployments.Enqueue("q");

        _deployments.Cancel(q.RunId);
        _deployments.Cancel("run-unknown");

        var cancelled = Journaled(q.RunId);
        Assert.Equal((RunState.Cancelled, "Stopped while queued."), (cancelled.State, cancelled.Refusal));
        _runs.End(p.RunId, RunOutcome.Succeeded);
        await FinishedAsync(p.RunId);
        await Task.Delay(300);
        Assert.False(_runs.Saw(q.RunId));
        Assert.Empty(_deployments.Queue);
    }

    [Fact]
    public async Task A_Pipeline_With_A_Run_Queued_Or_In_Flight_Is_Neither_Deployed_Again_Nor_Removed()
    {
        await ReplicaAsync("n");
        var plan = DataPlan("p", "n");
        await DeployAsync(plan);
        var run = _deployments.Enqueue("p");
        await RunningAsync(run.RunId);

        var again = await Assert.ThrowsAsync<ConflictException>(() => DeployAsync(plan));
        Assert.Equal("A run of 'p' is queued or in flight.", again.Message);
        var removed = await Assert.ThrowsAsync<ConflictException>(() => _deployments.UndeployAsync("p", CancellationToken.None));
        Assert.Equal("A run of 'p' is queued or in flight.", removed.Message);

        _runs.End(run.RunId, RunOutcome.Succeeded);
        await FinishedAsync(run.RunId);
        await DeployAsync(plan);
        await _deployments.UndeployAsync("p", CancellationToken.None);
        var unknown = await Assert.ThrowsAsync<ConflictException>(() => _deployments.UndeployAsync("p", CancellationToken.None));
        Assert.Equal("'p' is not deployed.", unknown.Message);
    }

    [Fact]
    public async Task A_Pipeline_Whose_Run_Waits_In_The_Queue_Is_Not_Deployed_Again()
    {
        await ReplicaAsync("n");
        var plan = DataPlan("q", "n");
        await DeployAsync(DataPlan("p", "n"));
        await DeployAsync(plan);
        var holder = _deployments.Enqueue("p");
        await RunningAsync(holder.RunId);
        var waiting = _deployments.Enqueue("q");

        var ex = await Assert.ThrowsAsync<ConflictException>(() => DeployAsync(plan));

        Assert.Equal("A run of 'q' is queued or in flight.", ex.Message);
        _runs.End(holder.RunId, RunOutcome.Succeeded);
        await RunningAsync(waiting.RunId);
        _runs.End(waiting.RunId, RunOutcome.Succeeded);
        await Task.WhenAll(FinishedAsync(holder.RunId), FinishedAsync(waiting.RunId));
    }

    [Fact]
    public async Task A_Deployment_That_Fails_Is_Not_Kept_And_The_Plan_Deployed_Before_Is_The_Active_One_Again()
    {
        await ReplicaAsync("n");
        await ReplicaAsync("m");
        await DeployAsync(DataPlan("p", "n"));
        _link.Answer = new FragmentCheck(false, "no");

        await Assert.ThrowsAsync<ConflictException>(() => DeployAsync(DataPlan("q", "m")));

        Assert.Equal("plan-p", _deployments.ActivePlan!.Id);
        Assert.Null(_deployments.DeployedPlanId("q"));
        Assert.Equal("p", Assert.Single(await _deployments.DeploymentsAsync()).PipelineId);
    }

    [Fact]
    public async Task A_Plan_That_Cannot_Be_Deployed_Is_Refused_Saying_Why_Before_Any_Replica_Is_Asked()
    {
        var bricks = DataPlan("p", "n");
        var failing = bricks with { Errors = ["a cut is missing"], FlowRejection = "no flow" };
        var edge = new PlannedEdge("p@n", "out", "p@n", "in", ["crm"], ["crm"], true);
        var refused = bricks with { Edges = [edge] };

        var errors = await Assert.ThrowsAsync<ConflictException>(() => DeployAsync(failing));
        Assert.Equal("This plan cannot be deployed: a cut is missing no flow", errors.Message);
        var matrix = await Assert.ThrowsAsync<ConflictException>(() => DeployAsync(refused));
        Assert.Equal("Plan rejected, edge(s) not permitted by the flow control matrix: p@n.out -> p@n.in (crm -> crm)", matrix.Message);
        Assert.Empty(_link.Killed);
    }

    [Fact]
    public async Task A_Run_Sent_While_Its_Deployment_Is_Being_Made_Waits_For_It_And_Ends_When_Cancelled()
    {
        await ReplicaAsync("n");
        _link.CheckGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var deploying = DeployAsync(DataPlan("p", "n"));
        await UntilAsync(() => _deployments.ActivePlan is not null, "the deployment to be registered");

        var first = _deployments.Enqueue("p");
        var second = _deployments.Enqueue("p");
        await Task.Delay(300);
        Assert.False(_runs.Saw(first.RunId));

        _deployments.Cancel(first.RunId);
        await FinishedAsync(first.RunId);
        var ended = Journaled(first.RunId);
        Assert.Equal((RunState.Cancelled, "Stopped while queued."), (ended.State, ended.Refusal));
        Assert.False(_runs.Saw(first.RunId));

        _link.CheckGate.SetResult(new FragmentCheck(true));
        await deploying;
        await RunningAsync(second.RunId);
        // The run is Running a few statements before the orchestrator is handed it.
        await UntilAsync(() => _runs.Saw(second.RunId), "the orchestrator to be handed the run");
        _runs.End(second.RunId, RunOutcome.Succeeded);
        await FinishedAsync(second.RunId);
    }

    [Fact]
    public async Task A_Run_Sent_To_A_Deployment_That_Failed_Is_Refused_Saying_Why()
    {
        await ReplicaAsync("n");
        _link.CheckGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var deploying = DeployAsync(DataPlan("p", "n"));
        await UntilAsync(() => _deployments.ActivePlan is not null, "the deployment to be registered");
        var run = _deployments.Enqueue("p");
        // The run must have read the deployment, still being made, before the check fails and the deployment is forgotten.
        await Task.Delay(1000);

        _link.CheckGate.SetResult(new FragmentCheck(false, "no thanks"));
        await Assert.ThrowsAsync<ConflictException>(() => deploying);
        await FinishedAsync(run.RunId);

        var refused = Journaled(run.RunId);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.StartsWith("'p' is not ready: failed ", refused.Refusal);
        Assert.Contains("refused by n: no thanks", refused.Refusal);
        Assert.False(_runs.Saw(run.RunId));
    }

    [Fact]
    public async Task The_Plan_Deployed_Last_Is_The_Active_One_And_Falls_Back_When_It_Is_Removed()
    {
        await ReplicaAsync("n");
        await ReplicaAsync("m");
        Assert.Null(_deployments.ActivePlan);

        await DeployAsync(DataPlan("p", "n"));
        await DeployAsync(DataPlan("q", "m"));
        Assert.Equal("plan-q", _deployments.ActivePlan!.Id);
        Assert.Equal(("plan-p", "plan-q"), (_deployments.DeployedPlanId("p"), _deployments.DeployedPlanId("q")));
        Assert.Equal("q", _deployments.PlanOf("q")!.PipelineId);
        Assert.Null(_deployments.DeployedPlanId("x"));

        await _deployments.UndeployAsync("q", CancellationToken.None);
        Assert.Equal("plan-p", _deployments.ActivePlan!.Id);
        await _deployments.UndeployAsync("p", CancellationToken.None);
        Assert.Null(_deployments.ActivePlan);
        Assert.Null(_deployments.PlanOf("p"));
    }

    [Fact]
    public async Task A_Fragment_Is_Killed_On_Every_Replica_Of_Its_Node_And_Only_When_A_Plan_Deployed_Names_It()
    {
        var first = await ReplicaAsync("n");
        var second = await ReplicaAsync("n");
        await DeployAsync(DataPlan("p", "n"));

        var unknown = await Assert.ThrowsAsync<ConflictException>(() => _deployments.KillAsync("x@n", CancellationToken.None));
        Assert.Equal("'x@n' is not a fragment of a deployed plan.", unknown.Message);
        Assert.Equal(2, await _deployments.KillAsync("p@n", CancellationToken.None));
        Assert.Equal(new[] { first, second }.OrderBy(k => k.Instance), _link.Killed.Select(k => k.Replica).OrderBy(k => k.Instance));
        Assert.All(_link.Killed, killed => Assert.Equal("p@n", killed.Fragment));

        _link.Ended = 0;
        Assert.Equal(0, await _deployments.KillAsync("p@n", CancellationToken.None));

        foreach (var connection in _connectionsOf["n"]) _registry.Disconnected(connection);
        var offline = await Assert.ThrowsAsync<ConflictException>(() => _deployments.KillAsync("p@n", CancellationToken.None));
        Assert.Equal("n is offline.", offline.Message);
    }

    /// <summary>What the pages read: the events of a deployment and of a run, in the words the JSON gives them.</summary>
    [Fact]
    public async Task The_Events_Of_A_Deployment_And_Of_A_Run_Carry_The_States_As_Words()
    {
        using var host = new CoordinatorHost();
        using var started = host.CreateClient();
        var json = host.Services.GetRequiredService<IOptions<Microsoft.AspNetCore.Http.Json.JsonOptions>>().Value.SerializerOptions;
        var (_, live, unsubscribe) = _bus.Subscribe();
        try
        {
            await ReplicaAsync("n");
            await DeployAsync(DataPlan("p", "n"));
            var run = _deployments.Enqueue("p");
            await RunningAsync(run.RunId);
            _runs.End(run.RunId, RunOutcome.Failed);
            await FinishedAsync(run.RunId);
            await _deployments.UndeployAsync("p", CancellationToken.None);
            _link.Answer = new FragmentCheck(false, "no");
            await Assert.ThrowsAsync<ConflictException>(() => DeployAsync(DataPlan("q", "n")));
            await Task.Delay(300);

            var events = new List<ServerEvent>();
            while (live.TryRead(out var evt)) events.Add(evt);
            string StateOf(ServerEvent e) => JsonSerializer.SerializeToElement(e.Data, json).GetProperty("state").GetString()!;

            Assert.Equal(["deploying", "ready", "undeployed", "deploying", "failed"],
                events.Where(e => e.Type == "deploy").Select(StateOf));
            Assert.Equal(["queued", "running", "failed"], events.Where(e => e.Type == "run").Select(StateOf));
            var published = events.Where(e => e.Type == "deployments").ToList();
            Assert.NotEmpty(published);
            var states = published.SelectMany(e => JsonSerializer.SerializeToElement(e.Data, json).EnumerateArray())
                .Where(d => d.GetProperty("pipelineId").GetString() == "p").Select(d => d.GetProperty("state").GetString()!).ToList();
            Assert.NotEmpty(states);
            Assert.All(states, state => Assert.Contains(state, new[] { "deploying", "ready" }));
        }
        finally
        {
            unsubscribe();
        }
    }

    [Fact]
    public async Task With_MaxRunsPerDataNode_Two_Distinct_Pipelines_Run_Concurrently_While_Same_Pipeline_Stays_Serialized()
    {
        var deployments = TestDeployments.Create(
            _inventory, _link, _runs, new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, _bus,
            MemoryRunStore.Journal(_options), _options, _jobs, maxRunsPerDataNode: 2);
        var sink1 = TestBricks.Announced("snk1", BrickKind.Sink, """{"output":"sqlite:b1"}""", "sink");
        var sink2 = TestBricks.Announced("snk2", BrickKind.Sink, """{"output":"sqlite:b2"}""", "sink");
        await ReplicaAsync("n", bricks: [Brick(), sink1, sink2]);

        static DistributionPlan SinkPlan(string pipeline, string sink, BrickInfo brick)
        {
            FragmentUnit[] units = [new("src", FragmentUnitKind.Source, "src"), new(sink, FragmentUnitKind.Sink, sink, "src")];
            var fragment = new PlannedFragment(
                $"{pipeline}@n", "n", ["crm"], "", FragmentJob.VersionOf(units, FragmentJob.VersionsOver([Brick(), brick])),
                [], ["src", sink], FragmentForm.Bricks, Composition: units);
            return new DistributionPlan("plan-" + pipeline, pipeline, [], [fragment], [], [], [], null);
        }

        await deployments.DeployAsync(SinkPlan("p", "snk1", sink1), "test", CancellationToken.None);
        await deployments.DeployAsync(SinkPlan("q", "snk2", sink2), "test", CancellationToken.None);

        var p1 = deployments.Enqueue("p");
        var p2 = deployments.Enqueue("p");
        var q1 = deployments.Enqueue("q");

        await UntilAsync(
            () => deployments.Queue.Any(r => r.RunId == p1.RunId && r.State == RunState.Running)
                && deployments.Queue.Any(r => r.RunId == q1.RunId && r.State == RunState.Running),
            "p1 and q1 to run concurrently");
        Assert.False(_runs.Saw(p2.RunId));
        Assert.Equal(RunState.Queued, deployments.Queue.Single(r => r.RunId == p2.RunId).State);

        _runs.End(p1.RunId, RunOutcome.Succeeded);
        await UntilAsync(() => deployments.Queue.Any(r => r.RunId == p2.RunId && r.State == RunState.Running), "p2 to run after p1");
        _runs.End(p2.RunId, RunOutcome.Succeeded);
        _runs.End(q1.RunId, RunOutcome.Succeeded);
        await UntilAsync(() => deployments.Queue.Count == 0, "all runs to finish");
    }

    [Fact]
    public async Task Single_Node_Zero_Edge_Fixed_Plans_Sharing_A_Sink_Brick_Stay_Serialized_Under_MaxRunsPerDataNode()
    {
        var deployments = TestDeployments.Create(
            _inventory, _link, _runs, new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, _bus,
            MemoryRunStore.Journal(_options), _options, _jobs, maxRunsPerDataNode: 2);
        var sink = TestBricks.Announced("shared-snk", BrickKind.Sink, """{"output":"sqlite:shared"}""", "sink");
        await ReplicaAsync("n", bricks: [Brick(), sink]);

        DistributionPlan ZeroEdgePlan(string pipeline)
        {
            FragmentUnit[] units = [new("src", FragmentUnitKind.Source, "src"), new("snk", FragmentUnitKind.Sink, "shared-snk", "src")];
            var fragment = new PlannedFragment(
                $"{pipeline}@n", "n", ["crm"], "", FragmentJob.VersionOf(units, FragmentJob.VersionsOver([Brick(), sink])),
                [], ["src", "snk"], FragmentForm.Bricks, Composition: units);
            return new DistributionPlan("plan-" + pipeline, pipeline, [], [fragment], [], [], [], null);
        }

        await deployments.DeployAsync(ZeroEdgePlan("p"), "test", CancellationToken.None);
        await deployments.DeployAsync(ZeroEdgePlan("q"), "test", CancellationToken.None);

        var p1 = deployments.Enqueue("p");
        var q1 = deployments.Enqueue("q");

        await UntilAsync(() => deployments.Queue.Any(r => r.RunId == p1.RunId && r.State == RunState.Running), "p1 running");
        Assert.False(_runs.Saw(q1.RunId));
        Assert.Equal(RunState.Queued, deployments.Queue.Single(r => r.RunId == q1.RunId).State);

        _runs.End(p1.RunId, RunOutcome.Succeeded);
        await UntilAsync(() => deployments.Queue.Any(r => r.RunId == q1.RunId && r.State == RunState.Running), "q1 after p1");
        _runs.End(q1.RunId, RunOutcome.Succeeded);
        await UntilAsync(() => deployments.Queue.Count == 0, "all runs done");
    }

    [Fact]
    public async Task Raw_Yaml_Fragment_On_Data_Node_Is_Exclusive_Under_MaxRunsPerDataNode()
    {
        var deployments = TestDeployments.Create(
            _inventory, _link, _runs, new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, _bus,
            MemoryRunStore.Journal(_options), _options, _jobs, maxRunsPerDataNode: 2);
        var sink2 = TestBricks.Announced("snk2", BrickKind.Sink, """{"output":"sqlite:b2"}""", "sink");
        await ReplicaAsync("n", bricks: [Brick(), sink2], capabilities: [NodeAnnouncement.RawFragments]);

        var rawFragment = new PlannedFragment(
            "p@n", "n", ["crm"], "a:\n  input: generate:1\n  output: csv:out.csv\n", FragmentJob.VersionOf("a:\n  input: generate:1\n  output: csv:out.csv\n"),
            [], [], FragmentForm.Job, Composition: null);
        FragmentUnit[] units = [new("src", FragmentUnitKind.Source, "src"), new("snk2", FragmentUnitKind.Sink, "snk2", "src")];
        var brickFragment = new PlannedFragment(
            "q@n", "n", ["crm"], "", FragmentJob.VersionOf(units, FragmentJob.VersionsOver([Brick(), sink2])),
            [], ["src", "snk2"], FragmentForm.Bricks, Composition: units);

        await deployments.DeployAsync(new DistributionPlan("plan-p", "p", [], [rawFragment], [], [], [], null), "test", CancellationToken.None);
        await deployments.DeployAsync(new DistributionPlan("plan-q", "q", [], [brickFragment], [], [], [], null), "test", CancellationToken.None);

        var p1 = deployments.Enqueue("p");
        var q1 = deployments.Enqueue("q");

        await UntilAsync(() => deployments.Queue.Any(r => r.RunId == p1.RunId && r.State == RunState.Running), "p1 running");
        Assert.False(_runs.Saw(q1.RunId));
        Assert.Equal(RunState.Queued, deployments.Queue.Single(r => r.RunId == q1.RunId).State);

        _runs.End(p1.RunId, RunOutcome.Succeeded);
        await UntilAsync(() => deployments.Queue.Any(r => r.RunId == q1.RunId && r.State == RunState.Running), "q1 after p1");
        _runs.End(q1.RunId, RunOutcome.Succeeded);
        await UntilAsync(() => deployments.Queue.Count == 0, "all runs done");
    }

    [Fact]
    public void Armed_Deployment_With_Unknown_Brick_Holds_Exclusive_Node_Fail_Closed()
    {
        var bricks = new BrickCatalog(_inventory);
        var admission = new ReplicaAdmission(_registry, _state);
        var flow = new RightsFlowControl(_rights);
        var registry = new PlanRegistry(flow);
        var planner = new PlanBuilder(_inventory, bricks, registry, _rights);
        var service = new DeploymentService(
            new DeploymentLedger(), _inventory, _link, admission, registry,
            new LaunchPlanner(new AutoPlacer(bricks, _inventory, planner, _rights), bricks, _inventory, admission, _rights),
            new BindingVerifier(bricks, new NodeRequests(_inventory, null!), _bus, _options),
            new DeploymentStore(MemoryDeploymentStore.At(_options.StateDir), Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance),
            _jobs, _bus, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        var deployment = new Deployment
        {
            PipelineId = "armed-missing",
            Armed = new ArmedDeployment(
                "armed-missing", "1234567890", "job-sha", null,
                new Dictionary<string, Binding>(StringComparer.Ordinal) { ["dst"] = new("n", "missing-brick") },
                DateTimeOffset.UtcNow, "test"),
            Origin = "library",
            DeployedAt = DateTimeOffset.UtcNow,
        };
        var claim = service.HeldResources(
            deployment,
            new Dictionary<string, NodeRole>(StringComparer.Ordinal) { ["n"] = NodeRole.Data },
            new Dictionary<string, BrickKind>(StringComparer.Ordinal));

        Assert.NotNull(claim.ExclusiveNodes);
        Assert.Contains("n", claim.ExclusiveNodes);
    }
}
