using System.Collections.Concurrent;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Coordinator.Server.Stores;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
using TransportR.Hub;
using Xunit;
using DtPipe.Tests.Shared;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// The cursor of a pipeline between runs, with a scripted orchestrator whose runs the test ends: it is read when a run starts and
/// kept only at the verdict of the whole run, one entry per value of the parameters that key it, a launch beside a run of the same key
/// is refused once a cursor exists, and a brick that changed since the value was kept refuses the next run by name. One data node
/// <c>n</c> holds a source brick and a sink brick that tracks <c>id</c>.
/// </summary>
public sealed class CursorRunTests : IDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);
    private const string SinkJson = """{"output":"sqlite:b","cursor":"id"}""";

    private sealed class Link : INodeLink
    {
        public Task<FragmentCheck> CheckAsync(ReplicaKey replica, FragmentSpec spec, CancellationToken ct) => Task.FromResult(new FragmentCheck(true));
        public Task<int> KillAsync(ReplicaKey replica, string fragment, CancellationToken ct) => Task.FromResult(0);
        public Task<LaunchResult> LaunchAsync(ReplicaKey replica, LaunchRequest request, CancellationToken ct) => throw new NotSupportedException();
        public Task<bool> WireAsync(ReplicaKey replica, string runId, string fragment, string alias, string transferId, CancellationToken ct) => throw new NotSupportedException();
        public Task<bool> CancelAsync(ReplicaKey replica, string runId, string fragment, CancellationToken ct) => throw new NotSupportedException();
    }

    private sealed class ScriptedRuns : IRunOrchestrator
    {
        public ConcurrentQueue<RunSpec> Specs { get; } = new();
        private readonly ConcurrentDictionary<string, TaskCompletionSource<RunResult>> _ends = new();

        public Task<RunResult> RunAsync(RunSpec spec, CancellationToken ct = default)
        {
            Specs.Enqueue(spec);
            var end = _ends.GetOrAdd(spec.RunId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
            ct.Register(() => end.TrySetResult(Result(RunOutcome.Cancelled, null)));
            return end.Task;
        }

        public Task<ExitedAck> OnExitedAsync(ReplicaKey replica, FragmentExit exit) => throw new NotSupportedException();

        public void End(string runId, RunOutcome outcome, string? cursor) =>
            _ends.GetOrAdd(runId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult(Result(outcome, cursor));
    }

    private static RunResult Result(RunOutcome outcome, string? cursor) => new(
        outcome, null, [],
        cursor is null
            ? new Dictionary<string, FragmentExitReport>()
            : new Dictionary<string, FragmentExitReport>
            {
                ["p@n"] = new("p@n", 0, null, null, new Dictionary<string, long>(), new Dictionary<string, CursorReport> { ["snk"] = new("id", "integer", cursor) }),
            },
        []);

    private sealed class RefusingCursorStore : ICursorStore
    {
        public IReadOnlyList<StoredCursor> Load() => [];
        public void Save(string pipeline, string alias, string document) => throw new StoreUnavailableException("the cursors");
        public void Delete(string pipeline, string alias) => throw new StoreUnavailableException("the cursors");
    }

    /// <summary>A store in memory whose first write waits, once it has said so, until the test lets it go.</summary>
    private sealed class HeldCursorStore : ICursorStore
    {
        private int _held = 1;

        public MemoryCursorStore Kept { get; } = new();
        public SemaphoreSlim Entered { get; } = new(0);
        public ManualResetEventSlim Released { get; } = new(false);

        public IReadOnlyList<StoredCursor> Load() => Kept.Load();

        public void Save(string pipeline, string alias, string document)
        {
            if (Interlocked.Exchange(ref _held, 0) == 1)
            {
                Entered.Release();
                Released.Wait(Wait);
            }
            Kept.Save(pipeline, alias, document);
        }

        public void Delete(string pipeline, string alias) => Kept.Delete(pipeline, alias);
    }

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "cursor-" + Guid.NewGuid().ToString("N"));
    private readonly RightsStore _rights;
    private readonly ReplicaRegistry _registry = new();
    private readonly InMemoryStateStore _state = new();
    private readonly NodeInventory _inventory;
    private readonly ScriptedRuns _runs = new();
    private readonly RunJournal _journal;
    private readonly EventBus _bus = new();
    private readonly DeploymentManager _deployments;
    private int _connections;

    public CursorRunTests() : this(null) { }

    private CursorRunTests(ICursorStore? cursors)
    {
        Directory.CreateDirectory(_dir);
        var seed = Path.Combine(_dir, "seed.json");
        File.WriteAllText(seed, """{ "matrix": {}, "identities": [ { "clientId": "node-n", "name": "n", "description": "", "groups": ["crm"] } ] }""");
        var options = new CoordinatorServerOptions
        {
            StateDir = Path.Combine(_dir, "state"), Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret", RightsSeed = seed,
        };
        _rights = MemoryRightsStore.Rights(options);
        _inventory = new NodeInventory(_registry);
        _journal = new RunJournal(MemoryRunStore.At(options.StateDir), NullLogger<RunJournal>.Instance);
        _deployments = TestDeployments.Create(
            _inventory, new Link(), _runs, new ReplicaAdmission(_registry, _state), new RightsFlowControl(_rights), _rights, _bus,
            _journal, options, new FakeJobs(), cursors: cursors);
    }

    public void Dispose() { if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true); }

    internal static readonly ParameterInfo Region = new("region", "enum", ["EU", "US"], "EU");

    /// <summary><c>region</c>, keeping a cursor for each of its values.</summary>
    internal static readonly ParameterInfo KeyingRegion = Region with { Cursor = ParameterValues.CursorPerValue };

    /// <summary>
    /// The source brick, declaring <paramref name="declared"/>, which the sink never does. The declaration is part of its text, so a
    /// marker added changes its version, as it does on a node.
    /// </summary>
    internal static BrickInfo Source(params ParameterInfo[] declared) =>
        TestBricks.Announced("src", BrickKind.Source, SourceText(declared), "source") with { Parameters = declared.Length > 0 ? declared : null };

    private static string SourceText(ParameterInfo[] declared) => declared.Length == 0
        ? """{"input":"sqlite:a"}"""
        : JsonSerializer.Serialize(
            new
            {
                input = "sqlite:a",
                parameters = declared.ToDictionary(p => p.Name, p => new { type = p.Type, values = p.Values, @default = p.Default, cursor = p.Cursor }),
            },
            new JsonSerializerOptions { DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull });

    internal static BrickInfo Sink(string json = SinkJson) => TestBricks.Announced("snk", BrickKind.Sink, json, "sink");

    private async Task AnnounceAsync(BrickInfo sink, params ParameterInfo[] declared)
    {
        var client = Guid.NewGuid();
        await _state.SaveClientAsync(new ClientRegistration(client, "data-n", ["crm"], null, null, DateTime.UtcNow, Subject: "node-n"));
        var announcement = new NodeAnnouncement("n", "", [], NodeRole.Data, [Source(declared), sink], InstanceId: Guid.NewGuid(), DataPlaneClientId: client);
        _registry.Announce($"c-{Interlocked.Increment(ref _connections)}", "node-n", announcement, ["crm"], () => { });
        _inventory.Announced("n", "node-n", announcement, ["crm"]);
    }

    /// <summary>The pipeline <c>p</c>: the source <c>src</c>, declaring <paramref name="declared"/>, feeds the sink <c>snk</c>, both on <c>n</c>.</summary>
    internal static DistributionPlan Plan(params ParameterInfo[] declared)
    {
        FragmentUnit[] units = [new("src", FragmentUnitKind.Source, "src"), new("snk", FragmentUnitKind.Sink, "snk", "src")];
        var fragment = new PlannedFragment(
            "p@n", "n", ["crm"], "", FragmentJob.VersionOf(units, FragmentJob.VersionsOver([Source(declared), Sink()])), [], ["src", "snk"], FragmentForm.Bricks, Composition: units,
            ParameterNames: declared.Length > 0 ? [.. declared.Select(p => p.Name)] : null);
        UnitView[] views =
        [
            new("src", "src", new BranchView("src", "brick:n/src", null, [], [], null, [], [], []), [], "n", "n"),
            new("snk", "snk", new BranchView("snk", null, "brick:n/snk", ["src"], [], null, [], [], []), ["src"], "n", "n"),
        ];
        return new DistributionPlan("plan-p", "p", views, [fragment], [], [], [], null, declared.Length > 0 ? declared : null);
    }

    private async Task DeployAsync(params ParameterInfo[] declared)
    {
        await AnnounceAsync(Sink(), declared);
        await _deployments.DeployAsync(Plan(declared), "test", CancellationToken.None);
    }

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(what);
            await Task.Delay(10);
        }
    }

    private Task<RunView> RunToEndAsync(RunOutcome outcome, string? reported, string? region = null) =>
        RunToEndAsync(outcome, reported, region is null ? null : new Dictionary<string, string> { ["region"] = region });

    /// <summary>Launches a run given <paramref name="values"/> and ends it with <paramref name="outcome"/>; a run refused before it ran is returned as it was journaled.</summary>
    private async Task<RunView> RunToEndAsync(RunOutcome outcome, string? reported, IReadOnlyDictionary<string, string>? values)
    {
        var run = _deployments.Enqueue("p", null, values);
        await UntilAsync(
            () => _deployments.Queue.Any(r => r.RunId == run.RunId && r.State == RunState.Running) || _journal.List().Any(r => r.RunId == run.RunId),
            $"{run.RunId} to run");
        _runs.End(run.RunId, outcome, reported);
        await UntilAsync(() => _journal.List().Any(r => r.RunId == run.RunId), $"{run.RunId} to be journaled");
        return _journal.List().Single(r => r.RunId == run.RunId);
    }

    /// <summary>The <c>cursors</c> events published so far, as <c>pipeline/alias</c>.</summary>
    private List<string> CursorEvents()
    {
        var (backlog, _, unsubscribe) = _bus.Subscribe();
        unsubscribe();
        return backlog.Where(e => e.Type == "cursors").Select(e => JsonSerializer.SerializeToElement(e.Data, JsonSerializerOptions.Web))
            .Select(d => $"{d.GetProperty("pipeline").GetString()}/{d.GetProperty("alias").GetString()}").ToList();
    }

    private CursorLaunch? StartedFrom(string runId) => _runs.Specs.Single(s => s.RunId == runId).Fragments.Single().Cursor;

    [Fact]
    public async Task The_Second_Run_Starts_From_The_Value_The_First_Kept()
    {
        await DeployAsync();

        var first = await RunToEndAsync(RunOutcome.Succeeded, "42");
        Assert.Null(StartedFrom(first.RunId));
        Assert.Equal([new CursorOutcome("snk", true, "42", null)], first.Cursors);

        var second = await RunToEndAsync(RunOutcome.Succeeded, "57");
        Assert.Equal(new CursorLaunch("id", "integer", "42"), StartedFrom(second.RunId));
        var kept = Assert.Single(_deployments.Cursors.Of("p"));
        Assert.Equal(("57", second.RunId), (kept.Value, kept.RunId));
    }

    [Theory]
    [InlineData(RunOutcome.Failed)]
    [InlineData(RunOutcome.Cancelled)]
    public async Task A_Run_That_Did_Not_Succeed_As_A_Whole_Advances_Nothing(RunOutcome outcome)
    {
        await DeployAsync();
        await RunToEndAsync(RunOutcome.Succeeded, "42");

        var lost = await RunToEndAsync(outcome, "99");

        Assert.Null(lost.Cursors);
        Assert.Equal("42", Assert.Single(_deployments.Cursors.Of("p")).Value);
        var next = await RunToEndAsync(RunOutcome.Succeeded, "57");
        Assert.Equal("42", StartedFrom(next.RunId)!.Value);
    }

    [Fact]
    public async Task A_Launch_Beside_A_Run_Is_Refused_Once_A_Cursor_Exists_And_Not_Before()
    {
        await DeployAsync();

        var firstEver = _deployments.Enqueue("p");
        await UntilAsync(() => _deployments.Queue.Any(r => r.RunId == firstEver.RunId && r.State == RunState.Running), "the first run");
        var waiting = _deployments.Enqueue("p");
        Assert.Equal(RunState.Queued, waiting.State);
        _runs.End(firstEver.RunId, RunOutcome.Succeeded, "42");
        await UntilAsync(() => _deployments.Queue.Any(r => r.RunId == waiting.RunId && r.State == RunState.Running), "the waiting run");

        var refused = Assert.Throws<ConflictException>(() => _deployments.Enqueue("p"));
        Assert.Contains(waiting.RunId, refused.Message);
        Assert.Contains("advances its cursor", refused.Message);
        Assert.Equal("42", StartedFromOrNull(waiting.RunId)!.Value);
        Assert.Throws<ConflictException>(() => _deployments.ResetCursor("p", "snk", CursorKeeper.NoKey, "ann@x.test"));
        _runs.End(waiting.RunId, RunOutcome.Succeeded, "50");
        await UntilAsync(() => _journal.List().Any(r => r.RunId == waiting.RunId), "the end");
    }

    private CursorLaunch? StartedFromOrNull(string runId) => _runs.Specs.SingleOrDefault(s => s.RunId == runId)?.Fragments.Single().Cursor;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Brick_That_Changed_Since_The_Value_Was_Kept_Refuses_The_Run_By_Name_Until_A_Reset_Or_A_Value(bool setAValue)
    {
        await DeployAsync();
        await RunToEndAsync(RunOutcome.Succeeded, "42");

        await AnnounceAsync(Sink("""{"output":"sqlite:b","cursor":"updated_at"}"""));
        var run = _deployments.Enqueue("p");
        await UntilAsync(() => _journal.List().Any(r => r.RunId == run.RunId), "the refusal");

        var refused = _journal.List().Single(r => r.RunId == run.RunId);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.Contains("sink brick 'n/snk' changed since the cursor of 'snk' was kept", refused.Refusal);
        Assert.Contains("reset the cursor", refused.Refusal);
        Assert.DoesNotContain(_runs.Specs, s => s.RunId == run.RunId);

        if (setAValue)
        {
            var set = await _deployments.SetCursorAsync("p", "snk", CursorKeeper.NoKey, null, "50", "ann@x.test");
            Assert.Equal((null, "ann@x.test"), (set.RunId, set.SetBy));
            Assert.Equal(["p/snk", "p/snk"], CursorEvents());
            var resumed = await RunToEndAsync(RunOutcome.Succeeded, "60");
            Assert.Equal("50", StartedFrom(resumed.RunId)!.Value);
            Assert.Equal("60", Assert.Single(_deployments.Cursors.Of("p")).Value);
            Assert.Equal(["p/snk", "p/snk", "p/snk"], CursorEvents());
            return;
        }
        Assert.Equal(["p/snk"], CursorEvents());
        Assert.True(_deployments.ResetCursor("p", "snk", CursorKeeper.NoKey, "ann@x.test"));
        Assert.Equal(["p/snk", "p/snk"], CursorEvents());
        var restarted = await RunToEndAsync(RunOutcome.Succeeded, "7");
        Assert.Null(StartedFrom(restarted.RunId));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Run_Given_Other_Values_Than_The_Cursor_Was_Kept_Under_Is_Refused_And_Advances_Nothing_Until_A_Reset_Or_A_Value(bool setAValue)
    {
        await DeployAsync(Region);
        var kept = await RunToEndAsync(RunOutcome.Succeeded, "42", region: "EU");
        var basis = Assert.Single(_deployments.Cursors.Of("p")).Basis!;
        Assert.Equal([("n/snk", null), ("n/src", "EU")], basis.OrderBy(b => b.Brick).Select(b => (b.Brick, b.Parameters?["region"])));

        var run = _deployments.Enqueue("p", null, new Dictionary<string, string> { ["region"] = "US" });
        await UntilAsync(() => _journal.List().Any(r => r.RunId == run.RunId), "the refusal");

        var refused = _journal.List().Single(r => r.RunId == run.RunId);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.Equal(
            "The source brick 'n/src' is given other parameter values than when the cursor of 'snk' was kept (region=EU → region=US): reset the cursor or set a value.",
            refused.Refusal);
        Assert.DoesNotContain(_runs.Specs, s => s.RunId == run.RunId);
        Assert.Equal(("42", kept.RunId), (Assert.Single(_deployments.Cursors.Of("p")).Value, _deployments.Cursors.Of("p")[0].RunId));

        var same = await RunToEndAsync(RunOutcome.Succeeded, "50", region: "EU");
        Assert.Equal("42", StartedFrom(same.RunId)!.Value);

        if (setAValue) await _deployments.SetCursorAsync("p", "snk", CursorKeeper.NoKey, null, "50", "ann@x.test");
        else Assert.True(_deployments.ResetCursor("p", "snk", CursorKeeper.NoKey, "ann@x.test"));
        var adopted = await RunToEndAsync(RunOutcome.Succeeded, "60", region: "US");
        Assert.Equal(setAValue ? "50" : null, StartedFrom(adopted.RunId)?.Value);
        Assert.Equal("US", Assert.Single(_deployments.Cursors.Of("p")).Basis!.Single(b => b.Brick == "n/src").Parameters!["region"]);
    }

    /// <summary>
    /// A cursor kept while no parameter keyed it is the entry of the empty key, kept with <c>region=EU</c>. The source then declares
    /// <c>region</c> <c>per-value</c>, which changes its version: a run of <c>EU</c> has no entry, and the entry beside it was kept on
    /// the source before the change, so the run is refused by name and reads nothing. A value set for <c>EU</c> serves that key and leaves
    /// <c>US</c> refused while the stale entry stays; a reset forgets it, and then every key starts from the default of the token.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Marker_Added_Since_A_Cursor_Was_Kept_Refuses_A_Key_With_No_Entry_By_Name_Until_A_Reset_Or_A_Value(bool setAValue)
    {
        await DeployAsync(Region);
        await RunToEndAsync(RunOutcome.Succeeded, "42", region: "EU");
        Assert.Equal([("no values", "42")], Entries().Select(e => (e.Key, e.Value)));

        await DeployAsync(KeyingRegion);
        var refused = await RefusedAsync("EU");

        Assert.Equal(
            $"The cursor of 'snk' has no entry for region=EU, and the source brick 'n/src' changed since its entry of the empty key was kept (version {Source(Region).Version} → {Source(KeyingRegion).Version}): reset the cursor or set a value.",
            refused.Refusal);
        Assert.Single(_deployments.Cursors.Of("p"));

        if (setAValue)
        {
            _deployments.Cursors.Set("p", "snk", In("EU"), "integer", "50", "ann@x.test");
            var served = await RunToEndAsync(RunOutcome.Succeeded, "60", region: "EU");
            Assert.Equal("50", StartedFrom(served.RunId)!.Value);
            Assert.Contains("has no entry for region=US, and the source brick 'n/src' changed", (await RefusedAsync("US")).Refusal);
            return;
        }
        Assert.True(_deployments.ResetCursor("p", "snk", CursorKeeper.NoKey, "ann@x.test"));
        var eu = await RunToEndAsync(RunOutcome.Succeeded, "60", region: "EU");
        var us = await RunToEndAsync(RunOutcome.Succeeded, "7", region: "US");

        Assert.Equal((RunState.Succeeded, RunState.Succeeded), (eu.State, us.State));
        Assert.Equal((null, null), (StartedFrom(eu.RunId), StartedFrom(us.RunId)));
        Assert.Equal([("region=EU", "60", eu.RunId), ("region=US", "7", us.RunId)], Entries());
    }

    /// <summary>
    /// The routes' set names an entry: one that a refused key has no entry for is created by it and lifts that key's refusal, the next run
    /// of the key starts from the value set, and a key that no run could read, or an entry beside it, is left as it was.
    /// </summary>
    [Fact]
    public async Task A_Value_Set_For_The_Key_Of_A_Refused_Run_Creates_Its_Entry_And_The_Next_Run_Of_That_Key_Starts_From_It()
    {
        await DeployAsync(Region);
        await RunToEndAsync(RunOutcome.Succeeded, "42", region: "EU");
        await DeployAsync(KeyingRegion);
        await RefusedAsync("US");

        var set = await _deployments.SetCursorAsync("p", "snk", In("US"), "integer", "9", "ann@x.test");
        var served = await RunToEndAsync(RunOutcome.Succeeded, "12", region: "US");

        Assert.Equal((null, "ann@x.test"), (set.RunId, set.SetBy));
        Assert.Equal("9", StartedFrom(served.RunId)!.Value);
        Assert.Equal(["p/snk", "p/snk", "p/snk"], CursorEvents());
        Assert.Contains("is no value of region", (await Assert.ThrowsAsync<ConflictException>(() => _deployments.SetCursorAsync("p", "snk", In("ASIA"), "integer", "1", "ann@x.test"))).Message);
        Assert.Equal([("no values", "42"), ("region=US", "12")], Entries().Select(e => (e.Key, e.Value)));
    }

    /// <summary>
    /// A change to the entry of one key is refused while a run that reads it is waiting or in flight and passes beside a run of another key;
    /// a forget of every entry, which any run reads, is refused beside any run.
    /// </summary>
    [Fact]
    public async Task A_Set_Or_A_Reset_Of_One_Key_Is_Refused_Beside_A_Run_That_Reads_It_And_Passes_Beside_A_Run_Of_Another_Key()
    {
        await DeployAsync(KeyingRegion);
        _deployments.Cursors.Set("p", "snk", In("EU"), "integer", "1", "seed@x.test");
        _deployments.Cursors.Set("p", "snk", In("US"), "integer", "2", "seed@x.test");
        var running = _deployments.Enqueue("p", null, In("EU"));
        await UntilAsync(() => _deployments.Queue.Any(r => r.RunId == running.RunId && r.State == RunState.Running), "the run");

        var set = await _deployments.SetCursorAsync("p", "snk", In("US"), "integer", "5", "ann@x.test");
        var refusedSet = await Assert.ThrowsAsync<ConflictException>(() => _deployments.SetCursorAsync("p", "snk", In("EU"), "integer", "5", "ann@x.test"));
        var refusedReset = Assert.Throws<ConflictException>(() => _deployments.ResetCursor("p", "snk", In("EU"), "ann@x.test"));
        var refusedAll = Assert.Throws<ConflictException>(() => _deployments.ResetCursor("p", "snk", CursorKeeper.NoKey, "ann@x.test"));
        var waiting = _deployments.Enqueue("p", null, In("US"));
        var refusedWaiting = Assert.Throws<ConflictException>(() => _deployments.ResetCursor("p", "snk", In("US"), "ann@x.test"));

        Assert.Equal("5", set.Value);
        Assert.All(new[] { refusedSet, refusedReset, refusedWaiting }, e => Assert.Contains("reads the entry for region=", e.Message));
        Assert.Contains(running.RunId, refusedSet.Message);
        Assert.Contains(waiting.RunId, refusedWaiting.Message);
        Assert.Contains("keeps its cursor when it ends", refusedAll.Message);
        _runs.End(running.RunId, RunOutcome.Succeeded, "10");
        await UntilAsync(() => _deployments.Queue.Any(r => r.RunId == waiting.RunId && r.State == RunState.Running), "the waiting run");
        Assert.True(_deployments.ResetCursor("p", "snk", In("EU"), "ann@x.test"));
        _runs.End(waiting.RunId, RunOutcome.Succeeded, "11");
        await UntilAsync(() => _journal.List().Any(r => r.RunId == waiting.RunId), "the end");
        Assert.Equal([("region=US", "11", waiting.RunId)], Entries());
    }

    /// <summary>Launches a run of <paramref name="region"/> that the cursor refuses, and returns it as journaled: refused, nothing read.</summary>
    private async Task<RunView> RefusedAsync(string region)
    {
        var run = _deployments.Enqueue("p", null, In(region));
        await UntilAsync(() => _journal.List().Any(r => r.RunId == run.RunId), "the refusal");
        var refused = _journal.List().Single(r => r.RunId == run.RunId);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.DoesNotContain(_runs.Specs, s => s.RunId == run.RunId);
        return refused;
    }

    [Fact]
    public async Task A_Cursor_Keyed_By_A_Value_Is_Kept_For_Each_Value_And_Each_Run_Starts_From_The_One_Kept_Under_Its_Own()
    {
        await DeployAsync(KeyingRegion);

        var eu = await RunToEndAsync(RunOutcome.Succeeded, "42", region: "EU");
        // A new key beside an entry kept on the bricks as they are starts from the default of the token.
        var us = await RunToEndAsync(RunOutcome.Succeeded, "7", region: "US");
        Assert.Equal((RunState.Succeeded, null), (us.State, us.Refusal));
        Assert.Null(StartedFrom(us.RunId));
        var euAgain = await RunToEndAsync(RunOutcome.Succeeded, "50", region: "EU");
        var usAgain = await RunToEndAsync(RunOutcome.Succeeded, "9", region: "US");

        Assert.Equal(RunState.Succeeded, eu.State);
        Assert.Equal(("42", "7"), (StartedFrom(euAgain.RunId)!.Value, StartedFrom(usAgain.RunId)!.Value));
        Assert.Equal([("region=EU", "50", euAgain.RunId), ("region=US", "9", usAgain.RunId)], Entries());
        // The value that keys an entry is its key, not part of what it was kept with.
        Assert.All(_deployments.Cursors.Of("p"), c => Assert.All(c.Basis!, b => Assert.Null(b.Parameters)));
    }

    /// <summary>The pipeline's entries, as their key, their value and the run that kept them.</summary>
    private List<(string Key, string Value, string? RunId)> Entries() =>
        [.. _deployments.Cursors.Of("p").Select(c => (ParameterSets.Show(c.Key), c.Value, c.RunId))];

    [Fact]
    public async Task A_Run_Given_No_Value_And_A_Run_Given_The_Default_Read_One_Entry()
    {
        await DeployAsync(KeyingRegion);

        var defaulted = await RunToEndAsync(RunOutcome.Succeeded, "42", values: null);
        var given = await RunToEndAsync(RunOutcome.Succeeded, "50", region: "EU");

        Assert.Equal("42", StartedFrom(given.RunId)!.Value);
        Assert.Equal([("region=EU", "50", given.RunId)], Entries());
        Assert.Equal(RunState.Succeeded, defaulted.State);
    }

    [Fact]
    public async Task A_Shared_Parameter_That_Changes_Refuses_Nothing_And_Is_Not_Kept()
    {
        var batch = new ParameterInfo("batch", "integer", null, "0", ParameterValues.CursorShared);
        await DeployAsync(batch);

        var first = await RunToEndAsync(RunOutcome.Succeeded, "42", new Dictionary<string, string> { ["batch"] = "1" });
        var second = await RunToEndAsync(RunOutcome.Succeeded, "57", new Dictionary<string, string> { ["batch"] = "2" });

        Assert.Equal((RunState.Succeeded, "42"), (second.State, StartedFrom(second.RunId)!.Value));
        var kept = Assert.Single(_deployments.Cursors.Of("p"));
        Assert.Equal((0, "57"), (kept.Key.Count, kept.Value));
        Assert.All(kept.Basis!, b => Assert.Null(b.Parameters));
        Assert.Equal(RunState.Succeeded, first.State);
    }

    [Fact]
    public async Task A_Cursor_Kept_As_One_Record_Is_Read_As_The_Entry_No_Parameter_Keys_And_Written_Back_As_One_Record()
    {
        var store = new MemoryCursorStore();
        // A document that is one record, with no entries: the form a cursor is kept in by a coordinator that keys none.
        store.Save("p", "snk", $$"""
            {"pipeline":"p","alias":"snk","column":"id","type":"integer","value":"42",
             "basis":[{"role":"sink","brick":"n/snk","version":"{{Sink().Version}}","parameters":null},
                      {"role":"source","brick":"n/src","version":"{{Source().Version}}","parameters":null}],
             "runId":"7","updatedAt":"2026-11-01T00:00:00+00:00","setBy":null}
            """);
        using var upgraded = new CursorRunTests(store);
        var read = Assert.Single(upgraded._deployments.Cursors.Of("p"));
        Assert.Equal((0, "42", "7"), (read.Key.Count, read.Value, read.RunId));

        await upgraded.DeployAsync();
        var run = await upgraded.RunToEndAsync(RunOutcome.Succeeded, "57");

        Assert.Equal("42", upgraded.StartedFrom(run.RunId)!.Value);
        // The document stays one record, the form a coordinator that keys none reads: no entries, the cursor at the root.
        var written = Assert.Single(store.Load()).Document;
        using var document = JsonDocument.Parse(written);
        Assert.False(document.RootElement.TryGetProperty("entries", out _));
        Assert.Equal(("p", "snk", "57"), (document.RootElement.GetProperty("pipeline").GetString(), document.RootElement.GetProperty("alias").GetString(), document.RootElement.GetProperty("value").GetString()));
        var earlier = JsonSerializer.Deserialize<EarlierRecord>(written, new JsonSerializerOptions(JsonSerializerDefaults.Web))!;
        Assert.Equal(("p", "snk", "57"), (earlier.Pipeline, earlier.Alias, earlier.Value));
        using var restarted = new CursorRunTests(store);
        var reread = Assert.Single(restarted._deployments.Cursors.Of("p"));
        Assert.Equal((0, "57"), (reread.Key.Count, reread.Value));
    }

    /// <summary>The record as a coordinator that keys no cursor reads it: no key, and a basis without parameters.</summary>
    private sealed record EarlierRecord(
        string Pipeline, string Alias, string Column, string Type, string Value, IReadOnlyList<EarlierBasis>? Basis, string? RunId,
        DateTimeOffset UpdatedAt, string? SetBy);

    private sealed record EarlierBasis(string Role, string Brick, string Version);

    [Fact]
    public async Task The_Entries_Of_Every_Key_Survive_A_Restart_Of_The_Coordinator()
    {
        var store = new MemoryCursorStore();
        using (var before = new CursorRunTests(store))
        {
            await before.DeployAsync(KeyingRegion);
            await before.RunToEndAsync(RunOutcome.Succeeded, "42", region: "EU");
            await before.RunToEndAsync(RunOutcome.Succeeded, "7", region: "US");
            using var split = JsonDocument.Parse(Assert.Single(store.Load()).Document);
            Assert.Equal(2, split.RootElement.GetProperty("entries").GetArrayLength());
        }

        using var after = new CursorRunTests(store);
        await after.DeployAsync(KeyingRegion);
        var eu = await after.RunToEndAsync(RunOutcome.Succeeded, "50", region: "EU");
        var us = await after.RunToEndAsync(RunOutcome.Succeeded, "9", region: "US");

        Assert.Equal(("42", "7"), (after.StartedFrom(eu.RunId)!.Value, after.StartedFrom(us.RunId)!.Value));
    }

    /// <summary>
    /// A person sets the entry of one value while a run keeps the entry of another, in one document: the set waits at the write gate
    /// until the run's entry is published, and then writes both, so neither writes over the other.
    /// </summary>
    [Fact]
    public async Task A_Value_Set_For_One_Key_While_A_Run_Keeps_Another_Key_Of_The_Same_Branch_Leaves_Both()
    {
        var store = new HeldCursorStore();
        using var held = new CursorRunTests(store);
        await held.DeployAsync(KeyingRegion);
        var run = held._deployments.Enqueue("p", null, new Dictionary<string, string> { ["region"] = "EU" });
        await UntilAsync(() => held._deployments.Queue.Any(r => r.RunId == run.RunId && r.State == RunState.Running), "the run");

        held._runs.End(run.RunId, RunOutcome.Succeeded, "42");
        Assert.True(await store.Entered.WaitAsync(Wait), "the run's write");
        var set = Task.Run(() => held._deployments.Cursors.Set("p", "snk", new Dictionary<string, string> { ["region"] = "US" }, "integer", "5", "ann@x.test"));
        await Task.Delay(200);
        Assert.False(set.IsCompleted, "the set waits for the run's entry to be published");
        store.Released.Set();
        await set;
        await UntilAsync(() => held._journal.List().Any(r => r.RunId == run.RunId), "the run's end");

        Assert.Equal([("region=EU", "42", run.RunId), ("region=US", "5", null)], held.Entries());
        using var restarted = new CursorRunTests(store.Kept);
        Assert.Equal(held.Entries(), restarted.Entries());
    }

    private static Dictionary<string, string> In(string region) => new() { ["region"] = region };

    /// <summary>
    /// Two sinks <c>a</c> and <c>b</c> fed by the one source of a fragment, which takes one cursor: entries of the two that one run would
    /// read together are refused, at a launch and by the health, and entries kept under other values are not.
    /// </summary>
    [Fact]
    public async Task Two_Cursors_From_One_Fragment_Are_Refused_Only_Where_One_Run_Would_Read_Both()
    {
        await AnnounceAsync(Sink(), KeyingRegion);
        FragmentUnit[] units = [new("src", FragmentUnitKind.Source, "src"), new("a", FragmentUnitKind.Sink, "snk", "src"), new("b", FragmentUnitKind.Sink, "snk", "src")];
        var fragment = new PlannedFragment("p@n", "n", ["crm"], "", "v", [], ["src", "a", "b"], FragmentForm.Bricks, Composition: units, ParameterNames: ["region"]);
        UnitView[] views =
        [
            new("src", "src", new BranchView("src", "brick:n/src", null, [], [], null, [], [], []), [], "n", "n"),
            new("a", "a", new BranchView("a", null, "brick:n/snk", ["src"], [], null, [], [], []), ["src"], "n", "n"),
            new("b", "b", new BranchView("b", null, "brick:n/snk", ["src"], [], null, [], [], []), ["src"], "n", "n"),
        ];
        var plan = new DistributionPlan("plan-p", "p", views, [fragment], [], [], [], null, [KeyingRegion]);
        var keeper = _deployments.Cursors;
        keeper.Set("p", "a", In("EU"), "integer", "1", "ann@x.test");
        keeper.Set("p", "b", In("US"), "integer", "2", "ann@x.test");

        Assert.All(keeper.Judge("p", plan), j => Assert.Null(j.Refusal));
        Assert.Equal(["a"], keeper.Judge("p", plan, In("EU")).Select(j => j.Alias));

        keeper.Set("p", "b", In("EU"), "integer", "3", "ann@x.test");
        const string refusal = "The cursors of 'a' for region=EU and 'b' for region=EU both start from p@n, which takes one: reset one of them.";
        Assert.Equal(refusal, Assert.Single(keeper.Judge("p", plan, In("EU")), j => j.Refusal is not null).Refusal);
        Assert.Equal(refusal, Assert.Single(keeper.Judge("p", plan), j => j.Refusal is not null).Refusal);
        Assert.Equal(("b", "2"), (Assert.Single(keeper.Judge("p", plan, In("US"))).Alias, keeper.Launches("p", plan, In("US"))["p@n"].Value));
    }

    [Fact]
    public async Task A_Store_That_Refuses_The_Write_Leaves_The_Run_Succeeded_And_Says_The_Cursor_Did_Not_Advance()
    {
        using var refusing = new CursorRunTests(new RefusingCursorStore());
        await refusing.DeployAsync();

        var run = await refusing.RunToEndAsync(RunOutcome.Succeeded, "42");

        Assert.Equal(RunState.Succeeded, run.State);
        var outcome = Assert.Single(run.Cursors!);
        Assert.False(outcome.Kept);
        Assert.Contains("did not advance", outcome.Reason);
        Assert.Empty(refusing._deployments.Cursors.Of("p"));
    }

    [Fact]
    public async Task A_Value_Out_Of_The_Rule_Is_Not_Kept()
    {
        await DeployAsync();

        var run = await RunToEndAsync(RunOutcome.Succeeded, "1'; drop table t; --");

        Assert.Equal(RunState.Succeeded, run.State);
        Assert.False(Assert.Single(run.Cursors!).Kept);
        Assert.Empty(_deployments.Cursors.Of("p"));
    }

    [Fact]
    public async Task A_Person_Sets_A_Value_Before_Any_Run_And_The_First_Run_Starts_From_It()
    {
        await DeployAsync();

        await _deployments.SetCursorAsync("p", "snk", CursorKeeper.NoKey, "integer", "100", "ann@x.test");
        var run = await RunToEndAsync(RunOutcome.Succeeded, "120");

        Assert.Equal("100", StartedFrom(run.RunId)!.Value);
        var kept = Assert.Single(_deployments.Cursors.Of("p"));
        Assert.Equal(("120", "id"), (kept.Value, kept.Column));
        Assert.NotNull(kept.Basis);
    }
}
