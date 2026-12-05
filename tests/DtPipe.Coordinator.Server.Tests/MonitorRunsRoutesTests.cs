using System.Net;
using System.Net.Http.Json;
using System.Reflection;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Jobs;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// What <c>/health/runs</c> answers a monitor: the runs waiting, in flight and over in one list, a run by its id, and in each only the
/// fields <see cref="MonitorRun"/> names. Who may read it is <see cref="TrustedIdpTests"/>'.
/// </summary>
public sealed class MonitorRunsRoutesTests : IDisposable
{
    private readonly CoordinatorHost _host;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly DateTimeOffset T0 = DateTimeOffset.Parse("2026-01-01T00:00:00+00:00");

    public MonitorRunsRoutesTests() => _host = new CoordinatorHost(settings: new Dictionary<string, string> { ["Health:RunsKeptPerPipeline"] = "1000" });

    public void Dispose() => _host.Dispose();

    private HttpClient Monitor()
    {
        _host.Services.GetRequiredService<RightsStore>().AddIdentity(new Identity("watch", "", "", [], Kind: IdentityKinds.Monitor));
        return _host.Bearer(CoordinatorHost.Service("watch"));
    }

    private RunJournal Journal => _host.Services.GetRequiredService<RunJournal>();

    /// <summary>Puts a run in the ledger as the queue holds it, waiting or sent: the route reads the ledger, which no request fills in a test.</summary>
    private void InFlight(RunView run)
    {
        var manager = _host.Services.GetRequiredService<DeploymentManager>();
        var queue = typeof(DeploymentManager).GetField("_runs", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(manager)!;
        var ledger = (DeploymentLedger)queue.GetType().GetField("_ledger", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(queue)!;
        lock (ledger.Lock) (run.State == RunState.Queued ? ledger.Queued : ledger.Sent).Add(new Ticket(run));
    }

    private static RunView Run(string id, RunState state, string pipeline = "p", int minute = 0, RunResult? result = null) => new(
        id, "plan-1", state, T0.AddMinutes(minute).AddSeconds(1), state is RunState.Queued or RunState.Running ? null : T0.AddMinutes(minute).AddSeconds(9),
        result, "Outcome", null, pipeline, T0.AddMinutes(minute));

    private static readonly string[] Fields = [
        "runId", "pipelineId", "planId", "state", "description", "queuedAt", "startedAt", "finishedAt", "reason", "refusal", "sinkMayBePartial",
        "edgeCounts", "reports", "plan"];

    [Fact]
    public async Task A_Monitor_Reads_The_Runs_Waiting_In_Flight_And_Over_Newest_First_And_Only_The_Fields_The_Projection_Names()
    {
        var secretPlan = new RunPlan(
            "p@abc", "r", [new RunPlanFragment("p@a", "a", "v1", new Dictionary<string, string> { ["zone"] = "param-marker" })],
            [new RunPlanBinding("src", "a", "brick", "bv1", "strict", "exact")]);
        var failed = new RunResult(
            RunOutcome.Failed, "p@a", ["consequence-marker"],
            new Dictionary<string, FragmentExitReport>
            {
                ["p@a"] = new("p@a", 1, FaultOrigin.Local, "child dtpipe exited 1\nsecond line", new Dictionary<string, long> { ["out"] = 7 },
                    new Dictionary<string, CursorReport> { ["out"] = new("id", "int", "cursor-marker") },
                    new Dictionary<string, string> { ["out"] = "sealed" }, new Dictionary<string, string> { ["out"] = "Other" }),
                ["p@b"] = new("p@b", 0, null, null, new Dictionary<string, long> { ["in"] = 5 }),
            },
            [new EdgeCount("p@a", "out", "p@b", "in", 7, 5, "sealed", null)],
            Replicas: new Dictionary<string, RunReplica> { ["p@a"] = new("abcd", "origin-marker.example") }, CauseKind: CauseKinds.Fragment);
        Journal.Record(Run("run-1", RunState.Failed, result: failed) with
        {
            Plan = secretPlan,
            LaunchedBy = "launcher-marker",
            IdempotencyKey = "key-marker",
            SinkMayBePartial = true,
            Parameters = new Dictionary<string, string> { ["zone"] = "value-marker" },
            Cursors = [new CursorOutcome("out", true, "cursor-marker", null)],
        });
        InFlight(Run("run-2", RunState.Running, minute: 1) with { Plan = secretPlan, LaunchedBy = "launcher-marker" });
        InFlight(Run("run-3", RunState.Queued, minute: 2) with { LaunchedBy = "launcher-marker" });
        var monitor = Monitor();

        using var response = await monitor.GetAsync("/health/runs", Ct);
        var text = await response.Content.ReadAsStringAsync(Ct);
        var list = JsonDocument.Parse(text).RootElement.EnumerateArray().ToList();
        var one = await monitor.GetFromJsonAsync<JsonElement>("/health/runs/run-1", Ct);

        Assert.Equal(("no-store", "3"), (response.Headers.CacheControl!.ToString(), response.Headers.GetValues("X-Total-Count").Single()));
        Assert.Equal(["run-3", "run-2", "run-1"], list.Select(r => r.GetProperty("runId").GetString()));
        foreach (var marker in new[] { "launcher-marker", "key-marker", "value-marker", "param-marker", "cursor-marker", "origin-marker", "consequence-marker" })
            Assert.DoesNotContain(marker, text);
        Assert.All(list.Append(one), r => Assert.Equal(Fields.Order(), r.EnumerateObject().Select(p => p.Name).Order()));

        var (queued, running, over) = (list[0], list[1], list[2]);
        Assert.Equal(("queued", JsonValueKind.Null, JsonValueKind.Null, JsonValueKind.Null), (
            queued.GetProperty("state").GetString(), queued.GetProperty("startedAt").ValueKind, queued.GetProperty("plan").ValueKind, queued.GetProperty("reports").ValueKind));
        Assert.Equal(("running", JsonValueKind.Null, JsonValueKind.Null, "p@abc"), (
            running.GetProperty("state").GetString(), running.GetProperty("reports").ValueKind, running.GetProperty("edgeCounts").ValueKind,
            running.GetProperty("plan").GetProperty("planId").GetString()));
        Assert.Equal(over.GetRawText(), one.GetRawText());
        Assert.Equal(("failed", "child dtpipe exited 1", true), (over.GetProperty("state").GetString(), over.GetProperty("reason").GetString(), over.GetProperty("sinkMayBePartial").GetBoolean()));
        var plan = over.GetProperty("plan");
        Assert.Equal(("r", "p@a", "v1"), (plan.GetProperty("runner").GetString(), plan.GetProperty("fragments")[0].GetProperty("name").GetString(), plan.GetProperty("fragments")[0].GetProperty("version").GetString()));
        Assert.Equal(("src", "bv1", "strict", "exact"), (
            plan.GetProperty("bindings")[0].GetProperty("alias").GetString(), plan.GetProperty("bindings")[0].GetProperty("brickVersion").GetString(),
            plan.GetProperty("bindings")[0].GetProperty("mode").GetString(), plan.GetProperty("bindings")[0].GetProperty("verdict").GetString()));
        var edge = over.GetProperty("edgeCounts")[0];
        Assert.Equal((7L, 5L, "sealed", JsonValueKind.Null), (
            edge.GetProperty("sent").GetInt64(), edge.GetProperty("received").GetInt64(), edge.GetProperty("producerProtection").GetString(), edge.GetProperty("consumerProtection").ValueKind));
        var reports = over.GetProperty("reports").EnumerateArray().ToDictionary(r => r.GetProperty("fragment").GetString()!);
        Assert.Equal((1, "local", 7L), (
            reports["p@a"].GetProperty("exitCode").GetInt32(), reports["p@a"].GetProperty("origin").GetString(), reports["p@a"].GetProperty("rowCounts").GetProperty("out").GetInt64()));
        Assert.Equal((0, JsonValueKind.Null), (reports["p@b"].GetProperty("exitCode").GetInt32(), reports["p@b"].GetProperty("origin").ValueKind));
    }

    [Fact]
    public async Task The_Filters_Choose_The_Runs_And_The_Total_Counts_Every_One_That_Answers_Them_Before_The_Page_Cuts_Them()
    {
        for (var i = 1; i <= 4; i++) Journal.Record(Run($"run-{i}", i % 2 == 0 ? RunState.Failed : RunState.Succeeded, "p", minute: i));
        Journal.Record(Run("run-5", RunState.Succeeded, "q", minute: 5));
        InFlight(Run("run-6", RunState.Queued, "p", minute: 6));
        var monitor = Monitor();

        async Task<(string Ids, string Total)> ReadAsync(string query)
        {
            using var response = await monitor.GetAsync("/health/runs" + query, Ct);
            var runs = (await response.Content.ReadFromJsonAsync<JsonElement>(Ct)).EnumerateArray();
            return (string.Join(",", runs.Select(r => r.GetProperty("runId").GetString())), response.Headers.GetValues("X-Total-Count").Single());
        }

        Assert.Equal(("run-6,run-4", "5"), await ReadAsync("?pipeline=p&limit=2"));
        Assert.Equal(("run-3,run-1", "2"), await ReadAsync("?pipeline=p&state=succeeded"));
        Assert.Equal(("run-6", "1"), await ReadAsync("?state=Queued"));
        Assert.Equal(("", "0"), await ReadAsync("?pipeline=none"));
    }

    [Fact]
    public async Task A_Page_Is_Fifty_Runs_By_Default_And_A_Hundred_At_Most()
    {
        for (var i = 1; i <= 120; i++) Journal.Record(Run($"run-{i}", RunState.Succeeded, minute: i));
        var monitor = Monitor();

        foreach (var (query, count) in new[] { ("", 50), ("?limit=1000", 100), ("?limit=100", 100), ("?limit=0", 1) })
        {
            using var response = await monitor.GetAsync("/health/runs" + query, Ct);
            Assert.Equal((count, "120"), ((await response.Content.ReadFromJsonAsync<JsonElement>(Ct)).GetArrayLength(), response.Headers.GetValues("X-Total-Count").Single()));
        }
    }

    [Fact]
    public async Task An_Unknown_State_Is_Refused_In_The_Words_Of_The_Journal_Route_And_An_Unknown_Run_Is_No_Run_The_Coordinator_Keeps()
    {
        var monitor = Monitor();
        var reader = _host.Bearer(CoordinatorHost.Person(CoordinatorHost.Reader));

        using var refused = await monitor.GetAsync("/health/runs?state=paused", Ct);
        using var journal = await reader.GetAsync("/api/runs?state=paused", Ct);
        using var unknown = await monitor.GetAsync("/health/runs/run-99", Ct);

        Assert.Equal((HttpStatusCode.BadRequest, HttpStatusCode.BadRequest), (refused.StatusCode, journal.StatusCode));
        Assert.Equal(await journal.Content.ReadAsStringAsync(Ct), await refused.Content.ReadAsStringAsync(Ct));
        Assert.Equal(HttpStatusCode.NotFound, unknown.StatusCode);
        Assert.Contains("'run-99' is no run the coordinator keeps.", await unknown.Content.ReadAsStringAsync(Ct));
    }

    [Fact]
    public async Task A_Refusal_Is_Read_Whole_And_May_Name_A_Parameter_Value_That_No_Other_Field_Shows()
    {
        // The sentence the cursor's judgment writes for a run given other values than the cursor was kept with.
        var was = new Dictionary<string, string> { ["zone"] = "kept-marker" };
        var now = new Dictionary<string, string> { ["zone"] = "given-marker" };
        var refusal = $"The run of 'p' is refused: The source brick 'orders' is given other parameter values than when the cursor of 'out' was kept "
            + $"({ParameterSets.Show(was)} → {ParameterSets.Show(now)}): reset the cursor or set a value.";
        Journal.Record(Run("run-1", RunState.Refused) with { Refusal = refusal, Parameters = now });

        var read = await Monitor().GetFromJsonAsync<JsonElement>("/health/runs/run-1", Ct);

        Assert.Equal(refusal, read.GetProperty("refusal").GetString());
        Assert.Contains("given-marker", read.GetProperty("reason").GetString());
        Assert.Equal(Fields.Order(), read.EnumerateObject().Select(p => p.Name).Order());
        Assert.False(read.TryGetProperty("parameters", out _));
        Assert.Equal(["reason", "refusal"], read.EnumerateObject().Where(p => p.Value.ToString().Contains("given-marker")).Select(p => p.Name).Order());
    }

    [Fact]
    public async Task A_First_Fault_Is_Cut_To_A_Thousand_Characters_For_The_Monitor_And_Kept_Whole_In_The_Journal()
    {
        var fault = new string('x', 1500);
        var report = new FragmentExitReport("p@a", 1, FaultOrigin.Local, fault, new Dictionary<string, long>());
        Journal.Record(Run("run-1", RunState.Failed, result: new RunResult(RunOutcome.Failed, "p@a", [], new Dictionary<string, FragmentExitReport> { ["p@a"] = report }, [])));

        var read = await Monitor().GetFromJsonAsync<JsonElement>("/health/runs/run-1", Ct);
        var kept = await _host.Bearer(CoordinatorHost.Person(CoordinatorHost.Reader)).GetFromJsonAsync<JsonElement>("/api/runs/run-1", Ct);

        Assert.Equal(1000, read.GetProperty("reports")[0].GetProperty("firstFault").GetString()!.Length);
        Assert.Equal(1500, kept.GetProperty("result").GetProperty("reports").GetProperty("p@a").GetProperty("firstFault").GetString()!.Length);
    }
}
