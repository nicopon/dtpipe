using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Jobs.Coordinator;
using TransportR.Hub;
using Xunit;
using DtPipe.Tests.Shared;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// A pipeline's bindings hold the mode and the pin of each branch that references a brick, never the runner: the reference names the
/// node and the brick. They hold while every such branch names a node that exists and offers the brick; otherwise the pipeline
/// lists why, and a node that is only offline does not block.
/// </summary>
public sealed class BindingTests : IDisposable
{
    private const string Source = """{"input":"sqlite:a","limit":10}""";
    private static readonly string Job = JobOn("node-a");

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "binding-" + Guid.NewGuid().ToString("N"));
    private readonly ReplicaRegistry _registry = new(new ReplicaRegistryOptions { DisconnectGracePeriod = TimeSpan.FromHours(1) });
    private readonly NodeInventory _inventory;
    private readonly AutoPlacer _placer;
    private readonly RightsStore _rights;

    public BindingTests()
    {
        _inventory = new NodeInventory(_registry);
        Directory.CreateDirectory(_dir);
        var seed = Path.Combine(_dir, "rights.json");
        File.WriteAllText(seed, """
            { "identities": [
              { "clientId": "node-a", "name": "node-a", "description": "", "groups": ["crm"] },
              { "clientId": "node-b", "name": "node-b", "description": "", "groups": ["crm"] },
              { "clientId": "runner-1", "name": "runner-1", "description": "", "groups": ["crm"] },
              { "clientId": "node-c", "name": "node-c", "description": "", "groups": ["crm"] },
              { "clientId": "shop", "name": "shop", "description": "", "groups": ["crm"] },
              { "clientId": "node-off", "name": "node-off", "description": "", "groups": ["crm"], "enabled": false },
              { "clientId": "watch", "description": "", "kind": "monitor" } ], "matrix": {} }
            """);
        _rights = MemoryRightsStore.Rights(new CoordinatorServerOptions
        {
            StateDir = Path.Combine(_dir, "state"), Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret", RightsSeed = seed,
        });
        _placer = new AutoPlacer(new BrickCatalog(_inventory), _inventory, null!, _rights);
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true);
    }

    private void Announce(string name, params BrickInfo[] bricks)
    {
        var announcement = new NodeAnnouncement(name, "", [], NodeRole.Data, bricks, InstanceId: Guid.NewGuid());
        _registry.Announce("c-" + name, name, announcement, ["crm"], () => { });
        _inventory.Announced(name, name, announcement, ["crm"]);
    }

    private static string JobOn(string node, string brick = "customers") =>
        $"# P\ncustomers:\n  input: brick:{node}/{brick}\nsink:\n  from: customers\n  output: csv:out.csv\n";

    private static BrickInfo SourceBrick() => TestBricks.Announced("customers", BrickKind.Source, Source);

    private static readonly string Version = SourceBrick().Version;

    /// <summary>The binding of the referenced alias: a reference names its node and its brick, so it holds the mode and the pin alone.</summary>
    private static Dictionary<string, Binding> Held(string? mode = null, BindingPin? pin = null) => new() { ["customers"] = new Binding("", null, mode, pin ?? new BindingPin(Version, mode is "contract" or "compatible" ? "{}" : null)) };

    private IReadOnlyList<BindingProblem> Check(string job, Dictionary<string, Binding>? bindings = null) => _placer.Check(job, bindings ?? Held());

    [Fact]
    public void A_Brick_Referenced_On_A_Node_That_Offers_It_Has_No_Problem()
    {
        Announce("node-a", SourceBrick());

        Assert.Empty(Check(Job));
    }

    [Fact]
    public void A_Reference_Names_Its_Node_Among_Those_That_Offer_The_Same_Brick()
    {
        Announce("node-a", SourceBrick());
        Announce("node-b", SourceBrick());

        Assert.Empty(Check(JobOn("node-b")));
        Assert.Equal("node-b/customers", _placer.BrickAliases(JobOn("node-b"))["customers"]);
        Assert.Equal("node-a/customers", _placer.BrickAliases(JobOn("node-a"))["customers"]);
    }

    [Fact]
    public void A_Node_With_No_Identity_Is_Unknown()
    {
        Announce("node-a", SourceBrick());

        var problem = Assert.Single(Check(JobOn("node-gone")));

        Assert.Equal((BindingCauses.UnknownNode, true), (problem.Cause, problem.Blocking));
    }

    [Theory]
    [InlineData("strict")]
    [InlineData("tolerant")]
    public void A_Node_With_An_Identity_That_Has_Not_Announced_Is_Absent_Whatever_The_Mode(string mode)
    {
        var problem = Assert.Single(Check(JobOn("node-c"), Held(mode)));

        Assert.Equal((BindingCauses.Offline, false), (problem.Cause, problem.Blocking));
    }

    [Theory]
    [InlineData("node-off")]
    [InlineData("watch")]
    public void A_Disabled_Identity_And_A_Monitors_Name_Are_No_Node(string name)
    {
        Announce("node-a", SourceBrick());

        var problem = Assert.Single(Check(JobOn(name)));

        Assert.Equal((BindingCauses.UnknownNode, true), (problem.Cause, problem.Blocking));
    }

    [Fact]
    public void A_Node_That_Does_Not_Offer_The_Brick_Is_Refused_By_Name()
    {
        Announce("node-a", SourceBrick());
        Announce("node-b");

        var problem = Assert.Single(Check(JobOn("node-b")));

        Assert.Equal((BindingCauses.NotOffered, true), (problem.Cause, problem.Blocking));
        Assert.Contains("node-b", problem.Message);
    }

    /// <summary>
    /// A node that reads and writes one thing offers a brick for each side, and none under the bare name: every refusal of that name says
    /// which brick was meant, of the side the job asks for. Another name is refused alone.
    /// </summary>
    [Theory]
    [InlineData("orders", false, " (did you mean 'orders-read'?)")]
    [InlineData("orders", true, " (did you mean 'orders-write'?)")]
    [InlineData("Orders-write", false, " (did you mean 'orders-read'?)")]
    [InlineData("order", false, "")]
    public async Task A_Brick_Its_Node_Does_Not_Offer_Is_Refused_With_The_One_Meant(string asked, bool written, string meant)
    {
        Announce("node-a", TestBricks.Announced("orders-read", BrickKind.Source, Source), TestBricks.Announced("orders-write", BrickKind.Sink, """{"output":"sqlite:a"}"""));
        Announce("node-b", TestBricks.Announced("order-read", BrickKind.Source, Source));
        var job = written
            ? $"rows:\n  input: brick:node-b/order-read\ncustomers:\n  from: rows\n  output: brick:node-a/{asked}\n"
            : $"customers:\n  input: brick:node-a/{asked}\n";
        var catalog = new BrickCatalog(_inventory);

        var check = await new DesignValidator(catalog, null!).ValidateAsync(job, Held(), TestContext.Current.CancellationToken);
        Assert.Equal($"'customers' references node-a/{asked}, which no node offers as a {(written ? "sink" : "source")}{meant}.", check.Report);

        var problem = Assert.Single(Check(job), p => p.Alias == "customers");
        Assert.Equal((BindingCauses.NotOffered, $"'customers' references brick '{asked}' on node-a, which that node does not offer{meant}."), (problem.Cause, problem.Message));
    }

    /// <summary>A brick its owner split in two after a pipeline was armed on it: a launch knows neither side from the other, so it names both.</summary>
    [Fact]
    public async Task A_Launch_On_A_Brick_That_Was_Split_Names_Its_Two_Sides()
    {
        Announce("node-a", TestBricks.Announced("orders-read", BrickKind.Source, Source), TestBricks.Announced("orders-write", BrickKind.Sink, """{"output":"sqlite:a"}"""));
        var verifier = new BindingVerifier(new BrickCatalog(_inventory), null!, new EventBus(), new CoordinatorServerOptions
        {
            StateDir = Path.Combine(_dir, "verifier"), Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret",
        });

        var verdict = await verifier.VerdictAsync(new Binding("node-a", "orders", "compatible", new BindingPin(Version, "{}")), TestContext.Current.CancellationToken);

        Assert.Equal(
            (BindingVerdicts.Unread, "node-a offers no brick 'orders' (did you mean 'orders-read' or 'orders-write'?)."), (verdict.Verdict, verdict.Report));
    }

    [Fact]
    public void A_Node_With_No_Connected_Replica_Is_Offline_And_Does_Not_Block()
    {
        Announce("node-a", SourceBrick());
        _registry.Disconnected("c-node-a");

        var problem = Assert.Single(Check(Job));

        Assert.Equal((BindingCauses.Offline, false), (problem.Cause, problem.Blocking));
    }

    [Fact]
    public void The_Runner_Is_Never_Named_And_A_Branch_The_Job_Lacks_Is_Refused()
    {
        Announce("node-a", SourceBrick());
        var runner = new NodeAnnouncement("runner-1", "", [], NodeRole.Runner, [], InstanceId: Guid.NewGuid());
        _registry.Announce("c-runner-1", "runner-1", runner, ["crm"], () => { });
        _inventory.Announced("runner-1", "runner-1", runner, ["crm"]);
        var bindings = Held();
        bindings["sink"] = new Binding("runner-1", "sink");
        bindings["ghost"] = new Binding("node-a", "ghost");

        var problems = Check(Job, bindings);

        Assert.Equal(
            [("sink", BindingCauses.NotABrick), ("ghost", BindingCauses.NoBranch)],
            problems.Select(p => (p.Alias, p.Cause)));
        Assert.All(problems, p => Assert.True(p.Blocking));
    }

    private PlanBuilder Planner() => new(_inventory, new BrickCatalog(_inventory),
        new PlanRegistry(new DefaultFlowControlService(new FlowControlOptions())), _rights);

    [Fact]
    public async Task A_Bound_Branch_That_References_No_Brick_Is_Never_Sent_To_The_Runner()
    {
        Announce("node-a", SourceBrick());
        var announcement = new NodeAnnouncement("runner-1", "", [], NodeRole.Runner, [], InstanceId: Guid.NewGuid());
        _registry.Announce("c-runner-1", "runner-1", announcement, ["crm"], () => { });
        _inventory.Announced("runner-1", "runner-1", announcement, ["crm"]);
        var placer = new AutoPlacer(new BrickCatalog(_inventory), _inventory, Planner(), _rights);
        var text = "# P\ncustomers:\n  input: sqlite:b\nsink:\n  from: customers\n  output: csv:out.csv\n";

        var plan = placer.Plan("p", text, new Dictionary<string, Binding> { ["customers"] = new Binding("node-a", "customers") },
            _inventory.Snapshot().Single(n => n.Name == "runner-1"));

        Assert.DoesNotContain(plan.Units, u => u.Id == "customers" && u.Node == "runner-1");
        Assert.False(plan.Deployable);
        var error = Assert.Single(plan.Errors, e => e.Contains("is bound to"));
        Assert.Contains("node-a", error);
        Assert.Contains("brick 'customers'", error);
    }

    [Fact]
    public async Task The_Example_Of_The_Trial_Library_Holds_On_A_Node_That_Declares_The_Bricks_Of_The_First_Pipeline_Guide()
    {
        var seeds = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../../../deploy/trial/library"));
        var library = new PipelineLibrary(new CoordinatorServerOptions
        {
            StateDir = _dir, LibrarySeed = seeds, Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret",
        });
        var example = (await library.GetAsync("shop-orders-by-country", Ct))!;
        Announce("shop", TestBricks.Announced("orders", BrickKind.Source, Source), TestBricks.Announced("report", BrickKind.Sink, """{"output":"csv:report.csv"}"""));

        // Arming pins the brick versions; until then the only thing left to say is that nothing has pinned them.
        var problems = _placer.Check(example.Yaml, example.Bindings);
        Assert.Equal(["orders", "write"], problems.Select(p => p.Alias).Order());
        Assert.All(problems, p => Assert.Equal(BindingCauses.Unchecked, p.Cause));
    }

    private PipelineLibrary Library(Func<string, IReadOnlyDictionary<string, Binding>, IReadOnlyList<BindingProblem>>? problems = null) =>
        new(new CoordinatorServerOptions
        {
            StateDir = _dir, Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret",
        }, problems);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void A_Mode_That_Is_None_Of_The_Four_Is_Refused_By_Name()
    {
        Announce("node-a", SourceBrick());

        var problem = Assert.Single(Check(Job, Held("loose")));

        Assert.Equal((BindingCauses.UnsupportedMode, true), (problem.Cause, problem.Blocking));
        Assert.Contains("loose", problem.Message);
        Assert.Contains("tolerant", problem.Message);
    }

    [Theory]
    [InlineData("contract")]
    [InlineData("compatible")]
    [InlineData("tolerant")]
    public void A_Binding_In_A_Mode_Other_Than_Strict_Is_Unchecked_Until_A_Check_Pins_It(string mode)
    {
        Announce("node-a", SourceBrick());

        var unpinned = Assert.Single(Check(Job, new() { ["customers"] = new Binding("", null, mode) }));
        var pinned = Check(Job, new() { ["customers"] = new Binding("", null, mode, new BindingPin("v", "{}")) });

        Assert.Equal((BindingCauses.Unchecked, true), (unpinned.Cause, unpinned.Blocking));
        Assert.Empty(pinned);
    }

    [Fact]
    public void A_Pin_Without_A_Contract_Blocks_In_No_Mode()
    {
        Announce("node-a", SourceBrick());

        foreach (var mode in BindingModes.All)
            Assert.Empty(Check(Job, new() { ["customers"] = new Binding("", null, mode, new BindingPin(Version)) }));
    }

    [Fact]
    public void A_Binding_In_Another_Mode_Names_The_Node_Or_The_Brick_That_Is_Missing()
    {
        Announce("node-a", SourceBrick());
        var tolerant = new Dictionary<string, Binding> { ["customers"] = new Binding("", null, "tolerant", new BindingPin("v")) };

        Assert.Equal(BindingCauses.UnknownNode, Assert.Single(Check(JobOn("node-z"), tolerant)).Cause);
        Assert.Equal(BindingCauses.NotOffered, Assert.Single(Check(JobOn("node-a", "gone"), tolerant)).Cause);
    }

    [Fact]
    public async Task A_Binding_Is_Kept_Beside_The_Job_As_Its_Mode_And_Pin_And_Read_Back_With_Its_Node_And_Brick()
    {
        Announce("node-a", SourceBrick());
        var library = Library();
        await library.SaveAsync("p", Job, "create", Ct);

        await library.SaveBindingsAsync("p", new Dictionary<string, Binding> { ["customers"] = new Binding("", null, "tolerant", new BindingPin("v")) }, "bind", Ct);

        var document = (await library.GetAsync("p", Ct))!;
        Assert.Equal(new Binding("node-a", "customers", "tolerant", new BindingPin("v")), document.Bindings["customers"]);
        Assert.Equal(Job, document.Yaml);
        var written = await File.ReadAllTextAsync(Path.Combine(_dir, "library", "pipelines", "p", "bindings.json"), Ct);
        Assert.Contains("\"mode\": \"tolerant\"", written);
        Assert.DoesNotContain("node-a", written);
        Assert.DoesNotContain("\"brick\"", written);
    }

    [Fact]
    public async Task Bindings_Saved_After_The_Job_Do_Not_Change_The_Version_Of_The_Job()
    {
        var library = Library();
        await library.SaveAsync("p", Job, "create", Ct);
        await library.SaveBindingsAsync("p", Held("tolerant", new BindingPin("v1")), "bind", Ct);
        var jobCommit = (await library.GetAsync("p", Ct))!.Commit;

        await library.SaveBindingsAsync("p", Held("tolerant", new BindingPin("v2")), "move", Ct);

        var document = (await library.GetAsync("p", Ct))!;
        Assert.Equal("v2", document.Bindings["customers"].Pin!.Version);
        Assert.Equal(jobCommit, document.Commit);
    }

    [Fact]
    public async Task A_Job_Is_Read_At_A_Commit_Whatever_Was_Saved_Since()
    {
        var library = Library();
        await library.SaveAsync("p", Job, "create", Ct);
        var first = (await library.GetAsync("p", Ct))!.Commit!;
        await library.SaveAsync("p", Job + "# edited\n", "edit", Ct);

        Assert.Equal(Job, await library.JobAtAsync("p", first, Ct));
        Assert.Null(await library.JobAtAsync("p", "0000000", Ct));
        Assert.Null(await library.JobAtAsync("p", "not a commit", Ct));
    }

    [Fact]
    public async Task The_Problems_Of_The_Bindings_Are_Listed_With_The_Pipeline_And_The_Document()
    {
        var library = Library((_, bindings) => bindings.Select(b => new BindingProblem(b.Key, BindingCauses.UnknownNode, "gone", true)).ToList());
        await library.SaveAsync("p", Job, "create", Ct);
        await library.SaveBindingsAsync("p", Held("tolerant", new BindingPin("v")), "bind", Ct);

        var listed = Assert.Single(await library.ListAsync(Ct));

        Assert.Equal("customers", Assert.Single(listed.BindingProblems).Alias);
        Assert.Single((await library.GetAsync("p", Ct))!.BindingProblems);
    }

    [Fact]
    public async Task A_Seed_Brings_Its_Bindings()
    {
        var seeds = Path.Combine(_dir, "seed");
        Directory.CreateDirectory(seeds);
        await File.WriteAllTextAsync(Path.Combine(seeds, "p.yaml"), Job, Ct);
        await File.WriteAllTextAsync(Path.Combine(seeds, "p.bindings.json"), """{ "customers": { "mode": "tolerant", "pin": { "version": "v" } } }""", Ct);
        var library = new PipelineLibrary(new CoordinatorServerOptions
        {
            StateDir = _dir, LibrarySeed = seeds, Authority = "http://idp", Audience = "test", UiClientId = "ui", UiClientSecret = "secret",
        });

        Assert.Equal(new Binding("node-a", "customers", "tolerant", new BindingPin("v")), (await library.GetAsync("p", Ct))!.Bindings["customers"]);
    }

    [Fact]
    public async Task A_Save_Sets_The_Bindings_It_Names_And_Keeps_The_Others_In_One_Commit()
    {
        var library = Library();
        await library.SaveAsync("p", Job, "create", Ct,
            bindings: new Dictionary<string, Binding> { ["customers"] = new Binding("", null, "contract", new BindingPin("v", "{}")), ["sink"] = new Binding("node-z", "sink") });
        var before = (await library.HistoryAsync("p", Ct)).Count;

        await library.SaveAsync("p", Job + "# edited\n", "edit", Ct, bindings: Held("tolerant", new BindingPin("w")));

        var bindings = (await library.GetAsync("p", Ct))!.Bindings;
        Assert.Equal(("tolerant", "node-z"), (bindings["customers"].Mode, bindings["sink"].Node));
        Assert.Equal(before + 1, (await library.HistoryAsync("p", Ct)).Count);
    }

    [Fact]
    public async Task A_Save_Drops_The_Bindings_Of_The_Branches_The_Job_No_Longer_Has()
    {
        var library = Library();
        await library.SaveAsync("p", Job, "create", Ct,
            bindings: new Dictionary<string, Binding>
            {
                ["customers"] = new Binding("", null, "tolerant", BindingPin.Of("v", ContractText)),
                ["sink"] = new Binding("node-z", "sink", Pin: BindingPin.Of("v", ContractText)),
            });
        var contracts = Path.Combine(_dir, "library", "pipelines", "p", "contracts");
        Assert.Equal(["customers.json", "sink.json"], Directory.GetFiles(contracts).Select(Path.GetFileName).Order());

        await library.SaveAsync("p", Job.Replace("sink:", "renamed:"), "rename", Ct);

        Assert.Equal(["customers.json"], Directory.GetFiles(contracts).Select(Path.GetFileName));

        var bindings = (await library.GetAsync("p", Ct))!.Bindings;
        Assert.Equal(["customers"], bindings.Keys);
        Assert.Equal("tolerant", bindings["customers"].Mode);
        Assert.DoesNotContain("sink", await File.ReadAllTextAsync(Path.Combine(_dir, "library", "pipelines", "p", "bindings.json"), Ct));
    }

    private const string ContractText = """{"version":1,"hash":"0123456789abcdef","schema":{"fields":[]}}""";

    [Fact]
    public async Task A_Pin_Whose_Contract_File_Is_Gone_Is_Read_As_One_Without_A_Contract_And_A_Save_Writes_It_Again()
    {
        var library = Library();
        var pinned = new Dictionary<string, Binding> { ["customers"] = new Binding("", null, "compatible", BindingPin.Of("v", ContractText)) };
        await library.SaveAsync("p", Job, "create", Ct, bindings: pinned);
        var file = Path.Combine(_dir, "library", "pipelines", "p", "contracts", "customers.json");
        File.Delete(file);

        Assert.Equal(new BindingPin("v", null, "0123456789abcdef"), (await library.GetAsync("p", Ct))!.Bindings["customers"].Pin);

        await library.SaveAsync("p", Job, "again", Ct, bindings: pinned);
        Assert.Equal(ContractText, await File.ReadAllTextAsync(file, Ct));
    }

    [Fact]
    public async Task A_New_Binding_Is_Born_Compatible_And_One_The_Library_Holds_Keeps_Its_Mode()
    {
        var library = Library();
        await library.SaveAsync("p", Job, "create", Ct);
        Assert.Equal("compatible", (await library.GetAsync("p", Ct))!.Bindings["customers"].Mode);

        // What a library may hold of a reference: no entry at all, which reads as strict.
        File.Delete(Path.Combine(_dir, "library", "pipelines", "p", "bindings.json"));
        await library.SaveAsync("p", Job + "other:\n  input: brick:node-a/customers\n", "edit", Ct, bindings: Held(null, new BindingPin("v")));

        var bindings = (await library.GetAsync("p", Ct))!.Bindings;
        Assert.Equal(("strict", "compatible"), (Bindings.ModeOf(bindings["customers"]), bindings["other"].Mode));
    }

    [Fact]
    public void The_Designers_Check_Takes_The_Brick_A_Reference_Names_And_No_Other()
    {
        Announce("node-a", SourceBrick());
        Announce("node-b", SourceBrick());
        var validator = new DesignValidator(new BrickCatalog(_inventory), null!);
        YamlDotNet.RepresentationModel.YamlMappingNode Branch(string text) => DtPipe.Jobs.JobYaml.ParseBranch(text);

        Assert.Equal("node-b/customers", validator.BrickOf("customers", Branch("""{"input":"brick:node-b/customers"}"""))!.Key);
        Assert.Equal("node-a/customers", validator.BrickOf("customers", Branch("""{"input":"brick:node-a/customers"}"""))!.Key);
        Assert.Null(validator.BrickOf("customers", Branch(Source)));
        Assert.Null(validator.BrickOf("customers", Branch("""{"input":"brick:node-a/customers","limit":10}""")));
    }
}
