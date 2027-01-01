using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Expressions;
using DtPipe.Cli.Mcp;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// The coordinator's bricks in the studio: a reference the coordinator recognises opens as its brick, a
/// brick card still saves as a reference once signed out, a job with bricks samples on this machine, a source
/// brick's rows coming from its node and a sink brick's target never reached, and a card reads its brick's rows when asked.
/// </summary>
public sealed class StudioBrickTests : IAsyncLifetime
{
    private const string Job = """
        src:
          input: brick:n1/orders
        out:
          from: src
          output: csv:o.csv
        """;

    private readonly string _dir = Directory.CreateTempSubdirectory("studio-bricks-").FullName;
    private readonly StudioFakes _fakes = new();
    private readonly ManualTime _time = new();
    private readonly HttpClient _browser = new(new HttpClientHandler { AllowAutoRedirect = false });
    private ServiceProvider _services = null!;
    private CoordinatorLink _link = null!;
    private StudioServer _studio = null!;
    private Func<string, int, StudioBindings, CancellationToken, Task<string>>? _sampler;

    public async ValueTask InitializeAsync()
    {
        await _fakes.StartAsync();
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        services.AddSingleton<IAnsiConsole>(AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(new StringWriter()), Ansi = AnsiSupport.No, Interactive = InteractionSupport.No,
        }));
        _services = services.BuildServiceProvider();
        var real = StudioEngines.Real(_services);
        _link = new CoordinatorLink(new Uri(_fakes.CoordinatorUrl), _time);
        _studio = await StudioServer.StartAsync(new StudioFolder(_dir), 0, new StudioTools(
            new SwitchableEngine(real, () => _sampler),
            new DesignService(IBrickLookup.None), [], [], new InMemorySecretsManager(), _link, lookup => new DesignService(lookup)),
            CancellationToken.None);
    }

    public async ValueTask DisposeAsync()
    {
        await _studio.DisposeAsync();
        _link.Dispose();
        await _fakes.DisposeAsync();
        await _services.DisposeAsync();
        _browser.Dispose();
        Directory.Delete(_dir, recursive: true);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<(HttpStatusCode Status, JsonElement Body)> CallAsync(HttpMethod method, string path, object? body = null)
    {
        using var request = new HttpRequestMessage(method, $"http://127.0.0.1:{_studio.Port}{path}");
        request.Headers.Add(StudioServer.TokenHeader, _studio.Token);
        if (body is not null) request.Content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json");
        using var response = await _browser.SendAsync(request, Ct);
        var text = await response.Content.ReadAsStringAsync(Ct);
        return (response.StatusCode, text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone());
    }

    private async Task SignInAsync()
    {
        var (_, login) = await CallAsync(HttpMethod.Post, "/api/coordinator/login", new { });
        using var authorize = await _browser.GetAsync(login.GetProperty("url").GetString(), Ct);
        using var callback = await _browser.GetAsync(authorize.Headers.Location, Ct);
        Assert.Equal(HttpStatusCode.OK, callback.StatusCode);
        var (status, bricks) = await CallAsync(HttpMethod.Get, "/api/bricks");
        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal(2, bricks.GetProperty("bricks").GetArrayLength());
    }

    private static string? BrickOf(JsonElement decomposed, string alias) => decomposed.GetProperty("model").GetProperty("steps").EnumerateArray()
        .First(s => s.GetProperty("alias").GetString() == alias).GetProperty("brick").GetString();

    private static string? KindOf(JsonElement decomposed, string alias) => decomposed.GetProperty("model").GetProperty("steps").EnumerateArray()
        .First(s => s.GetProperty("alias").GetString() == alias).GetProperty("kind").GetString();

    [Fact]
    public async Task A_reference_the_coordinator_recognises_opens_as_its_brick_and_as_a_raw_branch_otherwise()
    {
        var (_, signedOut) = await CallAsync(HttpMethod.Post, "/api/design/decompose", new { yaml = Job });
        Assert.Null(BrickOf(signedOut, "src"));
        Assert.Equal("branch", KindOf(signedOut, "src"));

        await SignInAsync();
        _fakes.Answers = new() { ["src"] = new Recognition(StudioFakes.SourceKey) };
        var (_, signedIn) = await CallAsync(HttpMethod.Post, "/api/design/decompose", new { yaml = Job });

        Assert.Equal(StudioFakes.SourceKey, BrickOf(signedIn, "src"));
        Assert.Contains("brick:n1/orders", _fakes.Recognized);
    }

    [Fact]
    public async Task A_branch_of_this_machine_never_leaves_it_for_the_recognition()
    {
        const string witness = "witness-password-9Zq";
        var job = Job + $"\nmine:\n  input: \"pg:Host=localhost;Username=me;Password={witness};Database=d\"\n  output: csv:m.csv\n"
            + "plain:\n  input: csv:local.csv\n  output: csv:p.csv\n";
        await SignInAsync();
        _fakes.Answers = new() { ["src"] = new Recognition(StudioFakes.SourceKey) };

        var (_, decomposed) = await CallAsync(HttpMethod.Post, "/api/design/decompose", new { yaml = job });

        Assert.DoesNotContain(witness, _fakes.Recognized);
        Assert.DoesNotContain("local.csv", _fakes.Recognized);
        Assert.Contains("brick:n1/orders", _fakes.Recognized);
        Assert.Equal(StudioFakes.SourceKey, BrickOf(decomposed, "src"));
        Assert.Null(BrickOf(decomposed, "mine"));
    }

    [Fact]
    public async Task A_job_with_no_reference_to_a_brick_asks_nothing()
    {
        await SignInAsync();
        _fakes.Recognized = null;

        await CallAsync(HttpMethod.Post, "/api/design/decompose", new { yaml = "plain:\n  input: csv:local.csv\n  output: csv:p.csv\n" });

        Assert.Null(_fakes.Recognized);
    }

    [Fact]
    public async Task A_job_with_a_brick_card_saves_once_its_person_is_signed_out()
    {
        await SignInAsync();
        _fakes.RefuseRefresh = true;
        _time.Now += TimeSpan.FromHours(1);
        var (_, bricks) = await CallAsync(HttpMethod.Get, "/api/bricks");
        Assert.Contains("sign in again", bricks.GetProperty("error").GetString());
        Assert.Equal(CoordinatorLink.SignedOut, _link.Status().State);

        var model = new
        {
            header = "Bricks",
            steps = new object[]
            {
                new { alias = "src", kind = StepKinds.Source, brick = StudioFakes.SourceKey },
                new { alias = "out", kind = StepKinds.Sink, brick = StudioFakes.SinkKey, from = new[] { "src" } },
            },
        };
        var (status, saved) = await CallAsync(HttpMethod.Put, "/api/job", new { path = "bricks.yaml", model });

        Assert.Equal(HttpStatusCode.OK, status);
        var written = File.ReadAllText(Path.Combine(_dir, "bricks.yaml"));
        Assert.Contains("input: brick:n1/orders", written);
        Assert.Contains("output: brick:n1/archive", written);
        Assert.Equal(written, saved.GetProperty("yaml").GetString());
    }

    private const string BrickJob = """
        src:
          input: brick:n1/orders
        out:
          from: src
          output: brick:n1/archive
        """;

    private static readonly object[] Bricks = [new { branch = "src", key = StudioFakes.SourceKey }, new { branch = "out", key = StudioFakes.SinkKey }];

    [Fact]
    public async Task A_source_brick_samples_the_rows_its_node_sends_and_a_sink_brick_writes_nothing()
    {
        await SignInAsync();

        var (status, report) = await CallAsync(HttpMethod.Post, "/api/sample", new { yaml = BrickJob, rows = 500, bricks = Bricks });

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.True(report.GetProperty("success").GetBoolean(), report.ToString());
        var src = report.GetProperty("branches").EnumerateArray().First(b => b.GetProperty("branch").GetString() == "src");
        Assert.Equal(3, src.GetProperty("stages")[0].GetProperty("rowsSeen").GetInt32());
        Assert.Equal(CoordinatorApi.MaxSampleRows, _fakes.SampleRows);
    }

    // A brick joined with a branch of this machine: the join needs both, the branch of this machine needs no brick.
    private const string BrickJoinedWithLocal = """
        src:
          input: brick:n1/orders
        gen:
          input: generate:3
        joined:
          from: src
          ref: [gen]
          provider-options:
            sql:
              query: "SELECT * FROM gen"
          output: csv:j.csv
        """;

    private static readonly object[] SourceBrick = [new { branch = "src", key = StudioFakes.SourceKey }];

    [Fact]
    public async Task A_brick_its_node_does_not_send_leaves_out_what_reads_it_and_the_rest_of_the_preview_runs()
    {
        await SignInAsync();
        _fakes.SampleStatus = 504;

        var (status, answer) = await CallAsync(HttpMethod.Post, "/api/debug", new { yaml = BrickJoinedWithLocal, rows = 5, path = "a.yaml", bricks = SourceBrick });

        Assert.Equal(HttpStatusCode.OK, status);
        var report = answer.GetProperty("report");
        Assert.True(report.GetProperty("success").GetBoolean(), report.ToString());
        // The branch that only fed the join still runs, and shows its rows.
        var gen = report.GetProperty("branches").EnumerateArray().Single(b => b.GetProperty("branch").GetString() == "gen");
        Assert.Equal(3, gen.GetProperty("stages")[0].GetProperty("rowsSeen").GetInt32());
        var leftOut = answer.GetProperty("leftOut").EnumerateArray().ToDictionary(l => l.GetProperty("branch").GetString()!, l => l.GetProperty("reason").GetString()!);
        Assert.Equal(["joined", "src"], leftOut.Keys.Order());
        Assert.Contains("did not answer within 40s", leftOut["src"]);
        Assert.Contains("'src'", leftOut["joined"]);

        // A sample has no cut to leave a branch out of: it fails, naming the brick.
        var (sampled, refusal) = await CallAsync(HttpMethod.Post, "/api/sample", new { yaml = BrickJoinedWithLocal, rows = 5, bricks = SourceBrick });
        Assert.Equal(HttpStatusCode.BadGateway, sampled);
        Assert.Contains("'src'", refusal.GetProperty("error").GetString());
    }

    [Fact]
    public async Task A_preview_that_stops_where_no_brick_is_read_asks_no_node()
    {
        await SignInAsync();

        var (status, answer) = await CallAsync(HttpMethod.Post, "/api/debug",
            new { yaml = BrickJoinedWithLocal, rows = 5, path = "a.yaml", bricks = SourceBrick, upTo = new { branch = "gen", at = "end" } });

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.True(answer.GetProperty("report").GetProperty("success").GetBoolean(), answer.ToString());
        Assert.Equal(0, _fakes.SampleCalls);
    }

    [Fact]
    public async Task A_bricks_parameter_is_listed_from_the_catalog_and_a_value_chosen_for_it_is_judged_and_sent_to_the_node_that_reads_the_brick()
    {
        _fakes.OrdersParameters = [new ParameterDeclaration("country", "enum", ["BE", "FR"], "FR")];
        await SignInAsync();
        var armed = "unset";
        var ran = 0;
        _sampler = (_, _, _, _) => { ran++; armed = ParameterOverride.Get("country"); return Task.FromResult("{}"); };
        async Task<(HttpStatusCode Status, JsonElement Body)> Variables() => await CallAsync(HttpMethod.Post, "/api/variables", new { yaml = BrickJob, path = "a.yaml", bricks = Bricks });
        async Task<(HttpStatusCode Status, JsonElement Body)> Sample() => await CallAsync(HttpMethod.Post, "/api/sample", new { yaml = BrickJob, rows = 3, path = "a.yaml", bricks = Bricks });
        async Task Choose(string value) => await CallAsync(HttpMethod.Put, "/api/launch", new { path = "a.yaml", overrides = new Dictionary<string, object> { ["param://country"] = new { value } } });

        // The job's text declares nothing and cites nothing: the line comes from what the catalog says of the brick.
        var (_, listed) = await Variables();
        var line = Assert.Single(listed.GetProperty("variables").EnumerateArray());
        Assert.Equal("param", line.GetProperty("kind").GetString());
        Assert.Equal("param://country", line.GetProperty("expression").GetString());
        Assert.Equal("FR", line.GetProperty("parameter").GetProperty("default").GetString());
        Assert.Equal(["BE", "FR"], line.GetProperty("parameter").GetProperty("values").EnumerateArray().Select(v => v.GetString()));
        Assert.Equal([StudioFakes.SourceKey], line.GetProperty("parameter").GetProperty("bricks").EnumerateArray().Select(v => v.GetString()));

        // A sample of a job with no choice asks the node for the defaults: no body.
        Assert.Equal(HttpStatusCode.OK, (await Sample()).Status);
        Assert.Equal("", _fakes.SampleBody);

        // A fitting value is no input of the job run here, which declares nothing to take it: it goes to the node that reads the brick.
        await Choose("BE");
        Assert.Equal(HttpStatusCode.OK, (await Sample()).Status);
        Assert.Null(armed);
        Assert.Equal(3, _fakes.SampleRows);
        Assert.Equal("""{"parameters":{"country":"BE"}}""", _fakes.SampleBody);

        // A value its type refuses stops the sample unread, naming the parameter.
        await Choose("CH");
        var (status, body) = await Sample();
        Assert.Equal(HttpStatusCode.UnprocessableEntity, status);
        Assert.Contains("'country'", body.GetProperty("error").GetString());
        Assert.Equal(2, ran);
    }

    [Fact]
    public async Task A_card_reads_its_brick_with_the_values_chosen_for_the_open_job_and_only_the_names_the_brick_declares()
    {
        _fakes.OrdersParameters = [new ParameterDeclaration("country", "enum", ["BE", "FR"], "FR")];
        await SignInAsync();
        async Task Choose(string name, string value) => await CallAsync(HttpMethod.Put, "/api/launch", new
        {
            path = "a.yaml",
            overrides = new Dictionary<string, object> { ["param://country"] = new { value = "BE" }, [$"param://{name}"] = new { value } },
        });

        // Nothing chosen, or no job named: the node reads the defaults.
        await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = StudioFakes.SourceKey, path = "a.yaml" });
        Assert.Equal("", _fakes.PreviewBody);

        await Choose("other", "x");
        await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = StudioFakes.SourceKey });
        Assert.Equal("", _fakes.PreviewBody);
        await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = StudioFakes.SourceKey, path = "a.yaml" });

        Assert.Equal("""{"parameters":{"country":"BE"}}""", _fakes.PreviewBody);
    }

    [Fact]
    public async Task A_bricks_sample_file_is_its_owners_only_and_gone_once_the_sample_ends()
    {
        await SignInAsync();
        string? file = null;
        UnixFileMode? mode = null;
        _sampler = (_, _, bindings, _) =>
        {
            file = bindings.Input!.Split('=', 2)[1];
            if (!OperatingSystem.IsWindows()) mode = File.GetUnixFileMode(file);
            Assert.Equal(StudioFakes.Arrow(3), File.ReadAllBytes(file));
            Assert.StartsWith("out=", bindings.Output);
            return Task.FromResult("{}");
        };

        var (status, _) = await CallAsync(HttpMethod.Post, "/api/sample", new { yaml = BrickJob, rows = 3, bricks = Bricks });

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.StartsWith(Path.Combine(_dir, ".dtpipe", "studio", "samples"), file);
        if (!OperatingSystem.IsWindows()) Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, mode);
        Assert.False(File.Exists(file));
        Assert.Empty(Directory.EnumerateFiles(Path.Combine(_dir, ".dtpipe", "studio", "samples")));
    }

    [Fact]
    public async Task A_brick_is_sampled_only_once_signed_in()
    {
        var (status, answer) = await CallAsync(HttpMethod.Post, "/api/sample", new { yaml = BrickJob, rows = 3, bricks = Bricks });
        Assert.Equal(HttpStatusCode.Conflict, status);
        Assert.Contains("sign in", answer.GetProperty("error").GetString());
    }

    [Fact]
    public async Task A_reference_no_card_binds_never_reaches_the_engine()
    {
        await SignInAsync();
        var engineRan = false;
        _sampler = (_, _, _, _) => { engineRan = true; return Task.FromResult("{}"); };

        var (status, answer) = await CallAsync(HttpMethod.Post, "/api/sample", new { yaml = BrickJob, rows = 3 });

        Assert.Equal(HttpStatusCode.Conflict, status);
        Assert.Contains("'src' (n1/orders)", answer.GetProperty("error").GetString());
        Assert.Contains("'out' (n1/archive)", answer.GetProperty("error").GetString());
        Assert.False(engineRan);
    }

    [Fact]
    public async Task A_card_reads_its_bricks_rows_when_asked_and_only_when_signed_in()
    {
        var (refused, _) = await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = StudioFakes.SourceKey });
        Assert.Equal(HttpStatusCode.Conflict, refused);

        await SignInAsync();
        Assert.Equal(0, _fakes.PreviewCalls);
        var (unknown, _) = await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = "n1/nothing" });
        Assert.Equal(HttpStatusCode.Conflict, unknown);

        var (status, preview) = await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = StudioFakes.SourceKey });

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("id\n1\n", preview.GetProperty("csv").GetString());
        Assert.Equal("id", preview.GetProperty("columns")[0].GetProperty("name").GetString());
        Assert.Equal(1, _fakes.PreviewCalls);
    }

    /// <summary>Records the YAML of every branch the model asks about.</summary>
    private sealed class Spy : IBrickLookup
    {
        public readonly List<string> Asked = [];
        public DesignBrick? Find(string key) => null;
        public YamlMappingNode BranchOf(DesignBrick brick) => throw new InvalidOperationException();
        public DesignBrick? Match(YamlMappingNode branch) { Asked.Add(JobYaml.Serialize(branch)); return null; }
    }

    [Fact]
    public void Recognition_is_asked_of_each_top_level_branch_as_written()
    {
        // The studio finds the coordinator's answers again by a branch's YAML: the model must ask about
        // the job's own top-level branches, never a piece of one.
        const string job = """
            a:
              input: duck:x.db
              transformers:
                - fake: { id: "random.number" }
              output: csv:o.csv
            b:
              input: csv:in.csv
            """;
        var spy = new Spy();
        new DesignService(spy, new ComponentEndpointRules(
            _services.GetServices<DtPipe.Core.Abstractions.IStreamReaderFactory>(), _services.GetServices<DtPipe.Core.Abstractions.IDataWriterFactory>())).Decompose(job);

        var branches = JobYaml.Branches(JobYaml.Parse(job)).Select(b => JobYaml.Serialize(b.Branch)).ToHashSet();
        Assert.NotEmpty(spy.Asked);
        Assert.All(spy.Asked, asked => Assert.Contains(asked, branches));
        Assert.Equal(1, spy.Asked.Count(a => a == JobYaml.Serialize(JobYaml.Branches(JobYaml.Parse(job)).First().Branch)));
    }

    [Fact]
    public void A_reference_the_signed_in_catalog_lacks_is_named_as_no_brick_never_as_a_sign_in()
    {
        const string job = "a:\n  input: brick:files/nope\nb:\n  from: a\n  output: csv:o.csv\n";
        var catalog = new BrickCatalogView([], [new CatalogBrick("n1/orders", "n1", "orders", StepKinds.Source, "Orders", "", "v1", true)]);

        var signedIn = Assert.Throws<CoordinatorRefusal>(() => BrickSampling.RefuseReferences(job, catalog));
        var signedOut = Assert.Throws<CoordinatorRefusal>(() => BrickSampling.RefuseReferences(job));

        Assert.Contains("No node offers", signedIn.Message);
        Assert.DoesNotContain("Sign in", signedIn.Message);
        Assert.Contains("Sign in", signedOut.Message);
    }
}
