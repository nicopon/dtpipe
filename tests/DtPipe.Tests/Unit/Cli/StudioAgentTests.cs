using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using DtPipe.Cli.Agent;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Cli.Expressions;
using DtPipe.Cli.Mcp;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using DtPipe.Tests.Helpers;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// The studio's agent through the real server, a scripted model in place of the provider: what the model is offered, a write
/// that waits for the person's answer and does nothing without it, and the open job joined to the system message unless it
/// holds a credential the person keeps here.
/// </summary>
[Collection("console-serial")]
public sealed class StudioAgentTests : IAsyncLifetime
{
    private const string Job = "main:\n  input: \"generate:3\"\n  output: \"csv:out.csv\"\n";

    private readonly string _dir = Directory.CreateTempSubdirectory("studio-agent-").FullName;
    private readonly string _cwd = Directory.GetCurrentDirectory();
    private readonly HttpClient _http = new();
    private readonly HttpClient _browser = new(new HttpClientHandler { AllowAutoRedirect = false });
    private StudioServer? _server;
    private StudioFakes? _fakes;
    private CoordinatorLink? _link;
    private ServiceProvider? _services;
    private readonly List<ServiceProvider> _mcp = [];

    public ValueTask InitializeAsync()
    {
        // A job's relative paths resolve from the folder, as dtpipe studio sets it.
        Directory.SetCurrentDirectory(_dir);
        return ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        if (_server is not null) await _server.DisposeAsync();
        _link?.Dispose();
        if (_fakes is not null) await _fakes.DisposeAsync();
        if (_services is not null) await _services.DisposeAsync();
        foreach (var mcp in _mcp) await mcp.DisposeAsync();
        Directory.SetCurrentDirectory(_cwd);
        _http.Dispose();
        _browser.Dispose();
        Directory.Delete(_dir, recursive: true);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Answers each model call with the next scripted step, then with a closing text; keeps what each call was given.</summary>
    private sealed class ScriptedLlm(params Func<List<ChatMessage>, LlmResponse>[] steps) : ILlmClient
    {
        private readonly Queue<Func<List<ChatMessage>, LlmResponse>> _steps = new(steps);
        public List<List<ChatMessage>> Calls { get; } = [];
        public List<string> Tools { get; } = [];

        public string ProviderName => "scripted";
        public Task<List<string>> ListModelsAsync(string baseUrl, CancellationToken ct = default) => Task.FromResult(new List<string> { "m" });

        public Task<LlmResponse> ChatAsync(string baseUrl, string model, List<ChatMessage> messages, List<ToolDefinition> tools,
            int maxTokens = 16384, double temperature = 0.7, int? seed = null, CancellationToken ct = default)
        {
            lock (Calls)
            {
                Calls.Add([.. messages]);
                Tools.AddRange(tools.Select(t => t.Name));
            }
            var step = _steps.Count > 0 ? _steps.Dequeue() : _ => new LlmResponse(new ChatMessage("assistant", "done"), true, null);
            return Task.FromResult(step(messages));
        }

        public string LastToolAnswer() { lock (Calls) return Calls[^1].Last(m => m.Role == "tool").Content ?? ""; }
    }

    private static Func<List<ChatMessage>, LlmResponse> Calls(string tool, object args) => _ =>
        new LlmResponse(new ChatMessage("assistant", "", null,
            [new ToolCall("c1", tool, JsonSerializer.SerializeToElement(args))]), true, null);

    private async Task StartAsync(ScriptedLlm? llm, AgentTrace? trace = null)
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        _services = services.BuildServiceProvider();
        _server = await StudioServer.StartAsync(new StudioFolder(_dir), 0, new StudioTools(
            StudioEngines.Real(_services), new DesignService(IBrickLookup.None), [], [], new InMemorySecretsManager())
        {
            Agent = llm is null ? null : new StudioAgentSetup(llm, "http://127.0.0.1:1", "m", new McpToolProvider(_services.GetRequiredService<DtPipeMcpTools>()), trace),
        }, Ct);
    }

    /// <summary>The studio over a coordinator that offers one source brick and one sink brick, with the person signed in to it.</summary>
    private async Task StartSignedInAsync(ScriptedLlm llm)
    {
        _fakes = new StudioFakes();
        await _fakes.StartAsync();
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        services.AddSingleton<IAnsiConsole>(AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(new StringWriter()), Ansi = AnsiSupport.No, Interactive = InteractionSupport.No,
        }));
        _services = services.BuildServiceProvider();
        _link = new CoordinatorLink(new Uri(_fakes.CoordinatorUrl), new ManualTime());
        var secrets = new InMemorySecretsManager();
        _server = await StudioServer.StartAsync(new StudioFolder(_dir), 0, new StudioTools(
            StudioEngines.Real(_services), new DesignService(IBrickLookup.None), [], [], secrets, _link, lookup => new DesignService(lookup))
        {
            Settings = new StudioSettings(Path.Combine(_dir, "state", "studio.json"), secrets),
            Agent = new StudioAgentSetup(llm, "http://127.0.0.1:1", "m", new McpToolProvider(_services.GetRequiredService<DtPipeMcpTools>())),
        }, Ct);

        var (_, login) = await CallAsync(HttpMethod.Post, "/api/coordinator/login", new { });
        using var authorize = await _browser.GetAsync(login.GetProperty("url").GetString(), Ct);
        using var callback = await _browser.GetAsync(authorize.Headers.Location, Ct);
        Assert.Equal(HttpStatusCode.OK, callback.StatusCode);
        // The catalog is read once the person is in.
        Assert.Equal(2, (await CallAsync(HttpMethod.Get, "/api/bricks")).Body.GetProperty("bricks").GetArrayLength());
    }

    private async Task<(HttpStatusCode Status, JsonElement Body)> CallAsync(HttpMethod method, string path, object? body = null)
    {
        using var request = new HttpRequestMessage(method, $"http://127.0.0.1:{_server!.Port}{path}");
        request.Headers.Add(StudioServer.TokenHeader, _server.Token);
        if (body is not null) request.Content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json");
        using var response = await _http.SendAsync(request, Ct);
        var text = await response.Content.ReadAsStringAsync(Ct);
        return (response.StatusCode, text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone());
    }

    private async Task<JsonElement> UntilAsync(Func<JsonElement, bool> done)
    {
        for (var i = 0; i < 300; i++)
        {
            var (_, status) = await CallAsync(HttpMethod.Get, "/api/agent");
            if (done(status)) return status;
            await Task.Delay(50, Ct);
        }
        throw new TimeoutException("the agent did not reach the state awaited");
    }

    private static bool Pending(JsonElement s) => s.GetProperty("pending").ValueKind == JsonValueKind.Object;
    private static bool Idle(JsonElement s) => !s.GetProperty("busy").GetBoolean();

    private async Task TurnAsync(string prompt, object? job = null) =>
        Assert.Equal(HttpStatusCode.Accepted, (await CallAsync(HttpMethod.Post, "/api/agent/turn", new { prompt, job })).Status);

    private async Task<HttpStatusCode> AnswerAsync(JsonElement card, string choice, string? digest = null) =>
        (await CallAsync(HttpMethod.Post, "/api/agent/answer", new { id = card.GetProperty("id").GetString(), choice, digest })).Status;

    [Fact]
    public async Task Without_llm_provider_the_agent_is_disabled_and_its_routes_refuse()
    {
        await StartAsync(null);

        var (status, body) = await CallAsync(HttpMethod.Get, "/api/agent");
        Assert.Equal(HttpStatusCode.OK, status);
        Assert.False(body.GetProperty("enabled").GetBoolean());
        Assert.Equal(HttpStatusCode.NotFound, (await CallAsync(HttpMethod.Post, "/api/agent/turn", new { prompt = "x" })).Status);
    }

    [Fact]
    public async Task A_verdict_on_a_turn_reaches_the_trace_only_while_there_is_one()
    {
        var path = Path.Combine(_dir, "trace.jsonl");
        var trace = AgentTrace.Open(path, out _);
        await StartAsync(new ScriptedLlm(), trace);

        await TurnAsync("hello");
        var status = await UntilAsync(Idle);
        var turn = status.GetProperty("entries").EnumerateArray().Last(e => e.GetProperty("kind").GetString() == "verdict").GetProperty("turn").GetInt32();

        Assert.Equal(HttpStatusCode.NoContent, (await CallAsync(HttpMethod.Post, "/api/agent/feedback", new { turn, rating = "down" })).Status);
        Assert.Equal(HttpStatusCode.NoContent, (await CallAsync(HttpMethod.Post, "/api/agent/feedback", new { turn, rating = "comment", text = "wrong tool" })).Status);
        Assert.Equal(HttpStatusCode.BadRequest, (await CallAsync(HttpMethod.Post, "/api/agent/feedback", new { turn, rating = "comment" })).Status);
        Assert.Equal(HttpStatusCode.BadRequest, (await CallAsync(HttpMethod.Post, "/api/agent/feedback", new { turn = turn + 1, rating = "up" })).Status);

        trace!.Dispose();
        var lines = (await File.ReadAllLinesAsync(path, Ct)).Where(l => l.Contains("\"kind\":\"feedback\"")).ToList();
        Assert.Equal(2, lines.Count);
        Assert.Contains("\"rating\":\"down\"", lines[0]);
        Assert.Contains("wrong tool", lines[1]);
    }

    [Fact]
    public async Task A_verdict_is_refused_when_the_studio_keeps_no_trace()
    {
        await StartAsync(new ScriptedLlm());
        await TurnAsync("hello");
        await UntilAsync(Idle);

        Assert.Equal(HttpStatusCode.Conflict, (await CallAsync(HttpMethod.Post, "/api/agent/feedback", new { turn = 1, rating = "up" })).Status);
    }

    [Fact]
    public async Task The_model_is_offered_the_studio_tools_and_never_one_that_writes_a_target()
    {
        var llm = new ScriptedLlm();
        await StartAsync(llm);

        await TurnAsync("hello");
        await UntilAsync(Idle);

        Assert.Contains("save-job", llm.Tools);
        // The coordinator's reads are offered whether or not a coordinator is connected: the connection changes during a session.
        foreach (var read in CoordinatorReads.Tools) Assert.Contains(read, llm.Tools);
        Assert.DoesNotContain("run-job", llm.Tools);
        Assert.Contains("dry-run", llm.Tools);
        Assert.DoesNotContain("execute-yaml-job", llm.Tools);
    }

    [Theory]
    [InlineData("save")]
    [InlineData("refuse")]
    public async Task A_save_waits_for_the_person_and_writes_only_the_text_the_studio_composed(string choice)
    {
        var llm = new ScriptedLlm(Calls("save-job", new { path = "new.yaml", yamlContent = Job }));
        await StartAsync(llm);

        await TurnAsync("save it");
        var card = (await UntilAsync(Pending)).GetProperty("pending");
        Assert.Equal("save", card.GetProperty("kind").GetString());
        Assert.False(File.Exists(Path.Combine(_dir, "new.yaml")), "the file was written before the person answered");

        Assert.Equal(HttpStatusCode.NoContent, await AnswerAsync(card, choice));
        await UntilAsync(Idle);

        if (choice == "save")
        {
            Assert.Equal(card.GetProperty("body").GetProperty("yaml").GetString(), File.ReadAllText(Path.Combine(_dir, "new.yaml")));
            Assert.Contains("\"saved\"", llm.LastToolAnswer());
        }
        else
        {
            Assert.False(File.Exists(Path.Combine(_dir, "new.yaml")));
            Assert.Contains("\"refused\"", llm.LastToolAnswer());
        }
    }

    [Fact]
    public async Task A_job_the_validation_refuses_is_refused_before_the_person_is_shown_a_card()
    {
        const string unknownKey = "main:\n  source:\n    type: generate\n  output: \"csv:out.csv\"\n";
        var llm = new ScriptedLlm(Calls("save-job", new { path = "new.yaml", yamlContent = unknownKey }));
        await StartAsync(llm);

        await TurnAsync("save it");
        var status = await UntilAsync(Idle);

        Assert.False(Pending(status), "a card was shown for a job the validation refuses");
        Assert.False(File.Exists(Path.Combine(_dir, "new.yaml")));
        Assert.Contains("validate-yaml-job", llm.LastToolAnswer());
        Assert.Contains("source", llm.LastToolAnswer());
    }

    [Fact]
    public async Task A_turn_that_validated_a_job_without_a_dry_run_tells_the_person_so()
    {
        var llm = new ScriptedLlm(Calls("validate-yaml-job", new { yamlContent = Job }));
        await StartAsync(llm);

        await TurnAsync("check it");
        var status = await UntilAsync(Idle);

        Assert.Contains(status.GetProperty("entries").EnumerateArray(),
            e => e.GetProperty("kind").GetString() == "notice" && e.GetProperty("text").GetString()!.Contains("dry-run"));
    }

    [Fact]
    public async Task A_file_changed_between_the_card_and_the_answer_is_not_overwritten()
    {
        File.WriteAllText(Path.Combine(_dir, "job.yaml"), Job);
        var llm = new ScriptedLlm(Calls("save-job", new { path = "job.yaml", yamlContent = Job.Replace("generate:3", "generate:5") }));
        await StartAsync(llm);

        await TurnAsync("change it");
        var card = (await UntilAsync(Pending)).GetProperty("pending");
        File.WriteAllText(Path.Combine(_dir, "job.yaml"), "# edited by hand\n" + Job);

        Assert.Equal(HttpStatusCode.Conflict, await AnswerAsync(card, "save"));
        await UntilAsync(Idle);
        Assert.StartsWith("# edited by hand", File.ReadAllText(Path.Combine(_dir, "job.yaml")));
        Assert.Contains("nothing was written", llm.LastToolAnswer());
    }

    [Fact]
    public async Task The_open_job_reaches_the_system_message_unless_it_holds_a_credential_the_person_keeps_here()
    {
        var llm = new ScriptedLlm();
        await StartAsync(llm);
        async Task<JsonElement> CardsOf(string yaml) =>
            (await CallAsync(HttpMethod.Post, "/api/design/decompose", new { yaml })).Body.GetProperty("model");

        await TurnAsync("look", new { path = (string?)null, unsaved = true, model = await CardsOf(Job) });
        await UntilAsync(Idle);
        Assert.Contains("<open-job>\n", llm.Calls[^1][0].Content);
        Assert.Contains("generate:3", llm.Calls[^1][0].Content);

        var secret = Job.Replace("\"generate:3\"", "\"pg:Host=h;Username=u;Password=abc\"");
        var calls = llm.Calls.Count;
        await TurnAsync("look again", new { path = (string?)null, unsaved = true, model = await CardsOf(secret) });
        var card = (await UntilAsync(Pending)).GetProperty("pending");
        Assert.Equal("secrets", card.GetProperty("kind").GetString());
        Assert.Contains("main.input", card.GetProperty("body").GetProperty("at").EnumerateArray().Select(a => a.GetString()));
        Assert.DoesNotContain("abc", card.GetRawText());
        Assert.Equal(calls, llm.Calls.Count);

        Assert.Equal(HttpStatusCode.NoContent, await AnswerAsync(card, "cancel"));
        await UntilAsync(Idle);
        Assert.Equal(calls, llm.Calls.Count);

        await TurnAsync("look a third time", new { path = (string?)null, unsaved = true, model = await CardsOf(secret) });
        card = (await UntilAsync(Pending)).GetProperty("pending");
        Assert.DoesNotContain("omit", card.GetProperty("choices").EnumerateArray().Select(c => c.GetString()));
        Assert.Equal(HttpStatusCode.NoContent, await AnswerAsync(card, "send"));
        await UntilAsync(Idle);
        Assert.Contains("Password=abc", llm.Calls[^1][0].Content);
    }

    [Fact]
    public async Task A_turn_with_no_job_open_says_so_to_the_model()
    {
        var llm = new ScriptedLlm();
        await StartAsync(llm);
        await TurnAsync("hello");
        await UntilAsync(Idle);
        Assert.Contains(StudioAgent.NoOpenJob, llm.Calls[^1][0].Content);
        Assert.DoesNotContain("<open-job>\n", llm.Calls[^1][0].Content);
    }

    [Fact]
    public async Task A_job_a_call_carries_becomes_the_plan_the_page_takes_once_per_revision()
    {
        const string Plan = "main:\n  input: \"generate:100\"\n  output: \"csv:out.csv\"\n";
        var llm = new ScriptedLlm(
            Calls("validate-yaml-job", new { yamlContent = Plan }),
            Calls("dry-run", new { yamlContent = Plan }));
        await StartAsync(llm);
        await TurnAsync("make it 100");
        var status = await UntilAsync(s => Idle(s) && s.GetProperty("count").GetInt32() > 3);
        var job = status.GetProperty("job");
        Assert.Equal(1, job.GetProperty("revision").GetInt32());
        Assert.Equal(Plan, job.GetProperty("yaml").GetString());

        // A page that has taken this revision is not sent its text again.
        var (_, seen) = await CallAsync(HttpMethod.Get, "/api/agent?rev=1");
        Assert.Equal(1, seen.GetProperty("job").GetProperty("revision").GetInt32());
        Assert.Equal(JsonValueKind.Null, seen.GetProperty("job").GetProperty("yaml").ValueKind);
    }

    [Fact]
    public async Task What_the_trace_masks_no_answer_of_the_agent_shows()
    {
        var path = Path.Combine(_dir, "masked-trace.jsonl");
        var trace = AgentTrace.Open(path, out _);
        var llm = new ScriptedLlm(
            _ => new LlmResponse(new ChatMessage("assistant", "Trying Password=hunter2 now", null,
                [new ToolCall("c1", "list-jobs", JsonSerializer.SerializeToElement(new { note = "Password=hunter2" }))]), true, null),
            Calls("ask-user", new { question = "Connect with Password=hunter2?", options = new[] { "Password=hunter2", "no" } }),
            _ => new LlmResponse(new ChatMessage("assistant", "All set with Password=hunter2"), true, null));
        await StartAsync(llm, trace);

        await TurnAsync("Connect with Password=hunter2");
        var asked = await UntilAsync(s => Idle(s) && s.GetProperty("question").ValueKind == JsonValueKind.Object);
        await TurnAsync("list the jobs in the folder, please");
        var answered = await UntilAsync(s => Idle(s) && s.GetProperty("count").GetInt32() > asked.GetProperty("count").GetInt32() + 1);
        var (_, whole) = await CallAsync(HttpMethod.Get, "/api/agent?after=0");

        // The page is shown what the trace holds: every field of the conversation, the person's message, the model's words,
        // a call's arguments and the question's choices.
        trace!.Dispose();
        var fromTrace = await File.ReadAllTextAsync(path, Ct);
        Assert.DoesNotContain("hunter2", fromTrace);
        foreach (var shown in new[] { asked.GetRawText(), answered.GetRawText(), whole.GetRawText() })
            Assert.DoesNotContain("hunter2", shown);

        // The other direction: a message with nothing to hide reads as typed, and the model is still given the person's own words.
        var users = whole.GetProperty("entries").EnumerateArray().Where(e => e.GetProperty("kind").GetString() == "user").Select(e => e.GetProperty("text").GetString());
        Assert.Contains("list the jobs in the folder, please", users);
        Assert.Single(whole.GetProperty("entries").EnumerateArray(), e => e.GetProperty("kind").GetString() == "notice" && e.GetProperty("text").GetString() == StudioAgent.TypedSecretNotice);
        Assert.Contains(llm.Calls[0], m => m.Role == "user" && m.Content == "Connect with Password=hunter2");
    }

    [Fact]
    public async Task A_turn_has_no_step_bound_and_the_meter_counts_turns_and_steps_and_reads_the_context()
    {
        // More calls than the old bound of a turn, then the model's closing text.
        var steps = Enumerable.Range(0, 30).Select(i => Calls("list-jobs", new { n = i })).ToArray();
        var llm = new ScriptedLlm(steps);
        await StartAsync(llm);
        await TurnAsync("go on");
        var status = await UntilAsync(s => Idle(s) && s.GetProperty("count").GetInt32() > 30);
        Assert.DoesNotContain("iteration limit", status.GetRawText());
        var meter = status.GetProperty("meter");
        Assert.Equal(1, meter.GetProperty("turn").GetInt32());
        Assert.True(meter.GetProperty("steps").GetInt32() >= 31);

        await TurnAsync("again");
        meter = (await UntilAsync(Idle)).GetProperty("meter");
        Assert.Equal(2, meter.GetProperty("turn").GetInt32());
    }

    private const string BrickJob = "src:\n  input: brick:n1/orders\nout:\n  from: src\n  output: brick:n1/archive\n";

    /// <summary>What the tool answered at each call of the turn, in the order the model made them.</summary>
    private static List<JsonElement> ToolAnswers(ScriptedLlm llm) =>
        [.. llm.Calls[^1].Where(m => m.Role == "tool").Select(m => JsonDocument.Parse(m.Content ?? "").RootElement.Clone())];

    [Fact]
    public async Task A_job_that_references_bricks_is_validated_and_sampled_through_the_studios_binding_once_signed_in()
    {
        var llm = new ScriptedLlm(Calls("validate-yaml-job", new { yamlContent = BrickJob }), Calls("dry-run", new { yamlContent = BrickJob }));
        await StartSignedInAsync(llm);

        await TurnAsync("check it");
        await UntilAsync(Idle);

        var answers = ToolAnswers(llm);
        Assert.True(answers[0].GetProperty("success").GetBoolean(), answers[0].ToString());
        var sample = answers[1];
        Assert.True(sample.GetProperty("success").GetBoolean(), sample.ToString());
        Assert.False(sample.GetProperty("applied").GetBoolean());
        // The model is answered as the dry-run tool answers it: its pointer to what comes next, and the rows of the node.
        Assert.Contains("nothing was written", sample.GetProperty("nextStep").GetString());
        var src = sample.GetProperty("branches").EnumerateArray().First(b => b.GetProperty("branch").GetString() == "src");
        Assert.Equal(3, src.GetProperty("stages")[0].GetProperty("rowsSeen").GetInt32());
        Assert.Equal(10, _fakes!.SampleRows);
    }

    [Fact]
    public async Task A_job_that_references_bricks_is_refused_by_name_while_nobody_is_signed_in()
    {
        var llm = new ScriptedLlm(Calls("validate-yaml-job", new { yamlContent = BrickJob }), Calls("dry-run", new { yamlContent = BrickJob }));
        await StartAsync(llm);

        await TurnAsync("check it");
        await UntilAsync(Idle);

        var answers = ToolAnswers(llm);
        Assert.Equal(2, answers.Count);
        foreach (var answer in answers)
        {
            Assert.False(answer.GetProperty("success").GetBoolean(), answer.ToString());
            var reason = answer.GetProperty("errors")[0].GetString();
            Assert.Contains("n1/orders", reason);
            Assert.Contains("sign in", reason);
        }
    }

    /// <summary>A call of every read tool of the coordinator, in the order of the table both hosts dispatch through.</summary>
    private static ScriptedLlm ReadsEverything(string job) => new(
        [.. CoordinatorReads.Tools.Select(tool => Calls(tool, new { brick = StudioFakes.SourceKey, id = "nightly", yamlContent = job }))]);

    [Fact]
    public async Task Signed_in_the_coordinators_read_tools_answer_what_the_page_reads_and_never_a_token()
    {
        var llm = ReadsEverything(BrickJob);
        await StartSignedInAsync(llm);
        _fakes!.Library["nightly"] = (Job, "c1");
        _fakes.EdgeJudgment = new EdgeProtectionsResponse(false, "no pair of replicas joins them", [new EdgeProtectionView("src@a", "out@b", null, "edge src@a -> out@b: refused.")]);

        await TurnAsync("what does the coordinator hold?");
        await UntilAsync(Idle);
        var answers = ToolAnswers(llm);
        Assert.Equal(5, answers.Count);

        var (_, bricks) = await CallAsync(HttpMethod.Get, "/api/bricks");
        Assert.Equal(bricks.GetProperty("nodes").GetRawText(), answers[0].GetProperty("nodes").GetRawText());
        Assert.Equal(bricks.GetProperty("bricks").GetRawText(), answers[0].GetProperty("bricks").GetRawText());

        var (_, preview) = await CallAsync(HttpMethod.Post, "/api/bricks/preview", new { key = StudioFakes.SourceKey });
        Assert.Equal(preview.GetRawText(), answers[1].GetRawText());
        Assert.Equal("id\n1\n", answers[1].GetProperty("csv").GetString());

        var (_, library) = await CallAsync(HttpMethod.Get, "/api/library");
        Assert.Equal(library.GetRawText(), answers[2].GetRawText());

        var (_, job) = await CallAsync(HttpMethod.Get, "/api/library/job?id=nightly");
        Assert.Equal(job.GetRawText(), answers[3].GetRawText());
        Assert.Equal(Job, answers[3].GetProperty("yaml").GetString());

        var (_, edges) = await CallAsync(HttpMethod.Post, "/api/publish/edges", new { yaml = BrickJob });
        Assert.Equal(edges.GetRawText(), answers[4].GetRawText());
        Assert.False(answers[4].GetProperty("deployable").GetBoolean());
        Assert.Equal(BrickJob, _fakes.Judged);

        // Each tool read the coordinator once, and the page once more for the comparison.
        Assert.Equal(2, _fakes.PreviewCalls);
        Assert.Equal(2, _fakes.EdgeJudgments);

        Assert.NotNull(_fakes.ValidAccess);
        foreach (var answer in answers)
        {
            Assert.DoesNotContain(_fakes.ValidAccess, answer.GetRawText());
            Assert.DoesNotContain("Bearer", answer.GetRawText(), StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public async Task A_job_with_a_credential_written_as_a_value_is_not_sent_to_the_coordinator_to_judge_its_edges()
    {
        var leaky = BrickJob.Replace("brick:n1/orders", "brick:n1/orders\n  note: Password=abc");
        var llm = new ScriptedLlm(Calls("check-edges", new { yamlContent = leaky }));
        await StartSignedInAsync(llm);

        await TurnAsync("judge it");
        await UntilAsync(Idle);

        var answer = ToolAnswers(llm).Single();
        Assert.False(answer.GetProperty("deployable").GetBoolean());
        Assert.Contains("was not sent", answer.GetProperty("refusal").GetString());
        Assert.DoesNotContain("abc", answer.GetRawText());
        Assert.Equal(0, _fakes!.EdgeJudgments);
    }

    [Theory]
    [InlineData("list-bricks")]
    [InlineData("preview-brick")]
    [InlineData("list-library")]
    [InlineData("read-library-job")]
    [InlineData("check-edges")]
    public async Task With_no_coordinator_connected_a_read_tool_refuses_and_says_so(string tool)
    {
        var llm = new ScriptedLlm(Calls(tool, new { brick = "n1/orders", id = "nightly", yamlContent = BrickJob }));
        await StartAsync(llm);

        await TurnAsync("read the coordinator");
        await UntilAsync(Idle);

        var answer = ToolAnswers(llm).Single();
        Assert.Equal(StudioHttp.NoCoordinator, answer.GetProperty("error").GetString());
    }

    [Fact]
    public async Task While_nobody_is_signed_in_a_read_tool_refuses_and_names_the_sign_in_and_asks_the_coordinator_nothing()
    {
        var llm = ReadsEverything(BrickJob);
        await StartSignedInAsync(llm);
        _fakes!.Library["nightly"] = (Job, "c1");
        Assert.Equal(HttpStatusCode.NoContent, (await CallAsync(HttpMethod.Post, "/api/coordinator/logout")).Status);

        await TurnAsync("read the coordinator");
        await UntilAsync(Idle);

        var answers = ToolAnswers(llm);
        Assert.Equal(5, answers.Count);
        foreach (var answer in answers)
            Assert.Contains("not signed in", answer.GetProperty("error").GetString());
        Assert.Equal(0, _fakes.PreviewCalls);
        Assert.Equal(0, _fakes.EdgeJudgments);
    }

    [Fact]
    public async Task A_read_of_the_coordinator_holds_the_link_until_it_ends()
    {
        var llm = new ScriptedLlm(Calls("list-library", new { }));
        await StartSignedInAsync(llm);
        _fakes!.ListGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await TurnAsync("list the library");
        await _fakes.ListReached.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        var (status, refusal) = await CallAsync(HttpMethod.Post, "/api/coordinator/connection/disconnect");
        Assert.Equal(HttpStatusCode.Conflict, status);
        Assert.Contains("being used by another request", refusal.GetRawText());

        _fakes.ListGate.SetResult();
        await UntilAsync(Idle);
        Assert.True(ToolAnswers(llm).Single().TryGetProperty("pipelines", out _));
        Assert.NotEqual(HttpStatusCode.Conflict, (await CallAsync(HttpMethod.Post, "/api/coordinator/connection/disconnect")).Status);
    }

    [Fact]
    public async Task A_library_job_that_holds_a_credential_reaches_the_model_only_after_a_card_that_names_where()
    {
        var llm = new ScriptedLlm(Calls("read-library-job", new { id = "leaky" }), Calls("read-library-job", new { id = "leaky" }));
        await StartSignedInAsync(llm);
        _fakes!.Library["leaky"] = (Job.Replace("\"generate:3\"", "\"pg:Host=h;Username=u;Password=abc\""), "c1");

        await TurnAsync("read the leaky pipeline");
        var card = (await UntilAsync(Pending)).GetProperty("pending");
        Assert.Equal("secrets", card.GetProperty("kind").GetString());
        Assert.Contains("main.input", card.GetProperty("body").GetProperty("at").EnumerateArray().Select(a => a.GetString()));
        Assert.DoesNotContain("abc", card.GetRawText());
        Assert.Equal(["send", "withhold"], card.GetProperty("choices").EnumerateArray().Select(c => c.GetString()));

        Assert.Equal(HttpStatusCode.NoContent, await AnswerAsync(card, "withhold"));
        card = (await UntilAsync(Pending)).GetProperty("pending");
        // The first answer was a refusal: the model read no text of the library's job.
        Assert.DoesNotContain(llm.Calls[^1], m => m.Content?.Contains("Password=abc") == true);
        Assert.Equal(HttpStatusCode.NoContent, await AnswerAsync(card, "send"));
        await UntilAsync(Idle);

        var answers = ToolAnswers(llm);
        Assert.Contains("withheld", answers[0].GetRawText());
        Assert.False(answers[0].TryGetProperty("yaml", out _));
        Assert.Contains("Password=abc", answers[1].GetProperty("yaml").GetString());
    }

    [Fact]
    public async Task A_library_job_that_is_not_there_or_not_an_id_is_refused_by_name()
    {
        var llm = new ScriptedLlm(Calls("read-library-job", new { id = "absent" }), Calls("read-library-job", new { id = "Not An Id" }), Calls("preview-brick", new { brick = "n1/none" }));
        await StartSignedInAsync(llm);

        await TurnAsync("read them");
        await UntilAsync(Idle);

        var answers = ToolAnswers(llm);
        Assert.Contains("'absent' is not in the library", answers[0].GetProperty("error").GetString());
        Assert.Contains("is not a pipeline id", answers[1].GetProperty("error").GetString());
        Assert.Contains("is no brick the coordinator lists: list the bricks", answers[2].GetProperty("error").GetString());
        Assert.Equal(0, _fakes!.PreviewCalls);
    }

    /// <summary><c>dtpipe mcp</c>'s tools, serving over <paramref name="link"/> as the command serves over the link it signed in.</summary>
    private DtPipeMcpTools McpOver(CoordinatorLink link)
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services, includeMcpServer: false);
        services.AddSingleton<IAnsiConsole>(AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(new StringWriter()), Ansi = AnsiSupport.No, Interactive = InteractionSupport.No,
        }));
        var provider = services.BuildServiceProvider();
        _mcp.Add(provider);
        provider.GetRequiredService<McpCoordinator>().Serve(link);
        return provider.GetRequiredService<DtPipeMcpTools>();
    }

    [Fact]
    public async Task Through_dtpipe_mcp_the_coordinators_read_tools_answer_what_the_studios_agent_is_given()
    {
        var llm = ReadsEverything(BrickJob);
        await StartSignedInAsync(llm);
        _fakes!.Library["nightly"] = (Job, "c1");
        await TurnAsync("what does the coordinator hold?");
        await UntilAsync(Idle);
        var studio = ToolAnswers(llm);

        var mcp = McpOver(_link!);
        string[] answers =
        [
            await mcp.ListBricks(Ct), await mcp.PreviewBrick(StudioFakes.SourceKey, Ct), await mcp.ListLibrary(Ct),
            await mcp.ReadLibraryJob("nightly", Ct), await mcp.CheckEdges(BrickJob, Ct),
        ];

        // Every read the table holds is answered by the studio itself: one the catalogue answered would be the unserved
        // dtpipe mcp's refusal, which tells the model to restart a server it is not talking to.
        Assert.Equal(CoordinatorReads.Tools.Count, studio.Count);
        Assert.All(studio, answer => Assert.DoesNotContain("dtpipe mcp --coordinator", answer.GetRawText()));
        for (var i = 0; i < answers.Length; i++)
            Assert.Equal(studio[i].GetRawText(), JsonDocument.Parse(answers[i]).RootElement.GetRawText());
    }

    [Fact]
    public async Task Through_dtpipe_mcp_a_job_that_references_bricks_is_validated_and_sampled_once_signed_in()
    {
        await StartSignedInAsync(new ScriptedLlm());
        var mcp = McpOver(_link!);

        var verdict = JsonDocument.Parse(await mcp.ValidateYamlJobAsync(BrickJob, Ct)).RootElement;
        Assert.True(verdict.GetProperty("success").GetBoolean(), verdict.ToString());

        var sample = JsonDocument.Parse(await mcp.DryRun(BrickJob, ct: Ct)).RootElement;
        Assert.True(sample.GetProperty("success").GetBoolean(), sample.ToString());
        Assert.False(sample.GetProperty("applied").GetBoolean());
        Assert.Contains("nothing was written", sample.GetProperty("nextStep").GetString());
        var src = sample.GetProperty("branches").EnumerateArray().First(b => b.GetProperty("branch").GetString() == "src");
        Assert.Equal(3, src.GetProperty("stages")[0].GetProperty("rowsSeen").GetInt32());
        Assert.Equal(10, _fakes!.SampleRows);
    }

    /// <summary>
    /// The coordinator's read tools are dtpipe's: the studio offers each once, as the catalogue defines it for <c>dtpipe mcp</c>
    /// too, and answers it itself (the tests above). None runs a pipeline, and the set offered gains no write.
    /// </summary>
    [Fact]
    public async Task The_coordinators_read_tools_are_offered_once_from_the_catalogue_and_run_no_pipeline()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        await using var provider = services.BuildServiceProvider();
        var inner = new McpToolProvider(provider.GetRequiredService<DtPipeMcpTools>());
        var tools = new StudioAgentTools(inner, null!);

        var offered = tools.GetToolDefinitions();
        Assert.Equal(offered.Count, offered.Select(t => McpToolReflector.Normalise(t.Name)).Distinct().Count());
        foreach (var read in CoordinatorReads.Tools)
        {
            Assert.False(tools.RunsPipeline(read), $"{read} is classified as a tool that runs a pipeline.");
            var (defined, given) = (inner.GetToolDefinitions().Single(t => t.Name == read), offered.Single(t => t.Name == read));
            Assert.Equal((defined.Description, defined.ParametersSchema.GetRawText()), (given.Description, given.ParametersSchema.GetRawText()));
        }

        // The set offered still holds no write to a target and no write to the coordinator.
        var names = offered.Select(t => McpToolReflector.Normalise(t.Name)).ToList();
        Assert.DoesNotContain("executeyamljob", names);
        Assert.DoesNotContain(names, name => name.Contains("publish") || name.Contains("deploy") || name.Contains("connect"));
    }
}
