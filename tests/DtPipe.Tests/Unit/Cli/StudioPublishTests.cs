using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// Publishing a job from the studio into the coordinator's library: the job as saved in the folder and
/// nothing beside it, created only while absent, replacing only the version published last from here
/// or the one the person chose after a conflict.
/// </summary>
public sealed class StudioPublishTests : IAsyncLifetime
{
    private const string Witness = "witness-launch-value-Q4z";
    private readonly string _dir = Directory.CreateTempSubdirectory("studio-publish-").FullName;
    private readonly StudioFakes _fakes = new();
    private readonly HttpClient _browser = new(new HttpClientHandler { AllowAutoRedirect = false });
    private CoordinatorLink _link = null!;
    private StudioServer _studio = null!;

    public async ValueTask InitializeAsync()
    {
        await _fakes.StartAsync();
        _link = new CoordinatorLink(new Uri(_fakes.CoordinatorUrl));
        _studio = await StudioServer.StartAsync(new StudioFolder(_dir), 0, new StudioTools(
            new FakeStudioEngine(), new DesignService(IBrickLookup.None), [], [], new InMemorySecretsManager(), _link,
            lookup => new DesignService(lookup)), CancellationToken.None);
        File.WriteAllText(Path.Combine(_dir, "orders.yaml"), "# Orders\nmain:\n  input: duck:${{DB}}\n  output: csv:o.csv\n");
    }

    public async ValueTask DisposeAsync()
    {
        await _studio.DisposeAsync();
        _link.Dispose();
        await _fakes.DisposeAsync();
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
    }

    private async Task<string> HashAsync() => (await CallAsync(HttpMethod.Get, "/api/job?path=orders.yaml")).Body.GetProperty("hash").GetString()!;

    private Task<(HttpStatusCode Status, JsonElement Body)> PublishAsync(string hash, string? replace = null) =>
        CallAsync(HttpMethod.Post, "/api/publish", new { path = "orders.yaml", hash, id = "orders", message = "from the studio", replace });

    private Task<(HttpStatusCode Status, JsonElement Body)> JudgeEdgesAsync(string hash) =>
        CallAsync(HttpMethod.Post, "/api/publish/edges", new { path = "orders.yaml", hash });

    /// <summary>
    /// The edges of the saved job are judged by the coordinator and handed to the page as it worded them, and a publication goes on
    /// whatever the judgment says: the nodes' state is live, and arming is where the coordinator refuses.
    /// </summary>
    [Fact]
    public async Task A_broken_edge_is_told_as_the_coordinator_worded_it_and_the_publication_passes()
    {
        await SignInAsync();
        const string Refusal = "edge draft@n1 -> draft@runner: draft@n1 seals with key 3f9a0c11d2e4b7a8, draft@runner sends in clear.";
        _fakes.EdgeJudgment = new EdgeProtectionsResponse(false, $"Runner runner: {Refusal}", [new EdgeProtectionView("draft@n1", "draft@runner", null, Refusal)]);
        var hash = await HashAsync();

        var (status, judged) = await JudgeEdgesAsync(hash);

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal(File.ReadAllText(Path.Combine(_dir, "orders.yaml")), _fakes.Judged);
        Assert.False(judged.GetProperty("deployable").GetBoolean());
        var edge = Assert.Single(judged.GetProperty("edgeProtections").EnumerateArray());
        Assert.Equal(["producerFragment", "consumerFragment", "protection", "refusal"], edge.EnumerateObject().Select(p => p.Name));
        Assert.Equal(Refusal, edge.GetProperty("refusal").GetString());
        Assert.Equal(JsonValueKind.Null, edge.GetProperty("protection").ValueKind);

        var (published, saved) = await PublishAsync(hash);

        Assert.Equal(HttpStatusCode.OK, published);
        Assert.Equal("orders", saved.GetProperty("id").GetString());
    }

    /// <summary>Signed out the judgment is not asked; a job holding a credential written as a value is not sent, as a publication would refuse it.</summary>
    [Fact]
    public async Task The_edges_are_not_asked_signed_out_and_a_job_with_a_credential_is_not_sent_for_them()
    {
        var hash = await HashAsync();
        Assert.Equal(HttpStatusCode.Conflict, (await JudgeEdgesAsync(hash)).Status);
        await SignInAsync();
        var secret = "# Orders\nmain:\n  input: pg:Host=db;Username=u;Password=hunter2witness\n  output: csv:o.csv\n";
        File.WriteAllText(Path.Combine(_dir, "orders.yaml"), secret);

        var (status, judged) = await JudgeEdgesAsync(await HashAsync());

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal(0, _fakes.EdgeJudgments);
        Assert.False(judged.GetProperty("deployable").GetBoolean());
        Assert.Contains("The job was not sent", judged.GetProperty("refusal").GetString());
        Assert.Empty(judged.GetProperty("edgeProtections").EnumerateArray());
        Assert.DoesNotContain("hunter2witness", judged.ToString());
    }

    [Fact]
    public async Task The_saved_job_is_sent_without_its_launch_values_or_its_layout()
    {
        await SignInAsync();
        await CallAsync(HttpMethod.Put, "/api/launch", new { path = "orders.yaml", overrides = new { DB = new { value = Witness } } });

        var (status, saved) = await PublishAsync(await HashAsync());

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("orders", saved.GetProperty("id").GetString());
        Assert.DoesNotContain(Witness, _fakes.LastSaveBody);
        var body = JsonDocument.Parse(_fakes.LastSaveBody!).RootElement;
        Assert.Equal(File.ReadAllText(Path.Combine(_dir, "orders.yaml")), body.GetProperty("yaml").GetString());
        Assert.False(body.TryGetProperty("layout", out _));
    }

    [Fact]
    public async Task A_literal_that_looks_like_a_secret_is_refused_by_its_place_and_never_its_value()
    {
        await SignInAsync();
        const string Value = "AKIAEXAMPLE0123456";
        string Job(string comparison) =>
            $"src:\n  input: arrow:-\nby:\n  from: src\n  provider-options:\n    sql:\n      query: \"SELECT * FROM src WHERE {comparison}\"\n  output: arrow:-\n";
        var file = Path.Combine(_dir, "orders.yaml");

        File.WriteAllText(file, Job($"api_key = '{Value}'"));
        var (status, refused) = await PublishAsync(await HashAsync());

        Assert.Equal(HttpStatusCode.UnprocessableEntity, status);
        Assert.DoesNotContain(Value, refused.GetRawText());
        Assert.Contains("by.provider-options.sql.query", refused.GetProperty("report").GetString());
        Assert.Contains("${{NAME}}", refused.GetProperty("report").GetString());
        Assert.Empty(_fakes.Library);

        // A reference is what the refusal asks for, bare or in the quotes SQL writes it in, and a comparison that names no
        // credential is no refusal.
        File.WriteAllText(file, Job("api_key = ${{API_KEY}}"));
        Assert.Equal(HttpStatusCode.OK, (await PublishAsync(await HashAsync())).Status);
        File.WriteAllText(file, Job("s3_access_key_id = '${{keyring://aws-key}}'"));
        Assert.Equal(HttpStatusCode.OK, (await PublishAsync(await HashAsync())).Status);
        File.WriteAllText(file, Job("api_key = '${{API_KEY}}'"));
        Assert.Equal(HttpStatusCode.OK, (await PublishAsync(await HashAsync())).Status);
        File.WriteAllText(file, Job("country = 'FR'"));
        Assert.Equal(HttpStatusCode.OK, (await PublishAsync(await HashAsync())).Status);
    }

    [Fact]
    public async Task A_job_not_saved_as_the_page_has_it_is_refused()
    {
        await SignInAsync();
        var hash = await HashAsync();
        File.AppendAllText(Path.Combine(_dir, "orders.yaml"), "# changed on disk\n");

        var (status, answer) = await PublishAsync(hash);

        Assert.Equal(HttpStatusCode.Conflict, status);
        Assert.Contains("save it", answer.GetProperty("error").GetString());
        Assert.Empty(_fakes.Library);
    }

    [Fact]
    public async Task A_publication_creates_then_replaces_only_its_own_version_and_a_conflict_is_replaced_only_when_asked()
    {
        await SignInAsync();
        var (created, first) = await PublishAsync(await HashAsync());
        Assert.Equal(HttpStatusCode.OK, created);

        File.AppendAllText(Path.Combine(_dir, "orders.yaml"), "# second\n");
        var (replaced, second) = await PublishAsync(await HashAsync());
        Assert.Equal(HttpStatusCode.OK, replaced);
        Assert.NotEqual(first.GetProperty("commit").GetString(), second.GetProperty("commit").GetString());

        // Someone else saves the pipeline in between: this studio's version is no longer the one in place.
        _fakes.Library["orders"] = ("# theirs\n", "commit-theirs");
        var (conflict, refused) = await PublishAsync(await HashAsync());
        Assert.Equal(HttpStatusCode.PreconditionFailed, conflict);
        Assert.Equal("commit-theirs", refused.GetProperty("commit").GetString());
        Assert.Equal("# theirs\n", _fakes.Library["orders"].Yaml);

        var (forced, _) = await PublishAsync(await HashAsync(), replace: "commit-theirs");
        Assert.Equal(HttpStatusCode.OK, forced);
        Assert.Contains("# second", _fakes.Library["orders"].Yaml);
    }

    [Fact]
    public async Task An_id_taken_before_a_first_publication_is_a_conflict()
    {
        await SignInAsync();
        _fakes.Library["orders"] = ("# theirs\n", "commit-theirs");

        var (status, refused) = await PublishAsync(await HashAsync());

        Assert.Equal(HttpStatusCode.PreconditionFailed, status);
        Assert.Equal("commit-theirs", refused.GetProperty("commit").GetString());
    }

    [Fact]
    public async Task A_publication_says_when_a_deployment_still_runs_the_version_before()
    {
        await SignInAsync();
        _fakes.Deployed = true;

        var (_, saved) = await PublishAsync(await HashAsync());

        Assert.True(saved.GetProperty("deployed").GetBoolean());
        var (_, again) = await CallAsync(HttpMethod.Get, "/api/publish?path=orders.yaml");
        Assert.Equal("orders", again.GetProperty("publication").GetProperty("id").GetString());
    }

    [Fact]
    public async Task An_id_that_is_no_pipeline_id_is_refused()
    {
        await SignInAsync();
        var (status, _) = await CallAsync(HttpMethod.Post, "/api/publish", new { path = "orders.yaml", hash = await HashAsync(), id = "../Orders" });
        Assert.Equal(HttpStatusCode.BadRequest, status);
    }

    [Fact]
    public async Task A_refused_publication_shows_the_report_of_the_coordinators_check()
    {
        await SignInAsync();
        _fakes.Refusal = new LibraryRefused("The coordinator's check refused this job: nothing was saved.", "'main': n1/archive does not accept what reaches it");

        var (status, answer) = await PublishAsync(await HashAsync());

        Assert.Equal(HttpStatusCode.UnprocessableEntity, status);
        Assert.Equal("'main': n1/archive does not accept what reaches it", answer.GetProperty("report").GetString());
        Assert.Empty(_fakes.Library);
        var (_, kept) = await CallAsync(HttpMethod.Get, "/api/publish?path=orders.yaml");
        Assert.Equal(JsonValueKind.Null, kept.GetProperty("publication").ValueKind);
    }

    [Fact]
    public async Task A_library_pipeline_opens_as_a_new_file_and_the_next_publication_replaces_that_version()
    {
        _fakes.Library["customers"] = ("# Customers\nmain:\n  input: duck:${{DB}}\n  output: csv:c.csv\n", "commit-theirs");
        var (signedOut, _) = await CallAsync(HttpMethod.Get, "/api/library");
        Assert.Equal(HttpStatusCode.Conflict, signedOut);
        await SignInAsync();

        var (listed, listing) = await CallAsync(HttpMethod.Get, "/api/library");
        Assert.Equal(HttpStatusCode.OK, listed);
        Assert.Equal("customers", Assert.Single(listing.GetProperty("pipelines").EnumerateArray()).GetProperty("id").GetString());

        var (opened, open) = await CallAsync(HttpMethod.Post, "/api/library/open", new { id = "customers" });
        Assert.Equal(HttpStatusCode.OK, opened);
        Assert.Equal("customers.yaml", open.GetProperty("path").GetString());
        Assert.Equal(_fakes.Library["customers"].Yaml, File.ReadAllText(Path.Combine(_dir, "customers.yaml")));

        // The file is never overwritten, even by the same pipeline opened twice.
        File.AppendAllText(Path.Combine(_dir, "customers.yaml"), "# mine\n");
        var (again, refused) = await CallAsync(HttpMethod.Post, "/api/library/open", new { id = "customers" });
        Assert.Equal(HttpStatusCode.Conflict, again);
        Assert.Contains("already exists", refused.GetProperty("error").GetString());
        Assert.Contains("# mine", File.ReadAllText(Path.Combine(_dir, "customers.yaml")));

        // The version read was kept: the publication sends If-Match for it, and the library accepts it.
        var hash = (await CallAsync(HttpMethod.Get, "/api/job?path=customers.yaml")).Body.GetProperty("hash").GetString();
        var (published, saved) = await CallAsync(HttpMethod.Post, "/api/publish", new { path = "customers.yaml", hash, id = "customers", message = "m" });
        Assert.Equal(HttpStatusCode.OK, published);
        Assert.NotEqual("commit-theirs", saved.GetProperty("commit").GetString());
        Assert.Contains("# mine", _fakes.Library["customers"].Yaml);
    }

    [Fact]
    public async Task A_pipeline_the_library_does_not_hold_or_an_id_that_is_none_is_not_opened()
    {
        await SignInAsync();
        var (missing, _) = await CallAsync(HttpMethod.Post, "/api/library/open", new { id = "nothing" });
        Assert.Equal(HttpStatusCode.NotFound, missing);
        var (bad, _) = await CallAsync(HttpMethod.Post, "/api/library/open", new { id = "../orders" });
        Assert.Equal(HttpStatusCode.BadRequest, bad);
        Assert.False(File.Exists(Path.Combine(_dir, "nothing.yaml")));
    }

    private LibrarySave LastSave() => JsonSerializer.Deserialize<LibrarySave>(_fakes.LastSaveBody!, JsonSerializerOptions.Web)!;

    [Fact]
    public async Task A_publication_carries_no_binding_because_a_reference_names_its_node()
    {
        await SignInAsync();
        _fakes.Answers["main"] = new Recognition("n1/orders");

        var (status, _) = await PublishAsync(await HashAsync());

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Null(LastSave().Bindings);
        var (gone, _) = await CallAsync(HttpMethod.Get, "/api/bindings?path=orders.yaml");
        Assert.Equal(HttpStatusCode.NotFound, gone);
    }

    [Fact]
    public async Task A_library_pipeline_can_be_previewed_without_writing_to_disk()
    {
        _fakes.Library["customers"] = ("# Customers\nmain:\n  input: duck:${{DB}}\n  output: csv:c.csv\n", "commit-1");
        Assert.Equal(HttpStatusCode.Conflict, (await CallAsync(HttpMethod.Get, "/api/library/job?id=customers")).Status);
        await SignInAsync();

        var (status, doc) = await CallAsync(HttpMethod.Get, "/api/library/job?id=customers");
        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("customers", doc.GetProperty("id").GetString());
        Assert.Equal("commit-1", doc.GetProperty("commit").GetString());
        Assert.Contains("csv:c.csv", doc.GetProperty("yaml").GetString());
        Assert.False(File.Exists(Path.Combine(_dir, "customers.yaml")));

        Assert.Equal(HttpStatusCode.NotFound, (await CallAsync(HttpMethod.Get, "/api/library/job?id=missing")).Status);
        Assert.Equal(HttpStatusCode.BadRequest, (await CallAsync(HttpMethod.Get, "/api/library/job?id=../bad")).Status);
    }

    [Fact]
    public async Task Pulling_and_renaming_track_sync_state_and_support_explicit_overwrite()
    {
        Directory.CreateDirectory(Path.Combine(_dir, "sub"));
        _fakes.Library["customers"] = ("# Customers\nmain:\n  input: duck:${{DB}}\n  output: csv:c.csv\n", "commit-1");
        await SignInAsync();

        var (pulled, pullBody) = await CallAsync(HttpMethod.Post, "/api/library/open", new { id = "customers", path = "sub/custom.yaml" });
        Assert.Equal(HttpStatusCode.OK, pulled);
        Assert.Equal("sub/custom.yaml", pullBody.GetProperty("path").GetString());
        Assert.Equal("commit-1", pullBody.GetProperty("commit").GetString());

        var (_, jobs1) = await CallAsync(HttpMethod.Get, "/api/jobs");
        var pub1 = jobs1.GetProperty("publications").GetProperty("sub/custom.yaml");
        Assert.Equal("customers", pub1.GetProperty("id").GetString());
        Assert.Equal("commit-1", pub1.GetProperty("commit").GetString());
        Assert.False(pub1.GetProperty("localModified").GetBoolean());

        // Local modification sets localModified=true, and stale overwriteHash is refused.
        File.AppendAllText(Path.Combine(_dir, "sub", "custom.yaml"), "# local edit\n");
        var (_, jobs2) = await CallAsync(HttpMethod.Get, "/api/jobs");
        Assert.True(jobs2.GetProperty("publications").GetProperty("sub/custom.yaml").GetProperty("localModified").GetBoolean());
        Assert.Equal(HttpStatusCode.Conflict, (await CallAsync(HttpMethod.Post, "/api/library/open",
            new { id = "customers", path = "sub/custom.yaml", overwriteHash = "stale" })).Status);

        // Explicit overwrite with current disk hash updates the local file, commit, and localModified=false.
        _fakes.Library["customers"] = ("# Customers v2\nmain:\n  input: duck:${{DB}}\n  output: csv:c2.csv\n", "commit-2");
        var currentHash = (await CallAsync(HttpMethod.Get, "/api/job?path=sub/custom.yaml")).Body.GetProperty("hash").GetString()!;
        var (updated, updatedBody) = await CallAsync(HttpMethod.Post, "/api/library/open",
            new { id = "customers", path = "sub/custom.yaml", overwriteHash = currentHash });
        Assert.Equal(HttpStatusCode.OK, updated);
        Assert.Equal("commit-2", updatedBody.GetProperty("commit").GetString());
        Assert.Contains("csv:c2.csv", File.ReadAllText(Path.Combine(_dir, "sub", "custom.yaml")));

        var (_, jobs3) = await CallAsync(HttpMethod.Get, "/api/jobs");
        var pub3 = jobs3.GetProperty("publications").GetProperty("sub/custom.yaml");
        Assert.Equal("commit-2", pub3.GetProperty("commit").GetString());
        Assert.False(pub3.GetProperty("localModified").GetBoolean());

        // Renaming preserves the publication link.
        var afterHash = updatedBody.GetProperty("hash").GetString()!;
        var (renamed, _) = await CallAsync(HttpMethod.Post, "/api/job/rename", new { from = "sub/custom.yaml", to = "renamed.yaml", hash = afterHash });
        Assert.Equal(HttpStatusCode.OK, renamed);
        var (_, jobs4) = await CallAsync(HttpMethod.Get, "/api/jobs");
        Assert.False(jobs4.GetProperty("publications").TryGetProperty("sub/custom.yaml", out _));
        Assert.Equal("customers", jobs4.GetProperty("publications").GetProperty("renamed.yaml").GetProperty("id").GetString());
    }
}
