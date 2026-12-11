using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Stores;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using TransportR.Hub;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// Who may read and change a pipeline's cursors: whoever sees the pipeline reads the values, the right to launch it resets or sets one,
/// and a service reaches none of it (a token that is not a person's never opens <c>/api</c>, and <c>/service</c> has no cursor route).
/// </summary>
public sealed class CursorRoutesTests : IDisposable
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class Link : INodeLink
    {
        public Task<FragmentCheck> CheckAsync(ReplicaKey replica, FragmentSpec spec, CancellationToken ct) => Task.FromResult(new FragmentCheck(true));
        public Task<int> KillAsync(ReplicaKey replica, string fragment, CancellationToken ct) => Task.FromResult(0);
        public Task<LaunchResult> LaunchAsync(ReplicaKey replica, LaunchRequest request, CancellationToken ct) => throw new NotSupportedException();
        public Task<bool> WireAsync(ReplicaKey replica, string runId, string fragment, string alias, string transferId, CancellationToken ct) => throw new NotSupportedException();
        public Task<bool> CancelAsync(ReplicaKey replica, string runId, string fragment, CancellationToken ct) => throw new NotSupportedException();
    }

    private readonly CoordinatorHost _host = new(replace: services => services.AddSingleton<INodeLink>(new Link()));
    private readonly CapturedLog _log = new();
    private readonly WebApplicationFactory<Program> _logged;

    public CursorRoutesTests()
    {
        // The host reads its armed deployments when it is built: `billing` is deployed and has no pipeline in the library.
        var armed = new ArmedDeployment("billing", "0123456789abcdef", "job", null, new Dictionary<string, Binding>(), DateTimeOffset.UtcNow, "ann@x.test");
        MemoryDeploymentStore.At(_host.StateDirectory).Save("billing", JsonSerializer.Serialize(armed, Web));
        _logged = _host.WithWebHostBuilder(b => b.ConfigureLogging(l => l.AddProvider(_log).AddFilter<CapturedLog>(null, LogLevel.Trace)));
    }

    public void Dispose()
    {
        _logged.Dispose();
        _host.Dispose();
    }

    private HttpClient As(string email)
    {
        var client = _logged.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        client.DefaultRequestHeaders.Authorization = new("Bearer", CoordinatorHost.Person(email));
        client.DefaultRequestHeaders.Add(CoordinatorApi.CsrfHeader, "1");
        return client;
    }

    private void Keep() => _logged.Services.GetRequiredService<CursorKeeper>().Set("sales", "snk", CursorKeeper.NoKey, "integer", "42", "seed@x.test");

    [Fact]
    public async Task A_Reader_Reads_The_Values_And_Changes_Nothing()
    {
        Keep();
        using var reader = As(CoordinatorHost.Reader);

        using var read = await reader.GetAsync(CoordinatorApi.Cursors("sales"), Ct);
        using var reset = await reader.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);
        using var set = await reader.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("7"), Web, Ct);

        Assert.Equal(HttpStatusCode.OK, read.StatusCode);
        var cursor = (await read.Content.ReadFromJsonAsync<JsonElement>(Web, Ct))[0];
        Assert.Equal(("snk", "42"), (cursor.GetProperty("alias").GetString(), cursor.GetProperty("value").GetString()));
        Assert.Equal(HttpStatusCode.Forbidden, reset.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, set.StatusCode);
        Assert.Equal("42", Assert.Single(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales")).Value);
    }

    [Fact]
    public async Task Whoever_May_Launch_The_Pipeline_Sets_A_Value_Inside_The_Rule_And_Resets_It()
    {
        Keep();
        using var designer = As(CoordinatorHost.Designer);

        using var refused = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("1'; drop table t; --"), Web, Ct);
        using var set = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("57"), Web, Ct);
        using var reset = await designer.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);
        using var again = await designer.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);

        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
        Assert.Equal(HttpStatusCode.OK, set.StatusCode);
        var kept = await set.Content.ReadFromJsonAsync<JsonElement>(Web, Ct);
        Assert.Equal((CoordinatorHost.Designer, "57"), (kept.GetProperty("setBy").GetString(), kept.GetProperty("value").GetString()));
        Assert.Equal(HttpStatusCode.NoContent, reset.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, again.StatusCode);
        Assert.Empty(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales"));
        // The log names who changed the cursor and what it held.
        Assert.Contains(_log.Entries, e => e.Contains($"sales/snk was set by {CoordinatorHost.Designer}: 42 -> 57"));
        Assert.Contains(_log.Entries, e => e.Contains($"sales/snk was reset by {CoordinatorHost.Designer}: 57 -> reset"));
    }

    [Fact]
    public async Task A_Value_Of_Another_Type_Than_The_Kept_One_Is_Refused_Until_The_Cursor_Is_Reset()
    {
        Keep();
        using var designer = As(CoordinatorHost.Designer);

        using var retyped = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("0 OR 1", "string"), Web, Ct);

        Assert.Equal(HttpStatusCode.Conflict, retyped.StatusCode);
        Assert.Contains("reset the cursor first", await retyped.Content.ReadAsStringAsync(Ct));
        Assert.Equal(("integer", "42"), (Assert.Single(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales")).Type, "42"));
        using var reset = await designer.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);
        using var again = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("abc", "string"), Web, Ct);
        Assert.Equal(HttpStatusCode.NoContent, reset.StatusCode);
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
    }

    /// <summary>
    /// The listing says, for each pipeline, whether the library holds it and whether it is an orphan: in no library and in no deployment,
    /// so nothing reads its cursor. A pipeline deleted from the library but still deployed is not one.
    /// </summary>
    [Fact]
    public async Task The_Listing_Names_The_Cursors_Of_Every_Pipeline_And_Calls_Orphan_Only_What_Nothing_Reads()
    {
        await _logged.Services.GetRequiredService<PipelineLibrary>().SaveAsync("orders", "a:\n  input: sqlite:x\n", "create", Ct);
        var keeper = _logged.Services.GetRequiredService<CursorKeeper>();
        foreach (var pipeline in new[] { "orders", "billing", "gone" }) keeper.Set(pipeline, "snk", CursorKeeper.NoKey, "integer", "1", "seed@x.test");
        using var reader = As(CoordinatorHost.Reader);

        var listed = await reader.GetFromJsonAsync<JsonElement>("/api/cursors", Web, Ct);

        Assert.Equal(
            [("billing", false, false), ("gone", false, true), ("orders", true, false)],
            listed.EnumerateArray().Select(c => (c.GetProperty("pipeline").GetString(), c.GetProperty("inLibrary").GetBoolean(), c.GetProperty("orphan").GetBoolean())));
        Assert.Equal("snk", listed[0].GetProperty("alias").GetString());
    }

    /// <summary>
    /// Where a brick is used is read when asked: the library's pipelines that reference it, armed or not, and the cursors kept on it;
    /// a pipeline or a cursor of another brick is not among them, and a brick no node announces is listed all the same.
    /// </summary>
    [Fact]
    public async Task A_Brick_Lists_The_Pipelines_That_Reference_It_And_The_Cursors_Kept_On_It_And_No_Other_Brick_Does()
    {
        static string Kept(string pipeline, string brick) => $$"""
            {"pipeline":"{{pipeline}}","alias":"snk","column":"id","type":"integer","value":"42",
             "basis":[{"role":"sink","brick":"{{brick}}","version":"v1","parameters":null}],
             "runId":"7","updatedAt":"2026-11-01T00:00:00+00:00","setBy":null}
            """;
        var store = new MemoryCursorStore();
        store.Save("orders", "snk", Kept("orders", "n1/archive"));
        store.Save("elsewhere", "snk", Kept("elsewhere", "n1/other"));
        using var host = new CoordinatorHost(replace: services =>
        {
            services.AddSingleton<INodeLink>(new Link());
            services.AddSingleton<ICursorStore>(store);
        });
        var armed = new ArmedDeployment("orders", "0123456789abcdef", "job", null, new Dictionary<string, Binding>(), DateTimeOffset.UtcNow, "ann@x.test");
        MemoryDeploymentStore.At(host.StateDirectory).Save("orders", JsonSerializer.Serialize(armed, Web));
        var library = host.Services.GetRequiredService<PipelineLibrary>();
        const string Reference = "read:\n  input: sqlite:x\nsnk:\n  output: brick:n1/archive\n  from: read\n";
        await library.SaveAsync("orders", "# Orders\n" + Reference, "create", Ct);
        await library.SaveAsync("idle", Reference, "create", Ct);
        await library.SaveAsync("elsewhere", Reference.Replace("n1/archive", "n1/other"), "create", Ct);
        using var reader = host.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        reader.DefaultRequestHeaders.Authorization = new("Bearer", CoordinatorHost.Person(CoordinatorHost.Reader));

        var use = await reader.GetFromJsonAsync<JsonElement>("/api/bricks/n1/archive/usage", Web, Ct);

        Assert.Equal(
            [("idle", false, "snk:sink"), ("orders", true, "snk:sink")],
            use.GetProperty("pipelines").EnumerateArray().Select(p => (
                p.GetProperty("id").GetString(), p.GetProperty("armed").GetBoolean(),
                string.Join(",", p.GetProperty("references").EnumerateArray().Select(r => $"{r.GetProperty("alias").GetString()}:{r.GetProperty("direction").GetString()}")))));
        Assert.Equal("Orders", use.GetProperty("pipelines")[1].GetProperty("header").GetString());
        var cursor = Assert.Single(use.GetProperty("cursors").EnumerateArray());
        Assert.Equal(("orders", "snk", "42"), (cursor.GetProperty("pipeline").GetString(), cursor.GetProperty("alias").GetString(), cursor.GetProperty("value").GetString()));
        var unknown = await reader.GetFromJsonAsync<JsonElement>("/api/bricks/n1/gone/usage", Web, Ct);
        Assert.Empty(unknown.GetProperty("pipelines").EnumerateArray());
        Assert.Empty(unknown.GetProperty("cursors").EnumerateArray());
    }

    [Fact]
    public async Task A_Service_Reaches_No_Cursor()
    {
        Keep();
        var rights = _logged.Services.GetRequiredService<RightsStore>();
        rights.AddIdentity(new Identity("cron", "", "", [], Kind: IdentityKinds.Launcher, Pipelines: ["sales"]));
        using var launcher = _logged.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        launcher.DefaultRequestHeaders.Authorization = new("Bearer", CoordinatorHost.Service("cron"));

        using var api = await launcher.GetAsync(CoordinatorApi.Cursors("sales"), Ct);
        using var service = await launcher.GetAsync("/service/cursors", Ct);
        using var serviceRoute = await launcher.GetAsync("/service/library/sales/cursors", Ct);

        Assert.False(api.IsSuccessStatusCode);
        Assert.Equal(HttpStatusCode.NotFound, service.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, serviceRoute.StatusCode);
    }

    private static IReadOnlyDictionary<string, string> In(string region) => new Dictionary<string, string> { ["region"] = region };

    /// <summary>
    /// The pipeline <c>p</c> deployed on the data node <c>n</c>: its source declares <c>region</c> (<c>EU</c>, <c>US</c>, <c>APAC</c>)
    /// <c>per-value</c> and feeds the sink <c>snk</c>.
    /// </summary>
    private async Task DeployKeyedAsync()
    {
        var region = CursorRunTests.KeyingRegion with { Values = ["EU", "US", "APAC"] };
        var client = Guid.NewGuid();
        await _logged.Services.GetRequiredService<TransportR.Hub.IStateStore>().SaveClientAsync(new ClientRegistration(client, "data-n", ["crm"], null, null, DateTime.UtcNow, Subject: "node-n"));
        _logged.Services.GetRequiredService<RightsStore>().AddIdentity(new Identity("node-n", "n", "", ["crm"]));
        var announcement = new NodeAnnouncement("n", "", [], NodeRole.Data, [CursorRunTests.Source(region), CursorRunTests.Sink()], InstanceId: Guid.NewGuid(), DataPlaneClientId: client);
        _logged.Services.GetRequiredService<ReplicaRegistry>().Announce("c-1", "node-n", announcement, ["crm"], () => { });
        _logged.Services.GetRequiredService<NodeInventory>().Announced("n", "node-n", announcement, ["crm"]);
        await _logged.Services.GetRequiredService<DeploymentManager>().DeployAsync(CursorRunTests.Plan(region), "test", Ct);
    }

    private async Task<(HttpStatusCode Status, string Body)> PutAsync(HttpClient client, string route, string value, string? type = "integer")
    {
        using var response = await client.PutAsJsonAsync(route, new CursorSet(value, type), Web, Ct);
        return (response.StatusCode, await response.Content.ReadAsStringAsync(Ct));
    }

    private List<string> Entries() => _logged.Services.GetRequiredService<CursorKeeper>().Of("p")
        .Select(c => $"{(c.Key.Count == 0 ? "-" : ParameterSets.Show(c.Key))}={c.Value}").ToList();

    /// <summary>The key names the entry of each row, and the rows of two keys of one branch tell apart by it alone.</summary>
    [Fact]
    public async Task A_Listing_Gives_One_Row_Per_Key_And_Names_It()
    {
        await DeployKeyedAsync();
        var keeper = _logged.Services.GetRequiredService<CursorKeeper>();
        keeper.Set("p", "snk", In("EU"), "integer", "42", "seed@x.test");
        keeper.Set("p", "snk", In("US"), "integer", "42", "seed@x.test");
        using var reader = As(CoordinatorHost.Reader);

        var listed = await reader.GetFromJsonAsync<JsonElement>(CoordinatorApi.Cursors("p"), Web, Ct);
        var all = await reader.GetFromJsonAsync<JsonElement>("/api/cursors", Web, Ct);

        Assert.Equal(["region=EU", "region=US"], listed.EnumerateArray().Select(c => c.GetProperty("key").GetProperty("region").GetString() is { } r ? "region=" + r : ""));
        Assert.Equal(["region=EU", "region=US"], all.EnumerateArray().Select(c => "region=" + c.GetProperty("key").GetProperty("region").GetString()));
    }

    /// <summary>The key a person names is the entry that is written; the others of the branch stay as they are, and a key with no entry is created.</summary>
    [Fact]
    public async Task A_Put_Names_Its_Entry_Creates_It_When_There_Is_None_And_Leaves_The_Others()
    {
        await DeployKeyedAsync();
        var keeper = _logged.Services.GetRequiredService<CursorKeeper>();
        keeper.Set("p", "snk", In("EU"), "integer", "42", "seed@x.test");
        keeper.Set("p", "snk", In("US"), "integer", "7", "seed@x.test");
        using var designer = As(CoordinatorHost.Designer);

        var rewritten = await PutAsync(designer, CoordinatorApi.Cursor("p", "snk", In("EU")), "50");
        var created = await PutAsync(designer, CoordinatorApi.Cursor("p", "snk", In("APAC")), "9");

        Assert.Equal((HttpStatusCode.OK, HttpStatusCode.OK), (rewritten.Status, created.Status));
        Assert.Equal("APAC", JsonDocument.Parse(created.Body).RootElement.GetProperty("key").GetProperty("region").GetString());
        Assert.Equal(["region=APAC=9", "region=EU=50", "region=US=7"], Entries().Order());
        Assert.Contains(_log.Entries, e => e.Contains($"p/snk for region=APAC was set by {CoordinatorHost.Designer}: (none) -> 9"));
    }

    /// <summary>
    /// A key that is not exactly the parameters the branch's bricks declare <c>per-value</c>, with a value each lists, is refused with
    /// what is expected; so is a request without one for that cursor, and a key that cannot be judged because the pipeline is not deployed.
    /// </summary>
    [Fact]
    public async Task A_Put_That_Is_Not_The_Key_A_Run_Reads_Is_Refused_By_Name_And_Writes_Nothing()
    {
        await DeployKeyedAsync();
        _logged.Services.GetRequiredService<CursorKeeper>().Set("p", "snk", In("EU"), "integer", "42", "seed@x.test");
        using var designer = As(CoordinatorHost.Designer);
        var route = CoordinatorApi.Cursor("p", "snk");

        var unknownName = await PutAsync(designer, route + "?zone=EU", "1");
        var extra = await PutAsync(designer, route + "?region=EU&zone=1", "1");
        var outside = await PutAsync(designer, route + "?region=ASIA", "1");
        var none = await PutAsync(designer, route, "1");
        var undeployed = await PutAsync(designer, CoordinatorApi.Cursor("sales", "snk") + "?region=EU", "1");

        Assert.All(new[] { unknownName, extra, outside, none, undeployed }, r => Assert.Equal(HttpStatusCode.Conflict, r.Status));
        Assert.Contains("keyed by region", unknownName.Body);
        Assert.Contains("region takes EU, US, APAC", unknownName.Body);
        Assert.Contains("keyed by region", extra.Body);
        Assert.Contains("'ASIA' is no value of region", outside.Body);
        Assert.Contains("region takes EU, US, APAC", outside.Body);
        Assert.Contains("keyed by region: name the entry to set (?region=…)", none.Body);
        Assert.Contains("cannot be known now: 'sales' is not deployed", undeployed.Body);
        Assert.Equal(["region=EU=42"], Entries());
        Assert.Empty(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales"));
    }

    /// <summary>A key is refused with the true reason when the names cannot be known: a brick of the branch whose node is gone is named.</summary>
    [Fact]
    public async Task A_Put_Names_The_Brick_Whose_Node_Is_Offline_When_The_Key_Cannot_Be_Known()
    {
        await DeployKeyedAsync();
        _logged.Services.GetRequiredService<ReplicaRegistry>().Disconnected("c-1");
        using var designer = As(CoordinatorHost.Designer);

        var refused = await PutAsync(designer, CoordinatorApi.Cursor("p", "snk", In("EU")), "5");

        Assert.Equal(HttpStatusCode.Conflict, refused.Status);
        Assert.Contains("the brick 'n/snk' is offline", refused.Body);
        Assert.Empty(Entries());
    }

    /// <summary>A cursor no parameter keys has no key to give, and where the names cannot be known an entry already keyed says them.</summary>
    [Fact]
    public async Task A_Put_With_No_Key_Keeps_Its_Meaning_Where_No_Entry_Is_Keyed_And_Names_The_Names_Where_One_Is()
    {
        var keeper = _logged.Services.GetRequiredService<CursorKeeper>();
        using var designer = As(CoordinatorHost.Designer);

        var plain = await PutAsync(designer, CoordinatorApi.Cursor("sales", "snk"), "5");
        keeper.Set("sales", "other", In("EU"), "integer", "1", "seed@x.test");
        var keyed = await PutAsync(designer, CoordinatorApi.Cursor("sales", "other"), "5");

        Assert.Equal(HttpStatusCode.OK, plain.Status);
        Assert.Equal(HttpStatusCode.Conflict, keyed.Status);
        Assert.Contains("keyed by region: name the entry to set (?region=…).", keyed.Body);
        Assert.Equal("1", Assert.Single(keeper.Of("sales"), c => c.Alias == "other").Value);
    }

    /// <summary>A name that is no parameter's, a name given twice and a value that is empty are told as a request, not as the cursor's state.</summary>
    [Fact]
    public async Task A_Key_That_Is_Not_Well_Formed_Is_A_Bad_Request_That_Names_It()
    {
        using var designer = As(CoordinatorHost.Designer);
        var route = CoordinatorApi.Cursor("p", "snk");

        var badName = await PutAsync(designer, route + "?re%20gion=EU", "1");
        var twice = await PutAsync(designer, route + "?region=EU&region=US", "1");
        var empty = await PutAsync(designer, route + "?region=", "1");
        using var deleted = await designer.DeleteAsync(route + "?region=EU&region=US", Ct);

        Assert.All(new[] { badName, twice, empty }, r => Assert.Equal(HttpStatusCode.BadRequest, r.Status));
        Assert.Contains("'re gion' is no parameter name", badName.Body);
        Assert.Contains("'region' is given 2 times", twice.Body);
        Assert.Contains("'region' has no value", empty.Body);
        Assert.Equal(HttpStatusCode.BadRequest, deleted.StatusCode);
    }

    /// <summary>A delete of a key forgets that entry alone and says so when there is none; a delete with no key forgets the whole alias.</summary>
    [Fact]
    public async Task A_Delete_Forgets_The_Entry_Of_Its_Key_Or_Every_Entry_When_It_Names_None()
    {
        await DeployKeyedAsync();
        var keeper = _logged.Services.GetRequiredService<CursorKeeper>();
        keeper.Set("p", "snk", In("EU"), "integer", "42", "seed@x.test");
        keeper.Set("p", "snk", In("US"), "integer", "7", "seed@x.test");
        using var designer = As(CoordinatorHost.Designer);

        using var one = await designer.DeleteAsync(CoordinatorApi.Cursor("p", "snk", In("EU")), Ct);
        using var missing = await designer.DeleteAsync(CoordinatorApi.Cursor("p", "snk", In("APAC")), Ct);
        var afterOne = Entries();
        using var all = await designer.DeleteAsync(CoordinatorApi.Cursor("p", "snk"), Ct);

        Assert.Equal((HttpStatusCode.NoContent, HttpStatusCode.NotFound, HttpStatusCode.NoContent), (one.StatusCode, missing.StatusCode, all.StatusCode));
        Assert.Contains("with region=APAC", await missing.Content.ReadAsStringAsync(Ct));
        Assert.Equal(["region=US=7"], afterOne);
        Assert.Empty(Entries());
    }

    /// <summary>An entry that moves is told with its key, so a page reads the one that changed.</summary>
    [Fact]
    public async Task The_Cursors_Event_Names_The_Key_Of_The_Entry_That_Moved()
    {
        await DeployKeyedAsync();
        _logged.Services.GetRequiredService<CursorKeeper>().Set("p", "snk", In("EU"), "integer", "42", "seed@x.test");
        using var designer = As(CoordinatorHost.Designer);

        await PutAsync(designer, CoordinatorApi.Cursor("p", "snk", In("EU")), "50");
        using var reset = await designer.DeleteAsync(CoordinatorApi.Cursor("p", "snk"), Ct);

        var (backlog, _, unsubscribe) = _logged.Services.GetRequiredService<EventBus>().Subscribe();
        unsubscribe();
        var events = backlog.Where(e => e.Type == "cursors").Select(e => JsonSerializer.SerializeToElement(e.Data, Web)).ToList();
        Assert.Equal(2, events.Count);
        Assert.Equal(("p", "snk", "EU"), (events[0].GetProperty("pipeline").GetString(), events[0].GetProperty("alias").GetString(), events[0].GetProperty("key").GetProperty("region").GetString()));
        Assert.Empty(events[1].GetProperty("key").EnumerateObject());
    }
}
