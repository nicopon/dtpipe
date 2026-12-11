using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Jobs.Coordinator;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// What editing an identity does to the hosts that carry it: the rights route drops the control connection of every
/// replica of the node when its identity can no longer be what they announced.
/// </summary>
public sealed class RightsRoutesTests : IDisposable
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly CoordinatorHost _host = new();
    private readonly HttpClient _admin;
    private int _aborts;

    public RightsRoutesTests()
    {
        _admin = _host.Bearer(CoordinatorHost.Person(CoordinatorHost.Admin));
        _admin.DefaultRequestHeaders.Add(CoordinatorApi.CsrfHeader, "1");
    }

    public void Dispose()
    {
        _admin.Dispose();
        _host.Dispose();
    }

    private sealed record IdentityBody(string ClientId, string Name, string Description, string[] Groups, bool Enabled);

    private Task<HttpResponseMessage> Put(IdentityBody body) =>
        _admin.PutAsJsonAsync($"/api/rights/identities/{body.ClientId}", body, Web, Ct);

    /// <summary>An identity <c>a</c> for the node <c>node-a</c>, announced by one replica whose connection counts how often it is dropped.</summary>
    private async Task<IdentityBody> AnIdentityWithAReplicaAsync(bool enabled = true)
    {
        var identity = new IdentityBody("a", "node-a", "A", ["crm"], enabled);
        using var created = await _admin.PostAsJsonAsync("/api/rights/identities", identity, Web, Ct);
        created.EnsureSuccessStatusCode();
        _host.Services.GetRequiredService<ReplicaRegistry>().Announce(
            "c1", "a", new NodeAnnouncement("node-a", "", [], NodeRole.Data, []), identity.Groups, () => Interlocked.Increment(ref _aborts));
        return identity;
    }

    [Fact]
    public async Task A_Store_That_Is_Down_Answers_503_To_A_Change_And_The_Rights_Are_Still_Read()
    {
        var identity = await AnIdentityWithAReplicaAsync();
        _host.Rights.Down = true;

        using var edit = await Put(identity with { Groups = ["crm", "sales"] });
        using var matrix = await _admin.PutAsJsonAsync("/api/rights/matrix", new { matrix = new Dictionary<string, string[]> { ["crm"] = ["crm"] } }, Web, Ct);
        using var read = await _admin.GetAsync("/api/rights", Ct);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, edit.StatusCode);
        Assert.Contains("\"error\"", await edit.Content.ReadAsStringAsync(Ct));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, matrix.StatusCode);
        Assert.Equal(HttpStatusCode.OK, read.StatusCode);
        Assert.Equal(["crm"], _host.Services.GetRequiredService<RightsStore>().Find("a")!.Groups);
        Assert.Equal(0, _aborts);
        _host.Rights.Down = false;
        using var again = await Put(identity with { Groups = ["crm", "sales"] });
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
    }

    [Fact]
    public async Task A_Store_That_Is_Down_Answers_503_To_Setting_A_Host_Aside_And_The_Host_Keeps_Waiting()
    {
        var queue = _host.Services.GetRequiredService<EnrollmentQueue>();
        queue.Propose("stranger", new NodeAnnouncement("proposed", "", [], NodeRole.Data, []), new Dictionary<string, string>());
        _host.IgnoredHosts.Down = true;

        using var refused = await _admin.PostAsync("/api/rights/pending/stranger/ignore", null, Ct);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, refused.StatusCode);
        Assert.Single(queue.List());
        _host.IgnoredHosts.Down = false;
        using var done = await _admin.PostAsync("/api/rights/pending/stranger/ignore", null, Ct);
        Assert.Equal(HttpStatusCode.OK, done.StatusCode);
        Assert.Empty(queue.List());
    }

    [Fact]
    public async Task Disabling_An_Identity_Drops_The_Control_Connection_Of_Its_Replicas()
    {
        var identity = await AnIdentityWithAReplicaAsync();

        using var response = await Put(identity with { Enabled = false });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(1, _aborts);
    }

    [Fact]
    public async Task An_Edit_That_Leaves_The_Identity_Enabled_And_Its_Name_And_Groups_Alone_Drops_Nothing()
    {
        var identity = await AnIdentityWithAReplicaAsync();

        using var response = await Put(identity with { Description = "described again" });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(0, _aborts);
    }

    [Fact]
    public async Task An_Admin_Adds_A_Monitor_Which_Has_No_Group_And_Is_Never_Connected()
    {
        using var created = await _admin.PostAsJsonAsync("/api/rights/identities",
            new { clientId = "watch", description = "Reads /health", groups = new[] { "crm" }, kind = "monitor" }, Web, Ct);
        created.EnsureSuccessStatusCode();
        using var refused = await _admin.PostAsJsonAsync("/api/rights/identities", new { clientId = "odd", name = "odd", groups = new[] { "crm" }, kind = "scheduler" }, Web, Ct);

        var rights = await _admin.GetFromJsonAsync<JsonElement>("/api/rights", Web, Ct);
        var monitor = rights.GetProperty("identities").EnumerateArray().Single(i => i.GetProperty("clientId").GetString() == "watch");

        Assert.Equal("monitor", monitor.GetProperty("kind").GetString());
        Assert.Equal(0, monitor.GetProperty("groups").GetArrayLength());
        Assert.False(monitor.GetProperty("connected").GetBoolean());
        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
    }

    [Fact]
    public async Task The_Flow_Matrix_Names_The_Groups_Of_The_Runners_To_A_Reader()
    {
        using var runner = await _admin.PostAsJsonAsync("/api/rights/identities",
            new { clientId = "run", name = "run", groups = new[] { "zeta-run", "alpha-run" }, runner = true }, Web, Ct);
        runner.EnsureSuccessStatusCode();
        using var data = await _admin.PostAsJsonAsync("/api/rights/identities", new { clientId = "crm", name = "crm", groups = new[] { "crm" } }, Web, Ct);
        data.EnsureSuccessStatusCode();
        using var reader = _host.Bearer(CoordinatorHost.Person(CoordinatorHost.Reader));

        var matrix = await reader.GetFromJsonAsync<JsonElement>("/api/flow-matrix", Web, Ct);

        Assert.Equal(["alpha-run", "zeta-run"], matrix.GetProperty("runnerGroups").EnumerateArray().Select(g => g.GetString()));
        Assert.Equal(JsonValueKind.Object, matrix.GetProperty("groups").ValueKind);
    }

    [Fact]
    public async Task An_Admin_Adds_A_Launcher_With_Its_Pipelines_And_Edits_Them()
    {
        using var created = await _admin.PostAsJsonAsync("/api/rights/identities",
            new { clientId = "cron", groups = new[] { "crm" }, kind = "launcher", pipelines = new[] { "sales", "crm-copy" } }, Web, Ct);
        created.EnsureSuccessStatusCode();
        using var edited = await _admin.PutAsJsonAsync("/api/rights/identities/cron", new { pipelines = new[] { "sales" } }, Web, Ct);
        edited.EnsureSuccessStatusCode();
        using var refused = await _admin.PutAsJsonAsync("/api/rights/identities/cron", new { pipelines = new[] { "Not A Pipeline" } }, Web, Ct);

        var rights = await _admin.GetFromJsonAsync<JsonElement>("/api/rights", Web, Ct);
        var cron = rights.GetProperty("identities").EnumerateArray().Single(i => i.GetProperty("clientId").GetString() == "cron");

        Assert.Equal("launcher", cron.GetProperty("kind").GetString());
        Assert.Equal(0, cron.GetProperty("groups").GetArrayLength());
        Assert.Equal(["sales"], cron.GetProperty("pipelines").EnumerateArray().Select(p => p.GetString()));
        Assert.False(cron.GetProperty("connected").GetBoolean());
        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
    }

    /// <summary>The identity <c>a</c> as the rights hold it now, read back through the route the page reads.</summary>
    private async Task<JsonElement> StoredAsync()
    {
        var rights = await _admin.GetFromJsonAsync<JsonElement>("/api/rights", Web, Ct);
        return rights.GetProperty("identities").EnumerateArray().Single(i => i.GetProperty("clientId").GetString() == "a");
    }

    /// <summary>The edit of <c>a</c> that sends every field of <paramref name="body"/> but <paramref name="omitted"/>.</summary>
    private Task<HttpResponseMessage> PutWithout(string omitted, IdentityBody body)
    {
        var fields = new Dictionary<string, object>
        {
            ["clientId"] = body.ClientId, ["name"] = body.Name, ["description"] = body.Description, ["groups"] = body.Groups, ["enabled"] = body.Enabled,
        };
        fields.Remove(omitted);
        return _admin.PutAsJsonAsync("/api/rights/identities/a", fields, Web, Ct);
    }

    /// <summary>An edit says what it changes: a field it leaves out stays as the identity has it, and the omission neither enables, renames, empties nor refuses.</summary>
    [Fact]
    public async Task An_Edit_That_Omits_Enabled_Leaves_A_Disabled_Identity_Disabled()
    {
        var identity = await AnIdentityWithAReplicaAsync(enabled: false);

        using var response = await PutWithout("enabled", identity with { Description = "described again" });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var stored = await StoredAsync();
        Assert.False(stored.GetProperty("enabled").GetBoolean());
        Assert.Equal("described again", stored.GetProperty("description").GetString());
    }

    [Fact]
    public async Task An_Edit_That_Omits_Enabled_Leaves_An_Enabled_Identity_Enabled_And_Drops_Nothing()
    {
        var identity = await AnIdentityWithAReplicaAsync();

        using var response = await PutWithout("enabled", identity with { Description = "described again" });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True((await StoredAsync()).GetProperty("enabled").GetBoolean());
        Assert.Equal(0, _aborts);
    }

    [Fact]
    public async Task An_Edit_That_Omits_The_Name_Keeps_It_And_Drops_Nothing()
    {
        var identity = await AnIdentityWithAReplicaAsync();

        using var response = await PutWithout("name", identity with { Description = "described again" });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("node-a", (await StoredAsync()).GetProperty("name").GetString());
        Assert.Equal(0, _aborts);
    }

    [Fact]
    public async Task An_Edit_That_Omits_The_Description_Keeps_It()
    {
        var identity = await AnIdentityWithAReplicaAsync();

        using var response = await PutWithout("description", identity);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("A", (await StoredAsync()).GetProperty("description").GetString());
    }

    [Fact]
    public async Task An_Edit_That_Omits_The_Groups_Keeps_Them_And_Drops_Nothing()
    {
        var identity = await AnIdentityWithAReplicaAsync();

        using var response = await PutWithout("groups", identity with { Description = "described again" });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(["crm"], (await StoredAsync()).GetProperty("groups").EnumerateArray().Select(g => g.GetString()));
        Assert.Equal(0, _aborts);
    }

    [Fact]
    public async Task Enabling_An_Identity_Drops_Nothing()
    {
        var identity = await AnIdentityWithAReplicaAsync(enabled: false);

        using var response = await Put(identity with { Enabled = true });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(0, _aborts);
    }
}
