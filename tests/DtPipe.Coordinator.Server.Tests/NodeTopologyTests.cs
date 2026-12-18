using System.Net.Http.Json;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Jobs.Coordinator;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using DtPipe.Tests.Shared;

namespace DtPipe.Coordinator.Server.Tests;

public sealed class NodeTopologyTests : IDisposable
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly CoordinatorHost _host = new(check: _ => new DesignCheck(true, null));
    private readonly HttpClient _admin;

    public NodeTopologyTests()
    {
        _admin = _host.Bearer(CoordinatorHost.Person(CoordinatorHost.Admin));
        _admin.DefaultRequestHeaders.Add(CoordinatorApi.CsrfHeader, "1");
    }

    public void Dispose()
    {
        _admin.Dispose();
        _host.Dispose();
    }

    private sealed record IdentityBody(string ClientId, string Name, string Description, string[] Groups, bool Enabled, bool Runner = false);

    private async Task SetupNodesAsync()
    {
        foreach (var id in new[]
        {
            new IdentityBody("a", "node-a", "A", ["crm"], true),
            new IdentityBody("b", "node-b", "B", ["dw"], true),
            new IdentityBody("r", "runner", "R", ["run"], true, Runner: true),
        })
        {
            using var res = await _admin.PostAsJsonAsync("/api/rights/identities", id, Web, Ct);
            res.EnsureSuccessStatusCode();
        }
        using var matrix = await _admin.PutAsJsonAsync("/api/rights/matrix", new { matrix = new Dictionary<string, string[]> { ["crm"] = ["dw"] } }, Web, Ct);
        matrix.EnsureSuccessStatusCode();

        var inventory = _host.Services.GetRequiredService<NodeInventory>();
        var srcA = TestBricks.Announced("users", BrickKind.Source, """{"input":"sqlite:a"}""", "Users");
        var snkA = TestBricks.Announced("feedback", BrickKind.Sink, """{"output":"sqlite:a"}""", "Feedback");
        var snkB = TestBricks.Announced("users_out", BrickKind.Sink, """{"output":"sqlite:b"}""", "Users Out");
        var srcB = TestBricks.Announced("scores", BrickKind.Source, """{"input":"sqlite:b"}""", "Scores");

        inventory.Announced("node-a", "a", new NodeAnnouncement("node-a", "", [], NodeRole.Data, [srcA, snkA]), ["crm"]);
        inventory.Announced("node-b", "b", new NodeAnnouncement("node-b", "", [], NodeRole.Data, [snkB, srcB]), ["dw"]);
        inventory.Announced("runner", "r", new NodeAnnouncement("runner", "", [], NodeRole.Runner, []), ["run"]);
    }

    [Fact]
    public async Task Topology_Aggregates_Direct_Runner_And_Bidirectional_Links()
    {
        await SetupNodesAsync();
        var library = _host.Services.GetRequiredService<PipelineLibrary>();
        var bus = _host.Services.GetRequiredService<EventBus>();

        await library.SaveAsync("direct-sync", "src:\n  input: brick:node-a/users\nsnk:\n  from: src\n  output: brick:node-b/users_out\n", "save", Ct);
        await library.SaveAsync("sql-sync", "src:\n  input: brick:node-a/users\nmid:\n  from: src\n  transformers:\n    - type: null\nsnk:\n  from: mid\n  output: brick:node-b/users_out\n", "save", Ct);
        await library.SaveAsync("reverse-sync", "src:\n  input: brick:node-b/scores\nsnk:\n  from: src\n  output: brick:node-a/feedback\n", "save", Ct);
        bus.Publish("library", new { });

        var view = await _admin.GetFromJsonAsync<NodeTopologyView>("/api/nodes/topology", Web, Ct);
        Assert.NotNull(view);

        var ab = Assert.Single(view.Edges, e => e.From == "node-a" && e.To == "node-b");
        Assert.True(ab.MatrixAllowed);
        Assert.Equal(2, ab.Pipelines.Count);
        Assert.False(ab.Pipelines.Single(p => p.Id == "direct-sync").ViaRunner);
        Assert.True(ab.Pipelines.Single(p => p.Id == "sql-sync").ViaRunner);

        var ba = Assert.Single(view.Edges, e => e.From == "node-b" && e.To == "node-a");
        Assert.False(ba.MatrixAllowed);
        Assert.Single(ba.Pipelines);

        Assert.Contains(view.MatrixEdges, m => m.From == "node-a" && m.To == "node-b");
        Assert.DoesNotContain(view.MatrixEdges, m => m.From == "node-b" && m.To == "node-a");

        // Allowing dw -> crm invalidates the topology cache on rights event
        using var allow = await _admin.PostAsJsonAsync("/api/rights/matrix/edges", new { edges = new[] { new { from = "dw", to = "crm" } } }, Web, Ct);
        allow.EnsureSuccessStatusCode();

        var refreshed = await _admin.GetFromJsonAsync<NodeTopologyView>("/api/nodes/topology", Web, Ct);
        Assert.NotNull(refreshed);
        Assert.True(refreshed.Edges.Single(e => e.From == "node-b" && e.To == "node-a").MatrixAllowed);
        Assert.Contains(refreshed.MatrixEdges, m => m.From == "node-b" && m.To == "node-a");
    }
}
