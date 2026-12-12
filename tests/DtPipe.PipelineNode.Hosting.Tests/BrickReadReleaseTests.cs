using System.Collections.Concurrent;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Nodes;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A brick read crosses the node channel whatever the release of the replica that answers it: a read with no value is the request
/// every host answers, and a read with values goes to its extension on a replica that names it, or is refused by the node's name
/// on one that does not. The replica is a SignalR client that registers the handlers of its release, as a node host does.
/// </summary>
public sealed class BrickReadReleaseTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_Replica_Of_An_Earlier_Release_Answers_A_Read_Without_Values_And_One_With_Values_Is_Refused_By_The_Node()
    {
        await WithReplicaAsync(extends: false, async (nodes, asked) =>
        {
            var preview = await nodes.ReadBrickAsync<BrickPreview>("edge", NodeChannel.PreviewBrick, "orders", 5, null, Bound, Ct);
            var sample = await nodes.ReadBrickAsync<BrickSample>("edge", NodeChannel.SampleBrick, "orders", 1, new Dictionary<string, string>(), Bound, Ct);

            Assert.Equal("id\n1\n", preview.Csv);
            Assert.Equal([1, 2, 3], sample.Arrow);
            var refused = await Assert.ThrowsAsync<ConflictException>(() =>
                nodes.ReadBrickAsync<BrickPreview>("edge", NodeChannel.PreviewBrick, "orders", 5, new Dictionary<string, string> { ["region"] = "EU" }, Bound, Ct));
            Assert.Contains("edge", refused.Message, StringComparison.Ordinal);
            Assert.Contains("dtpipe 1.21.0", refused.Message, StringComparison.Ordinal);
            Assert.Equal(["PreviewBrick orders 5", "SampleBrick orders 1"], asked);
        });
    }

    [Fact]
    public async Task A_Read_With_Values_Goes_To_The_Extension_The_Replica_Names_And_One_Without_To_The_Request_Every_Host_Answers()
    {
        await WithReplicaAsync(extends: true, async (nodes, asked) =>
        {
            await nodes.ReadBrickAsync<BrickSample>("edge", NodeChannel.SampleBrick, "orders", 1, new Dictionary<string, string> { ["region"] = "US" }, Bound, Ct);
            await nodes.ReadBrickAsync<BrickPreview>("edge", NodeChannel.PreviewBrick, "orders", 5, null, Bound, Ct);

            Assert.Equal(["SampleBrickWithValues orders 1 region=US", "PreviewBrick orders 5"], asked);
        });
    }

    [Fact]
    public async Task A_Sample_Up_To_MaxSampleBytes_Crosses_The_Node_Channel()
    {
        var payload = new byte[NodeChannel.MaxSampleBytes];
        for (var i = 0; i < payload.Length; i++) payload[i] = (byte)(i % 251);
        var contract = "{\"hash\":\"0123456789abcdef\",\"padding\":\"" + new string('a', 8 * 1024) + "\"}";

        await WithReplicaAsync(extends: true, async (nodes, _) =>
        {
            var sample = await nodes.ReadBrickAsync<BrickSample>("edge", NodeChannel.SampleBrick, "orders", 100, null, Bound, Ct);

            Assert.Null(sample.Error);
            Assert.Equal(payload, sample.Arrow);
            Assert.Equal(contract, sample.Contract);
        }, () => new BrickSample(payload, null, contract));
    }

    /// <summary>
    /// A coordinator with the identity <c>edge</c>, and a replica of it that announces one source brick and registers the two reads every
    /// host answers, plus their extensions when <paramref name="extends"/>, which it then names in its announcement. Each call the replica
    /// receives is noted in the order it arrives.
    /// </summary>
    private static async Task WithReplicaAsync(bool extends, Func<NodeRequests, IEnumerable<string>, Task> act, Func<BrickSample>? sampleResult = null)
    {
        var port = KestrelCoordinator.FreePort();
        var url = $"http://127.0.0.1:{port}";
        var state = Path.Combine(Path.GetTempPath(), "brick-read-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var coordinator = new KestrelCoordinator(url, state);
            coordinator.UseKestrel(port);
            coordinator.StartServer();
            var rights = coordinator.Services.GetRequiredService<RightsStore>();
            rights.AddIdentity(new Identity("edge", "edge", "", ["crm"]) { Auth = new IdentityAuth(AuthModes.Key, []) });
            var (key, _) = rights.AddKey("edge", null, null);
            using var tokens = new OidcTokenClient(new NodeOidcOptions { Authority = url, ClientSecret = key.Reveal() }, "edge", url);
            var token = await tokens.GetAsync();

            var asked = new ConcurrentQueue<string>();
            await using var replica = new HubConnectionBuilder()
                .WithUrl(url + NodeChannel.Path, o => o.AccessTokenProvider = () => Task.FromResult<string?>(token))
                .Build();
            replica.On<string, int, BrickPreview>(NodeChannel.PreviewBrick, (id, rows) =>
            {
                asked.Enqueue($"{NodeChannel.PreviewBrick} {id} {rows}");
                return Task.FromResult(new BrickPreview("id\n1\n", null));
            });
            replica.On<string, int, BrickSample>(NodeChannel.SampleBrick, (id, rows) =>
            {
                asked.Enqueue($"{NodeChannel.SampleBrick} {id} {rows}");
                return Task.FromResult(sampleResult?.Invoke() ?? new BrickSample([1, 2, 3], null));
            });
            if (extends)
            {
                replica.On<string, int, IReadOnlyDictionary<string, string>?, BrickPreview>(NodeChannel.PreviewBrickWithValues, (id, rows, values) =>
                {
                    asked.Enqueue($"{NodeChannel.PreviewBrickWithValues} {id} {rows} {Shown(values)}");
                    return Task.FromResult(new BrickPreview("id\n1\n", null));
                });
                replica.On<string, int, IReadOnlyDictionary<string, string>?, BrickSample>(NodeChannel.SampleBrickWithValues, (id, rows, values) =>
                {
                    asked.Enqueue($"{NodeChannel.SampleBrickWithValues} {id} {rows} {Shown(values)}");
                    return Task.FromResult(new BrickSample([1, 2, 3], null));
                });
            }
            await replica.StartAsync(Ct);
            await replica.InvokeAsync(NodeChannel.Announce, new NodeAnnouncement(
                "edge", "", [], NodeRole.Data, [new BrickInfo("orders", BrickKind.Source, "Orders", "", "v1")],
                Capabilities: extends ? [NodeChannel.PreviewBrickWithValues, NodeChannel.SampleBrickWithValues] : [],
                DtpipeVersion: extends ? "1.22.0" : "1.21.0", InstanceId: Guid.NewGuid()), Ct);

            await act(coordinator.Services.GetRequiredService<NodeRequests>(), asked);
        }
        finally
        {
            if (Directory.Exists(state)) Directory.Delete(state, recursive: true);
        }
    }

    private static string Shown(IReadOnlyDictionary<string, string>? values) =>
        string.Join(",", (values ?? new Dictionary<string, string>()).OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value}"));
}
