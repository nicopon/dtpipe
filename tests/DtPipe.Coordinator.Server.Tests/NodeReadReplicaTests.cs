using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Nodes;
using Microsoft.AspNetCore.SignalR;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// Which replica of a node a read is sent to while the node is being updated, and what becomes of a read whose replica went away: a
/// replica that arrived with the brick that is shown answers for it, and a read left without an answer is asked once more of another.
/// </summary>
public sealed class NodeReadReplicaTests
{
    /// <summary>One connection per replica, each answering as the test says; the calls are noted in their order.</summary>
    private sealed class Channel : IHubContext<NodeChannelHub>, IHubClients
    {
        public Dictionary<string, Func<BrickSample>> Replicas { get; } = [];
        public List<string> Asked { get; } = [];

        private sealed class Connection(Channel channel, string id) : ISingleClientProxy
        {
            public Task SendCoreAsync(string method, object?[] args, CancellationToken cancellationToken = default) => throw new NotSupportedException();

            public async Task<T> InvokeCoreAsync<T>(string method, object?[] args, CancellationToken cancellationToken = default)
            {
                await Task.Yield();
                lock (channel.Asked) channel.Asked.Add(id);
                return (T)(object)channel.Replicas[id]();
            }
        }

        IHubClients IHubContext<NodeChannelHub>.Clients => this;
        IGroupManager IHubContext<NodeChannelHub>.Groups => throw new NotSupportedException();
        public ISingleClientProxy Client(string connectionId) => new Connection(this, connectionId);
        IClientProxy IHubClients<IClientProxy>.Client(string connectionId) => new Connection(this, connectionId);
        public IClientProxy All => throw new NotSupportedException();
        public IClientProxy AllExcept(IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        public IClientProxy Clients(IReadOnlyList<string> connectionIds) => throw new NotSupportedException();
        public IClientProxy Group(string groupName) => throw new NotSupportedException();
        public IClientProxy GroupExcept(string groupName, IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        public IClientProxy Groups(IReadOnlyList<string> groupNames) => throw new NotSupportedException();
        public IClientProxy User(string userId) => throw new NotSupportedException();
        public IClientProxy Users(IReadOnlyList<string> userIds) => throw new NotSupportedException();
    }

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    private readonly ReplicaRegistry _registry = new();
    private readonly NodeInventory _inventory;
    private readonly Channel _channel = new();
    private readonly NodeRequests _requests;

    public NodeReadReplicaTests()
    {
        _inventory = new NodeInventory(_registry);
        _requests = new NodeRequests(_inventory, _channel, readsPerReplica: 1);
    }

    private ReplicaKey Announce(string connection, string version, Func<BrickSample> answer, params string[] capabilities)
    {
        var announcement = new NodeAnnouncement("node-a", "", [], NodeRole.Data,
            [new BrickInfo("orders", BrickKind.Source, "Orders", "", version)], capabilities, InstanceId: Guid.NewGuid());
        _channel.Replicas[connection] = answer;
        var key = _registry.Announce(connection, "node-a", announcement, ["crm"], () => { });
        _inventory.Announced("node-a", "node-a", announcement, ["crm"]);
        return key;
    }

    private Task<BrickSample> ReadAsync() => _requests.AskAsync<BrickSample>("node-a", NodeChannel.SampleBrick, ["orders", 1], Bound, TestContext.Current.CancellationToken);

    private static BrickSample Answer(string error) => new(null, error);

    [Fact]
    public async Task A_Brick_Shown_By_An_Updated_Replica_Is_Never_Read_On_The_One_It_Replaces()
    {
        Announce("old", "v1", () => Answer("node-a offers no source brick 'orders'."), NodeAnnouncement.BrickTexts);
        Announce("new", "v2", () => Answer("read"));
        // The updated replica is the busier of the two.
        _registry.TryReserve("run", [("f", "node-a")], (r, _) => r.ConnectionId == "new");

        Assert.Equal("v2", Assert.Single(Assert.Single(_inventory.Snapshot()).Bricks).Version);
        for (var i = 0; i < 3; i++) Assert.Equal("read", (await ReadAsync()).Error);
        Assert.Equal(["new", "new", "new"], _channel.Asked);

        // So is the text of a brick, whatever the replica on its way out offers.
        var refused = await Assert.ThrowsAsync<ConflictException>(() =>
            _requests.ReadBrickTextAsync("node-a", "orders", Bound, TestContext.Current.CancellationToken));
        Assert.Contains("does not send the text of its bricks", refused.Message);
        Assert.Equal(3, _channel.Asked.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_Read_Without_An_Answer_Is_Asked_Of_Another_Replica(bool connectionLost)
    {
        Announce("staying", "v1", () => Answer("read"));
        // The last arrived of two idle replicas is asked first.
        Announce("stopping", "v1", () => throw (connectionLost ? new IOException("Connection 'stopping' disconnected.") : new HubException("node-a is stopping: it answers no read.")));

        Assert.Equal("read", (await ReadAsync()).Error);

        Assert.Equal(["stopping", "staying"], _channel.Asked);
        // Both places were given back: the same two are asked again, in the same order.
        Assert.Equal("read", (await ReadAsync()).Error);
        Assert.Equal(["stopping", "staying", "stopping", "staying"], _channel.Asked);
    }

    [Fact]
    public async Task A_Read_Is_Asked_Twice_At_Most_And_Says_Which_Replica_Did_Not_Answer()
    {
        var alone = Announce("c1", "v1", () => throw new IOException("lost"));
        var refused = await Assert.ThrowsAnyAsync<ConflictException>(ReadAsync);
        Assert.Contains($"node-a did not answer: the connection of its replica {alone.Short} was lost", refused.Message);
        Assert.Equal(["c1"], _channel.Asked);

        // A replica that offers other bricks is no other replica for this read.
        Announce("c2", "v2", () => throw new IOException("lost"));
        await Assert.ThrowsAnyAsync<ConflictException>(ReadAsync);
        Assert.Equal(["c1", "c2"], _channel.Asked);

        Announce("c3", "v2", () => throw new IOException("lost"));
        var second = Announce("c4", "v2", () => throw new IOException("lost"));
        _channel.Asked.Clear();
        refused = await Assert.ThrowsAnyAsync<ConflictException>(ReadAsync);
        Assert.Equal(2, _channel.Asked.Distinct().Count());
        Assert.Equal(2, _channel.Asked.Count);
        Assert.Equal("c4", _channel.Asked[0]);
        Assert.DoesNotContain(second.Short, refused.Message);
    }

    [Fact]
    public async Task A_Read_That_Failed_On_Its_Replica_Is_An_Answer_And_Is_Not_Asked_Again()
    {
        Announce("c1", "v1", () => Answer("read"));
        Announce("c2", "v1", () => Answer("no such table: orders"));

        Assert.Equal("no such table: orders", (await ReadAsync()).Error);
        Assert.Equal(["c2"], _channel.Asked);
    }
}
