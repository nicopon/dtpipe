using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Nodes;
using Microsoft.AspNetCore.SignalR;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// A replica is sent as many reads at a time as the coordinator allows, and a read waiting for its place has not been sent: its
/// bound starts when it is, so a queue of reads never spends the time a node needs to answer them.
/// </summary>
public sealed class NodeReadQueueTests
{
    /// <summary>Answers each call after a delay and notes how many were in flight at once.</summary>
    private sealed class SlowReplica(TimeSpan delay) : ISingleClientProxy
    {
        private int _inFlight;
        public int Peak { get; private set; }

        public Task SendCoreAsync(string method, object?[] args, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public async Task<T> InvokeCoreAsync<T>(string method, object?[] args, CancellationToken cancellationToken = default)
        {
            lock (this) Peak = Math.Max(Peak, ++_inFlight);
            try { await Task.Delay(delay, cancellationToken); }
            finally { lock (this) _inFlight--; }
            return default!;
        }
    }

    private sealed class SlowHub(ISingleClientProxy replica) : IHubContext<NodeChannelHub>
    {
        public IHubClients Clients { get; } = new SingleClient(replica);
        public IGroupManager Groups => throw new NotSupportedException();
    }

    private sealed class SingleClient(ISingleClientProxy replica) : IHubClients
    {
        public ISingleClientProxy Client(string connectionId) => replica;
        IClientProxy IHubClients<IClientProxy>.Client(string connectionId) => replica;
        public IClientProxy All => throw new NotSupportedException();
        public IClientProxy AllExcept(IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        public IClientProxy Clients(IReadOnlyList<string> connectionIds) => throw new NotSupportedException();
        public IClientProxy Group(string groupName) => throw new NotSupportedException();
        public IClientProxy GroupExcept(string groupName, IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        public IClientProxy Groups(IReadOnlyList<string> groupNames) => throw new NotSupportedException();
        public IClientProxy User(string userId) => throw new NotSupportedException();
        public IClientProxy Users(IReadOnlyList<string> userIds) => throw new NotSupportedException();
    }

    [Fact]
    public async Task A_Read_Queued_At_The_Coordinator_Starts_Its_Bound_When_Sent()
    {
        var registry = new ReplicaRegistry();
        var inventory = new NodeInventory(registry);
        var announcement = new NodeAnnouncement("node-a", "", [], NodeRole.Data, [], InstanceId: Guid.NewGuid());
        registry.Announce("c-a", "node-a", announcement, ["crm"], () => { });
        inventory.Announced("node-a", "node-a", announcement, ["crm"]);
        var replica = new SlowReplica(TimeSpan.FromMilliseconds(500));
        var requests = new NodeRequests(inventory, new SlowHub(replica), readsPerReplica: 1);
        var ct = TestContext.Current.CancellationToken;

        // Each read answers in 500 ms within a bound of 800 ms: the second one waits 500 ms for its place and still has its whole bound.
        var bound = TimeSpan.FromMilliseconds(800);
        var reads = await Task.WhenAll(
            requests.AskAsync<BrickSample?>("node-a", NodeChannel.SampleBrick, ["id", 1], bound, ct),
            requests.AskAsync<BrickSample?>("node-a", NodeChannel.SampleBrick, ["id", 1], bound, ct));

        Assert.Equal(2, reads.Length);
        Assert.Equal(1, replica.Peak);
    }

    [Fact]
    public async Task A_Read_That_Bounds_Its_Wait_Is_A_Timeout_Past_It()
    {
        var registry = new ReplicaRegistry();
        var inventory = new NodeInventory(registry);
        var announcement = new NodeAnnouncement("node-a", "", [], NodeRole.Data, [], InstanceId: Guid.NewGuid());
        registry.Announce("c-a", "node-a", announcement, ["crm"], () => { });
        inventory.Announced("node-a", "node-a", announcement, ["crm"]);
        var replica = new SlowReplica(TimeSpan.FromMilliseconds(500));
        var requests = new NodeRequests(inventory, new SlowHub(replica), readsPerReplica: 1);
        var ct = TestContext.Current.CancellationToken;
        var bound = TimeSpan.FromSeconds(5);

        // The first read holds the only place for 500 ms; the second waits 100 ms at most for it.
        var first = requests.AskAsync<BrickSample?>("node-a", NodeChannel.SampleBrick, ["id", 1], bound, ct);
        var refused = await Assert.ThrowsAsync<TimeoutException>(() =>
            requests.AskAsync<BrickSample?>("node-a", NodeChannel.SampleBrick, ["id", 1], bound, ct, wait: TimeSpan.FromMilliseconds(100)));
        await first;

        Assert.Contains("node-a had no place for the read", refused.Message);
        Assert.Equal(1, replica.Peak);
    }
}
