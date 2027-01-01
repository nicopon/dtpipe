using DtPipe.Coordinator.Contracts;

namespace DtPipe.Coordinator;

/// <summary>
/// One host carrying a node's identity. <paramref name="Node"/> is the node's key, the subject its
/// connections attest (the name it proposes, for a hub that attests none), and <paramref name="Instance"/>
/// the instance id the host chose once for its process, or its connection for a host that sent none: two
/// replicas of one node never share a key, and a reconnection of one is told from a second replica.
/// </summary>
public readonly record struct ReplicaKey(string Node, string Instance)
{
    /// <summary>The start of the instance id, enough for people to tell replicas apart.</summary>
    public string Short => Instance.Length > 8 ? Instance[..8] : Instance;

    public override string ToString() => $"{Node}/{Short}";
}

public sealed class ReplicaRegistryOptions
{
    /// <summary>
    /// How long a replica stays reclaimable after its connection drops before <see cref="ReplicaRegistry.ReplicaLost"/>
    /// fires for it. A SignalR connection reconnects on its own schedule (0/2/10/30s, about 42s) before giving up,
    /// so this must clear that window, or an ordinary reconnect is reported as a lost replica.
    /// </summary>
    public TimeSpan DisconnectGracePeriod { get; init; } = TimeSpan.FromSeconds(45);
}

/// <summary>
/// A replica as the registry holds it at one instant. <see cref="ConnectionId"/> is null while its connection is
/// gone and the grace period has not elapsed: such a replica is known, and reachable by no one.
/// <see cref="Leases"/> are the (run, fragment) pairs the coordinator placed on it. <see cref="DataPlaneProtection"/> and
/// <see cref="KeyId"/> are what it announced of its data plane, as the coordinator reads them (<see cref="DataPlaneProtections"/>):
/// every reader of a replica's protection goes through them, never through the announcement's text. <see cref="BricksHash"/> is the start of
/// a hash of the bricks it announces, equal on replicas that offer the same ones at the same versions.
/// </summary>
public sealed record ReplicaView(
    ReplicaKey Key, string? ConnectionId, NodeAnnouncement Announcement, IReadOnlyList<string> Groups,
    DateTimeOffset FirstAnnouncedAt, IReadOnlyList<(string RunId, string Fragment)> Leases, long LastChosen, string BricksHash,
    DateTimeOffset? AwaySince = null)
{
    public bool Connected => ConnectionId is not null;
    public Guid? DataPlaneClientId => Announcement.DataPlaneClientId;

    /// <summary>A word of <see cref="DataPlaneProtections"/>: <see cref="DataPlaneProtections.None"/> for a host that said so, said nothing or said a word this coordinator does not know.</summary>
    public string DataPlaneProtection => DataPlaneProtections.Read(Announcement.DataPlaneProtection);

    /// <summary>The fingerprint of the replica's pre-shared key; null when its level carries none or the text is no id.</summary>
    public string? KeyId => DataPlaneProtections.ReadKeyId(DataPlaneProtection, Announcement.KeyId);
}

/// <summary>
/// The one table of the replicas that announced themselves on the node channel: who is present, what each
/// announced, and which runs the coordinator placed on it. A node is online while any of its replicas is
/// connected; a replica whose connection drops waits out its own grace period for the same host to announce
/// again (the same instance id), and is lost only then. A replica that says it is leaving is gone at once.
/// </summary>
public sealed class ReplicaRegistry
{
    private sealed class Replica
    {
        public required ReplicaKey Key;
        public string? ConnectionId;
        public required Action Abort;
        public required NodeAnnouncement Announcement;
        public required string BricksHash;
        public required IReadOnlyList<string> Groups;
        public DateTimeOffset FirstAnnouncedAt = DateTimeOffset.UtcNow;
        public readonly HashSet<(string RunId, string Fragment)> Leases = [];
        /// <summary>Reads in flight on this replica, counted in memory alone: no store keeps them.</summary>
        public int Reads;
        public long LastChosen;
        public CancellationTokenSource? Grace;
        public DateTimeOffset? AwaySince;
    }

    private sealed class ReadWaiter(int perReplica, ReplicaKey? except)
    {
        public int PerReplica { get; } = perReplica;
        public ReplicaKey? Except { get; } = except;
        public TaskCompletionSource<ReplicaView?> Source { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private readonly object _lock = new();
    private readonly Dictionary<string, LinkedList<ReadWaiter>> _readQueues = new(StringComparer.Ordinal);
    private readonly Dictionary<ReplicaKey, Replica> _replicas = [];
    private readonly Dictionary<string, ReplicaKey> _byConnection = new(StringComparer.Ordinal);
    private readonly ReplicaRegistryOptions _options;
    private long _sequence;

    /// <summary>How long a replica whose connection dropped is kept for its host to announce again, before it is lost and its runs end.</summary>
    public TimeSpan DisconnectGrace => _options.DisconnectGracePeriod;

    public ReplicaRegistry(ReplicaRegistryOptions? options = null)
    {
        _options = options ?? new ReplicaRegistryOptions();
    }

    /// <summary>
    /// Fires once a replica is lost: its grace period elapsed with no announcement from the same host, or it said
    /// it was leaving. The runs placed on it are the ones that end.
    /// </summary>
    public event Action<ReplicaKey>? ReplicaLost;

    /// <summary>
    /// Records a replica on <paramref name="connectionId"/>, or takes it back in place when the same host announces again
    /// (its grace is cancelled, its leases kept). The connection it leaves, if still open, is aborted: it must not outlive
    /// its replacement.
    /// </summary>
    public ReplicaKey Announce(string connectionId, string node, NodeAnnouncement announcement, IReadOnlyList<string> groups, Action abort)
    {
        var key = new ReplicaKey(node, announcement.InstanceId?.ToString("N") ?? "connection-" + connectionId);
        var bricks = HashOf(announcement.Bricks);
        Action? replaced = null;
        lock (_lock)
        {
            if (_replicas.TryGetValue(key, out var existing))
            {
                existing.Grace?.Cancel();
                existing.Grace?.Dispose();
                existing.Grace = null;
                existing.AwaySince = null;
                if (existing.ConnectionId is { } previous && previous != connectionId)
                {
                    _byConnection.Remove(previous);
                    replaced = existing.Abort;
                }
                existing.ConnectionId = connectionId;
                existing.Abort = abort;
                existing.Announcement = announcement;
                existing.BricksHash = bricks;
                existing.Groups = groups;
            }
            else
            {
                _replicas[key] = new Replica { Key = key, ConnectionId = connectionId, Abort = abort, Announcement = announcement, BricksHash = bricks, Groups = groups };
            }
            _byConnection[connectionId] = key;
            ServeReads(node);
        }
        Close(replaced);
        return key;
    }

    private static string HashOf(IReadOnlyList<BrickInfo>? bricks) =>
        ContentHash.Of(string.Join('\n', (bricks ?? []).OrderBy(b => b.Id, StringComparer.Ordinal).Select(b => $"{b.Id}\t{b.Kind}\t{b.Version}")), 8);

    /// <summary>Closes a connection. One that is already closed is the usual case, never a failure of the call that found it.</summary>
    private static void Close(Action? abort)
    {
        try { abort?.Invoke(); }
        catch (Exception) { /* closed already */ }
    }

    /// <summary>The replica whose live connection is <paramref name="connectionId"/>; null for a connection that owns none.</summary>
    public ReplicaView? OfConnection(string connectionId)
    {
        lock (_lock)
            return _byConnection.TryGetValue(connectionId, out var key) && _replicas.TryGetValue(key, out var replica) && replica.ConnectionId == connectionId
                ? ViewOf(replica) : null;
    }

    /// <summary>The connection to send <paramref name="replica"/> a message on; null while it is in grace or gone.</summary>
    public string? ConnectionOf(ReplicaKey replica)
    {
        lock (_lock) return _replicas.TryGetValue(replica, out var r) ? r.ConnectionId : null;
    }

    /// <summary>Every replica the registry knows, in grace or not.</summary>
    public IReadOnlyList<ReplicaView> Replicas()
    {
        lock (_lock) return _replicas.Values.Select(ViewOf).ToList();
    }

    /// <summary>Every replica of <paramref name="node"/>, oldest first.</summary>
    public IReadOnlyList<ReplicaView> Replicas(string node)
    {
        lock (_lock) return _replicas.Values.Where(r => r.Key.Node == node).OrderBy(r => r.FirstAnnouncedAt).Select(ViewOf).ToList();
    }

    /// <summary>
    /// The replica a read of <paramref name="node"/> goes to: of the replicas that may take one (<see cref="Readable"/>), the one with
    /// the fewest runs and reads in flight, then the most recent. Null when none is connected. Its announcement says which requests it
    /// answers, since two replicas of one node may run different releases during a rolling update. This one takes no place: a read
    /// that must be counted goes through <see cref="TakeReadAsync"/>.
    /// </summary>
    public ReplicaView? ReplicaForRead(string node)
    {
        lock (_lock) return Least(Readable(node)) is { } replica ? ViewOf(replica) : null;
    }

    /// <summary>
    /// The replicas a read of <paramref name="node"/> may go to: the connected ones that offer the bricks of the one that arrived last,
    /// whose announcement is the one the node is shown by. They are all of them while the replicas agree. During a rolling update a replica
    /// on its way out takes no new read: it may not have the brick, or have it at another version than the one that was looked at.
    /// </summary>
    private List<Replica> Readable(string node, ReplicaKey? except = null)
    {
        var connected = _replicas.Values.Where(r => r.Key.Node == node && r.ConnectionId is not null).ToList();
        var shown = connected.MaxBy(r => r.FirstAnnouncedAt)?.BricksHash;
        return connected.Where(r => r.BricksHash == shown && r.Key != except).ToList();
    }

    private static Replica? Least(IEnumerable<Replica> readable) =>
        readable.OrderBy(r => r.Leases.Count + r.Reads).ThenByDescending(r => r.FirstAnnouncedAt).FirstOrDefault();

    /// <summary>
    /// A place for one read of <paramref name="node"/>: of the replicas that may take one (<see cref="Readable"/>), the one with the fewest
    /// runs and reads in flight among those holding fewer than <paramref name="perReplica"/> reads, which counts the read at once, so a
    /// burst is spread by the counts it leaves and not by the ones it found. The reads of a node are served in their order of arrival, first
    /// come first served: one arriving while others wait waits behind them, and a place given back goes to the head of the line, never to a
    /// latecomer. Null when no replica may take it, at the call or while it waits: the node has none connected, or none but
    /// <paramref name="except"/>, the replica a read was already asked of. A caller whose <paramref name="ct"/> ends the wait
    /// leaves the line; one whose place was given as it ended keeps it, and gives it back with <see cref="ReleaseRead"/> like any other.
    /// </summary>
    public async Task<ReplicaView?> TakeReadAsync(string node, int perReplica, CancellationToken ct, ReplicaKey? except = null)
    {
        ReadWaiter waiter;
        lock (_lock)
        {
            var queue = _readQueues.TryGetValue(node, out var line) ? line : null;
            var readable = Readable(node, except);
            if (readable.Count == 0) return null;
            if (queue is not { Count: > 0 } && Least(readable.Where(r => r.Reads < perReplica)) is { } free)
            {
                free.Reads++;
                return ViewOf(free);
            }
            waiter = new ReadWaiter(perReplica, except);
            if (queue is null) _readQueues[node] = queue = new LinkedList<ReadWaiter>();
            queue.AddLast(waiter);
        }
        using var registration = ct.Register(() =>
        {
            lock (_lock)
            {
                if (_readQueues.TryGetValue(node, out var line) && line.Remove(waiter))
                {
                    if (line.Count == 0) _readQueues.Remove(node);
                    waiter.Source.TrySetCanceled(ct);
                }
            }
        });
        return await waiter.Source.Task;
    }

    /// <summary>
    /// Gives back the place <see cref="TakeReadAsync"/> counted on <paramref name="replica"/>, and passes it to the head of the line
    /// of its node. A replica already lost holds none.
    /// </summary>
    public void ReleaseRead(ReplicaKey replica)
    {
        lock (_lock)
        {
            if (_replicas.TryGetValue(replica, out var r) && r.Reads > 0) r.Reads--;
            ServeReads(replica.Node);
        }
    }

    /// <summary>
    /// Gives the places that are free to the reads waiting for <paramref name="node"/>, in order, and ends with null the wait of one
    /// that no replica may take any more. Called under the lock by whatever frees a place or changes who is connected.
    /// </summary>
    private void ServeReads(string node)
    {
        if (!_readQueues.TryGetValue(node, out var queue)) return;
        while (queue.First is { } head)
        {
            var readable = Readable(node, head.Value.Except);
            if (readable.Count == 0)
            {
                head.Value.Source.TrySetResult(null);
                queue.RemoveFirst();
                continue;
            }
            if (Least(readable.Where(r => r.Reads < head.Value.PerReplica)) is not { } free) break;
            free.Reads++;
            queue.RemoveFirst();
            head.Value.Source.TrySetResult(ViewOf(free));
        }
        if (queue.Count == 0) _readQueues.Remove(node);
    }

    /// <summary>The connection of every connected replica of <paramref name="node"/>, oldest first: what a message to the whole node goes to.</summary>
    public IReadOnlyList<(ReplicaKey Key, string ConnectionId)> ConnectionsOf(string node)
    {
        lock (_lock)
            return _replicas.Values.Where(r => r.Key.Node == node && r.ConnectionId is not null).OrderBy(r => r.FirstAnnouncedAt)
                .Select(r => (r.Key, r.ConnectionId!)).ToList();
    }

    /// <summary>True when a replica other than <paramref name="owner"/> announced <paramref name="dataPlaneClientId"/>.</summary>
    public bool DataPlaneClientHeldByOther(Guid dataPlaneClientId, ReplicaKey owner)
    {
        lock (_lock) return _replicas.Values.Any(r => r.Key != owner && r.Announcement.DataPlaneClientId == dataPlaneClientId);
    }

    /// <summary>Drops the control connection of every replica of <paramref name="node"/>: their hosts announce again, with a new token.</summary>
    public int Disconnect(string node)
    {
        List<Action> aborts;
        lock (_lock) aborts = _replicas.Values.Where(r => r.Key.Node == node && r.ConnectionId is not null).Select(r => r.Abort).ToList();
        foreach (var abort in aborts) Close(abort);
        return aborts.Count;
    }

    /// <summary>
    /// The connection of a replica is gone. The replica keeps its place for its grace period, during which the
    /// same host announcing again takes it back; a connection that no replica owns any more (its host announced on a
    /// new one) changes nothing.
    /// </summary>
    public void Disconnected(string connectionId)
    {
        ReplicaKey key;
        CancellationTokenSource? grace = null;
        bool immediately;
        lock (_lock)
        {
            if (!_byConnection.Remove(connectionId, out key)) return;
            if (!_replicas.TryGetValue(key, out var replica) || replica.ConnectionId != connectionId) return;
            replica.ConnectionId = null;
            replica.AwaySince = DateTimeOffset.UtcNow;
            immediately = _options.DisconnectGracePeriod <= TimeSpan.Zero;
            if (immediately) _replicas.Remove(key);
            else replica.Grace = grace = new CancellationTokenSource();
            ServeReads(key.Node);
        }
        if (immediately) ReplicaLost?.Invoke(key);
        else _ = LoseAfterGraceAsync(key, grace!);
    }

    /// <summary>The replica behind <paramref name="connectionId"/> says it is leaving for good: it is gone at once, and its runs end.</summary>
    public void Leave(string connectionId)
    {
        ReplicaKey key;
        lock (_lock)
        {
            if (!_byConnection.Remove(connectionId, out key)) return;
            if (!_replicas.TryGetValue(key, out var replica) || replica.ConnectionId != connectionId) return;
            replica.Grace?.Cancel();
            replica.Grace?.Dispose();
            _replicas.Remove(key);
            ServeReads(key.Node);
        }
        ReplicaLost?.Invoke(key);
    }

    /// <summary>
    /// Drops the replicas of <paramref name="node"/> that are not connected, as lost: a node whose identity is gone keeps
    /// none, and the runs placed on them end. A connected replica stays.
    /// </summary>
    public void Forget(string node)
    {
        List<ReplicaKey> dropped = [];
        lock (_lock)
        {
            foreach (var replica in _replicas.Values.Where(r => r.Key.Node == node && r.ConnectionId is null).ToList())
            {
                replica.Grace?.Cancel();
                replica.Grace?.Dispose();
                _replicas.Remove(replica.Key);
                dropped.Add(replica.Key);
            }
        }
        foreach (var key in dropped) ReplicaLost?.Invoke(key);
    }

    private async Task LoseAfterGraceAsync(ReplicaKey key, CancellationTokenSource grace)
    {
        try { await Task.Delay(_options.DisconnectGracePeriod, grace.Token); }
        catch (OperationCanceledException) { return; } // the host announced again, or left: that call disposed this source

        lock (_lock)
        {
            if (!_replicas.TryGetValue(key, out var replica) || !ReferenceEquals(replica.Grace, grace)) return;
            _replicas.Remove(key);
            ServeReads(key.Node);
        }
        grace.Dispose();
        ReplicaLost?.Invoke(key);
    }

    /// <summary>
    /// Places every fragment of a run on a replica in one step, or none. For each fragment the connected replicas of
    /// its node that <paramref name="eligible"/> accepts are the candidates. The fragments are taken in order, and each
    /// takes the candidate with the fewest runs, then the least recently chosen, then the lowest instance id, among those
    /// that still let the two ends of every one of <paramref name="edges"/> join (<see cref="EdgeProtection"/>): a joining
    /// candidate is taken even where that order puts another first, and a run whose candidates all protect the data plane
    /// alike is placed by the order alone. Each choice is leased at once, so the next fragment sees it.
    /// <paramref name="eligible"/> is read in here, with the replica as it is now: what it was computed from (a connection,
    /// a data plane client) is checked by the caller against that replica, so a replica that changed since is no candidate.
    /// Returns null, and leases nothing, when a fragment has no candidate or no choice of candidates joins every edge.
    /// Costs a pass over the fragments, their candidates' protections and the edges for each protection a fragment tries.
    /// </summary>
    public IReadOnlyDictionary<string, ReplicaView>? TryReserve(
        string runId, IReadOnlyList<(string Fragment, string Node)> needs, Func<ReplicaView, string, bool> eligible,
        IReadOnlyList<(string Producer, string Consumer)>? edges = null)
    {
        var chosen = new Dictionary<string, ReplicaView>(StringComparer.Ordinal);
        lock (_lock)
        {
            var candidates = needs.Select(need => _replicas.Values
                .Where(r => r.Key.Node == need.Node && r.ConnectionId is not null)
                .Select(r => (Replica: r, View: ViewOf(r)))
                .Where(c => eligible(c.View, need.Fragment))
                .Select(c => (c.Replica, Protection: ReplicaProtection.Of(c.View)))
                .ToList()).ToList();
            var offers = candidates.Select(c => (IReadOnlyCollection<ReplicaProtection>)c.Select(x => x.Protection).ToHashSet()).ToList();
            var joined = EdgeProtection.Indexed([.. needs.Select(n => n.Fragment)], edges ?? []);
            if (!EdgeProtection.Joinable(offers, joined)) return null;

            var taken = new List<(Replica Replica, (string, string) Lease, long Previous)>();
            for (var i = 0; i < needs.Count; i++)
            {
                var fragment = needs[i].Fragment;
                var joins = new Dictionary<ReplicaProtection, bool>();
                var (pick, protection) = candidates[i]
                    .OrderBy(c => c.Replica.Leases.Count).ThenBy(c => c.Replica.LastChosen).ThenBy(c => c.Replica.Key.Instance, StringComparer.Ordinal)
                    .FirstOrDefault(c => joins.TryGetValue(c.Protection, out var known)
                        ? known
                        : joins[c.Protection] = EdgeProtection.Joinable(EdgeProtection.With(offers, i, c.Protection), joined));
                if (pick is null)
                {
                    // Not reached while the check above holds: each fragment then has a candidate that keeps every edge joinable.
                    foreach (var (replica, lease, previous) in taken) { replica.Leases.Remove(lease); replica.LastChosen = previous; }
                    return null;
                }
                offers[i] = [protection];
                var key = (runId, fragment);
                taken.Add((pick, key, pick.LastChosen));
                pick.Leases.Add(key);
                pick.LastChosen = ++_sequence;
                chosen[fragment] = ViewOf(pick);
            }
        }
        return chosen;
    }

    /// <summary>Gives back every lease of <paramref name="runId"/>. Idempotent: a replica already lost holds none.</summary>
    public void Release(string runId)
    {
        lock (_lock)
            foreach (var replica in _replicas.Values) replica.Leases.RemoveWhere(l => l.RunId == runId);
    }

    private static ReplicaView ViewOf(Replica r) =>
        new(r.Key, r.ConnectionId, r.Announcement, r.Groups, r.FirstAnnouncedAt, r.Leases.ToList(), r.LastChosen, r.BricksHash, r.AwaySince);
}
