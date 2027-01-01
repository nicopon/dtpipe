using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Jobs;
using Microsoft.AspNetCore.SignalR;

namespace DtPipe.Coordinator.Server.Nodes;

/// <summary>
/// Asks a node, over the node channel, to read its own data: a brick preview, a sample, a check. The
/// server never opens a node's database; a replica of the node that hosts it answers (the one with the fewest runs and reads
/// in flight among those that offer the bricks the node shows), or says why it will not. An answer stands, one that says the read failed
/// included. A read that had none, because the connection of its replica was lost or its host or its dtpipe was told to stop, is asked once
/// more of another replica, when there is one: a read changes nothing, so a rolling update costs it time and no failure.
/// A replica is sent at most <paramref name="readsPerReplica"/> reads at a time: the others wait here, in their order of arrival,
/// and a read's bound starts when it is sent, never while it waits. A caller may bound the wait itself, apart from the read.
/// </summary>
public sealed class NodeRequests(
    NodeInventory inventory, IHubContext<NodeChannelHub> hub, ILogger<NodeRequests>? log = null,
    int readsPerReplica = CoordinatorServerOptions.DefaultReadsPerReplica)
{
    /// <summary>The node announcing <paramref name="variable"/>, or <c>null</c> when none does.</summary>
    public string? HostOf(string variable) =>
        inventory.Snapshot().FirstOrDefault(n => n.Datasets.Any(d => d.Variable == variable))?.Name;

    /// <summary>
    /// <paramref name="method"/>'s answer from the runner: the coordinator runs no dtpipe itself, so what
    /// needs one goes to a runner. Throws <see cref="ConflictException"/> when none is online.
    /// </summary>
    public async Task<T> AskRunnerAsync<T>(string method, object?[] args, TimeSpan bound, CancellationToken ct)
    {
        var runner = inventory.PreferredRunner();
        if (runner is not { Online: true })
            throw new ConflictException("No runner is online: the coordinator runs no dtpipe itself, and a runner does it for it.");
        var replica = inventory.ReplicaForRead(runner.Name) ?? throw new ConflictException($"{runner.Name} is offline.");
        return await AskAsync<T>(runner.Name, replica, method, args, bound, ct);
    }

    /// <summary>A replica that gave no answer: its connection was lost, or its host failed the call.</summary>
    private sealed class NoAnswerException(string message) : ConflictException(message);

    /// <summary>
    /// Runs <paramref name="read"/> on a replica of <paramref name="node"/> that has a place for it, and once more on another one when the
    /// first gives no answer. Each time it waits for a place until <paramref name="ct"/> ends, or past <paramref name="wait"/> with a
    /// <see cref="TimeoutException"/>. Throws <see cref="ConflictException"/> when the node is offline.
    /// </summary>
    private async Task<T> ReadAsync<T>(string node, Func<ReplicaView, Task<T>> read, TimeSpan? wait, CancellationToken ct)
    {
        var replica = await TakeAsync(node, null, wait, ct) ?? throw new ConflictException($"{node} is offline.");
        try
        {
            return await HoldingAsync(replica, read);
        }
        catch (NoAnswerException)
        {
            if (await TakeAsync(node, replica.Key, wait, ct) is not { } other) throw;
            log?.LogInformation("The read is asked of replica {Replica} of {Node} instead", other.Key.Short, node);
            return await HoldingAsync(other, read);
        }
    }

    /// <summary>Runs <paramref name="read"/> on the replica a place was taken on, and gives the place back.</summary>
    private async Task<T> HoldingAsync<T>(ReplicaView replica, Func<ReplicaView, Task<T>> read)
    {
        try { return await read(replica); }
        finally { inventory.ReleaseRead(replica.Key); }
    }

    /// <summary>
    /// A place for one read of <paramref name="node"/> on a replica other than <paramref name="except"/>, null when there is none to
    /// wait for. A place given as the wait ends is kept.
    /// </summary>
    private async Task<ReplicaView?> TakeAsync(string node, ReplicaKey? except, TimeSpan? wait, CancellationToken ct)
    {
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (wait is { } limit) waiting.CancelAfter(limit);
        try
        {
            return await inventory.TakeReadAsync(node, readsPerReplica, waiting.Token, except);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"{node} had no place for the read within {wait!.Value.TotalSeconds:F0}s: each of its replicas takes {readsPerReplica} at a time, and the reads before it were still running.");
        }
    }

    /// <summary>
    /// <paramref name="method"/>'s answer from <paramref name="node"/>, within <paramref name="bound"/> once sent. A read that waits
    /// longer than <paramref name="wait"/> for its place is a <see cref="TimeoutException"/>; without it, the wait ends with
    /// <paramref name="ct"/> alone. Throws <see cref="ConflictException"/> when the node is offline.
    /// </summary>
    public Task<T> AskAsync<T>(string node, string method, object?[] args, TimeSpan bound, CancellationToken ct, TimeSpan? wait = null) =>
        ReadAsync(node, replica => AskAsync<T>(node, replica, method, args, bound, ct), wait, ct);

    /// <summary>
    /// The read <paramref name="read"/> of the brick <paramref name="id"/> on <paramref name="node"/>, up to <paramref name="rows"/> rows:
    /// with no value, the request every host answers, which reads the brick's defaults; with values, its extension
    /// (<see cref="NodeChannel.WithValues"/>), asked only of a replica that names it among its capabilities. A replica that does not
    /// is refused by name and asked nothing: it runs an earlier release, whose bricks declare no parameter, and reading its defaults
    /// in place of the values chosen would show other rows than the ones asked for. Throws <see cref="ConflictException"/> as
    /// <see cref="AskAsync{T}(string, string, object?[], TimeSpan, CancellationToken, TimeSpan?)"/> does.
    /// </summary>
    public Task<T> ReadBrickAsync<T>(
        string node, string read, string id, int rows, IReadOnlyDictionary<string, string>? values, TimeSpan bound, CancellationToken ct) =>
        ReadAsync(node, replica =>
        {
            if (values is not { Count: > 0 }) return AskAsync<T>(node, replica, read, [id, rows], bound, ct);
            var withValues = NodeChannel.WithValues(read);
            if (!replica.Announcement.Offers(withValues))
                throw new ConflictException(
                    $"{node} cannot read the brick '{id}' with the values chosen for its parameters: the replica {replica.Key.Short} runs "
                    + $"{(replica.Announcement.DtpipeVersion is { } version ? $"dtpipe {version}" : "a dtpipe that names no version")}, "
                    + "which reads a brick with its defaults only. Update the node, or read the brick without values.");
            return AskAsync<T>(node, replica, withValues, [id, rows, values], bound, ct);
        }, null, ct);

    /// <summary>
    /// The contract the source brick <paramref name="id"/> of <paramref name="node"/> produces now: <see cref="NodeChannel.ObserveBrick"/>
    /// of a replica that names it among its capabilities, else the contract a one-row <see cref="NodeChannel.SampleBrick"/> carries, which
    /// every host answers. Throws as <see cref="AskAsync{T}(string, string, object?[], TimeSpan, CancellationToken, TimeSpan?)"/> does.
    /// </summary>
    public Task<BrickObservation> ObserveBrickAsync(string node, string id, TimeSpan bound, TimeSpan wait) =>
        ReadAsync(node, async replica =>
        {
            if (replica.Announcement.Offers(NodeChannel.ObserveBrick))
                return await AskAsync<BrickObservation>(node, replica, NodeChannel.ObserveBrick, [id], bound, CancellationToken.None);
            var sample = await AskAsync<BrickSample>(node, replica, NodeChannel.SampleBrick, [id, 1], bound, CancellationToken.None);
            // Such a host sends the last lines of its child's console, frame and log lines included.
            return new BrickObservation(sample.Contract, sample.Error is { } error && ShownFailure.OfConsole(error) is { Length: > 0 } shown ? shown : sample.Error);
        }, wait, CancellationToken.None);

    /// <summary>
    /// The text of the brick <paramref name="id"/> as <paramref name="node"/> declared it, asked only of a replica that names
    /// <see cref="NodeAnnouncement.BrickTexts"/>, which its host's own configuration decides. A replica that does not is refused by the
    /// node's name and asked nothing. The answer is the caller's to give back: nothing here keeps it. Throws
    /// <see cref="ConflictException"/> as <see cref="AskAsync{T}(string, string, object?[], TimeSpan, CancellationToken, TimeSpan?)"/> does.
    /// </summary>
    public async Task<BrickText> ReadBrickTextAsync(string node, string id, TimeSpan bound, CancellationToken ct)
    {
        var replica = inventory.ReplicaForRead(node) ?? throw new ConflictException($"{node} is offline.");
        if (!replica.Announcement.Offers(NodeAnnouncement.BrickTexts))
            throw new ConflictException(
                $"{node} does not send the text of its bricks: the host of its replica {replica.Key.Short} does not enable it "
                + "(DtPipeNode__ServeBrickText), or runs a dtpipe that cannot. The text stays on the node.");
        return await AskAsync<BrickText>(node, replica, NodeChannel.ReadBrickText, [id], bound, ct);
    }

    private async Task<T> AskAsync<T>(string node, ReplicaView replica, string method, object?[] args, TimeSpan bound, CancellationToken ct)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(bound);
        try
        {
            return await hub.Clients.Client(replica.ConnectionId!).InvokeCoreAsync<T>(method, args, bounded.Token);
        }
        // SignalR reports a call whose token fired as a HubException, never as the cancellation: the routes and the designer's check
        // read a cancellation, so it is given back as one (the caller left: nothing to answer; the bound ran out: a 504).
        catch (HubException) when (ct.IsCancellationRequested) { throw new OperationCanceledException(ct); }
        catch (HubException) when (bounded.IsCancellationRequested) { throw new OperationCanceledException(bounded.Token); }
        catch (Exception ex) when (ex is IOException or HubException)
        {
            // The hub no longer holds the connection the registry still lists (its close races the registry's own), or the host
            // failed the call, as one that is stopping does: either way the replica did not answer, which a caller reads as it reads an
            // offline node.
            log?.LogWarning(ex, "{Method} to replica {Replica} of {Node} failed", method, replica.Key.Short, node);
            throw new NoAnswerException(
                $"{node} did not answer: the connection of its replica {replica.Key.Short} was lost or the replica failed the request. Try again.");
        }
    }

}
