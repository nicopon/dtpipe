using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using TransportR;
using TransportR.Client;

namespace DtPipe.PipelineNode;

/// <summary>
/// Where a fragment's fault came from: its own child process (<see cref="Local"/>), or a transfer a
/// peer tore down (<see cref="Remote"/>, always a <c>TransferFailedException</c> or an equivalent
/// cancellation). The coordinator's outcome rule uses this, not arrival order, to tell a run's cause
/// from its consequences: a peer that aborts its own transfer can fail a healthy fragment in
/// milliseconds, before the fragment that actually died has finished reporting.
/// </summary>
public enum FaultOrigin { Local, Remote }

/// <summary>What a replica needs to move bytes: its TransportR client, and the bounds that keep a fast sender from racing ahead of a slow receiver.</summary>
public sealed class NodeClientOptions
{
    public required string HubUrl { get; init; }

    /// <summary>Supplies the bearer token a hub in production mode identifies this node by; the hub
    /// reads the node's group from the token, never from an option. TransportR calls it when the
    /// connection opens, again as the token nears its expiry, and once more after a stream is
    /// refused with 401, with a token TransportR cancels when it abandons the call. Null connects
    /// anonymously, which only a development-mode hub accepts. A provider that throws leaves the
    /// previous token in place.</summary>
    public Func<CancellationToken, Task<string>>? AccessTokenProvider { get; init; }

    /// <summary>TransportR batch size in bytes. Bounds sender memory together with <see cref="MaxInFlightBatches"/>:
    /// roughly this × <see cref="MaxInFlightBatches"/> bytes in flight.</summary>
    public int BatchBytes { get; init; } = DefaultBatchBytes;

    /// <summary>The tuned TransportR batch size, shared with the node host's options.</summary>
    public const int DefaultBatchBytes = 262144;

    /// <summary>The tuned in-flight batch bound, shared with the node host's options.</summary>
    public const int DefaultMaxInFlightBatches = 16;

    /// <summary>The tuned stdio read chunk, the default of the node host's options and of <c>FragmentLaunch</c>.</summary>
    public const int DefaultReadChunkBytes = 262144;

    /// <summary>Both bounds default to a non-null value. The client library leaves them null, and a
    /// null <see cref="MaxInFlightBatches"/> lets a sender race ahead of a slow receiver, which
    /// piles up a receiver-side backlog against a fast source.</summary>
    public int? MaxInFlightBatches { get; init; } = DefaultMaxInFlightBatches;
    public long? ReceiveMaxBytes { get; init; }

    /// <summary>
    /// How long a transfer handle waits for the run that claims it (its <c>Wire</c>), and a <c>Wire</c> for the handle
    /// its transfer is to deliver. A handle nobody wires in that time (its run was torn down first) is dropped.
    /// </summary>
    public TimeSpan UnclaimedTransferTimeout { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Seals every batch of this client's transfers end to end, so that the hub, and whoever terminates TLS on the way, forwards
    /// bytes it cannot read. Off by default, as in TransportR. Both ends of a transfer must be set alike, the key included:
    /// TransportR has no downgrade, and a transfer between ends set differently fails before its first batch.
    /// </summary>
    public bool EndToEndEncryption { get; init; }

    /// <summary>
    /// The 32-byte pre-shared key for the peer whose client id it is given, or null when there is none for it; set only with
    /// <see cref="EndToEndEncryption"/>. With a key, a hub that rewrites a transfer makes it fail; without one, encryption protects
    /// only against whoever reads the path. It comes from the node's own configuration, never from the coordinator, which runs
    /// beside the hub.
    /// </summary>
    public Func<Guid, byte[]?>? EndToEndPreSharedKey { get; init; }
}

/// <summary>
/// One replica's side of the data plane: a single TransportR client, the book of the transfer handles it is given,
/// and the runs it launches, each a <see cref="FragmentRun"/> with a dtpipe child of its own. The node is a byte
/// relay for every run it hosts, and the only TransportR client they have.
/// </summary>
/// <remarks>
/// Cancellation is by stream rupture, never by signal — Windows has no console to deliver one to
/// a child: a fault closes the child's own stdio, which is exactly what its own <c>arrow:</c>
/// reader/writer already turns into a truncated-stream exit 1, then the child is killed after a
/// grace period if closing its streams alone did not end it.
/// </remarks>
public sealed class PipelineNode : IAsyncDisposable
{
    private readonly NodeClientOptions _options;
    private readonly ILogger _logger;
    private readonly ByteStreamClient _client;

    private readonly ConcurrentDictionary<string, TaskCompletionSource<object>> _handles = new();

    public Guid ClientId => _client.ClientId;

    /// <summary>The transfers this replica's client holds, as TransportR reports them: <c>Protection</c> says how each crosses the hub.</summary>
    internal IReadOnlyList<TransferInfo> Transfers => _client.GetTransfers();

    private PipelineNode(NodeClientOptions options, ILogger logger, ByteStreamClient client)
    {
        _options = options;
        _logger = logger;
        _client = client;
    }

    /// <summary>
    /// The only invariant left once a direction can carry more than one edge: <see cref="WireAsync(FragmentRun,string,string,CancellationToken)"/>
    /// and the run's pipes both key purely on <see cref="EdgeBinding.Alias"/>, regardless of
    /// direction, so two edges sharing one would collide silently instead of relaying independently.
    /// </summary>
    private static void ValidateEdges(IReadOnlyList<EdgeBinding> edges)
    {
        var duplicate = edges.GroupBy(e => e.Alias, StringComparer.Ordinal).FirstOrDefault(g => g.Count() > 1);
        if (duplicate is not null)
            throw new ArgumentException($"Edge alias '{duplicate.Key}' is declared more than once.", nameof(edges));
    }

    /// <summary>
    /// Connects this replica's TransportR client, which registers it with the hub, and launches nothing. Each run
    /// is then started by <see cref="Launch"/> and wired by <see cref="WireAsync(FragmentRun,string,string,CancellationToken)"/>.
    /// </summary>
    public static async Task<PipelineNode> ConnectAsync(
        NodeClientOptions options, ILoggerFactory? loggerFactory = null, CancellationToken ct = default)
    {
        loggerFactory ??= NullLoggerFactory.Instance;
        var logger = loggerFactory.CreateLogger<PipelineNode>();

        var client = BuildClient(options, loggerFactory);
        var node = new PipelineNode(options, logger, client);

        client.OnSendRequested(node.HandleSendRequested);
        client.OnTransferStarted(node.HandleTransferStarted);

        try
        {
            await client.ConnectAsync(cancellationToken: ct);
        }
        catch
        {
            // The caller never receives this client, so a failed connection (an identity the coordinator does not know, or has disabled) disposes it here.
            await client.DisposeAsync();
            throw;
        }
        return node;
    }

    /// <summary>Spawns the dtpipe child of one run. The child is the run's alone; this node's client carries its edges.</summary>
    /// <exception cref="ArgumentException">Two edges share an alias.</exception>
    public FragmentRun Launch(FragmentLaunch launch, ILogger? logger = null)
    {
        ValidateEdges(launch.Edges);
        var run = new FragmentRun(launch, logger ?? _logger);
        try
        {
            run.Launch();
            return run;
        }
        catch
        {
            // A launch that could not start its child leaves nothing to tear down.
            _ = run.DisposeAsync();
            throw;
        }
    }

    private static ByteStreamClient BuildClient(NodeClientOptions options, ILoggerFactory loggerFactory)
    {
        var builder = new ByteStreamClientBuilder(batchBytes: options.BatchBytes)
            .WithUrl(options.HubUrl)
            .WithLoggerFactory(loggerFactory);

        if (options.AccessTokenProvider is { } tokenProvider)
            builder.WithTokenProvider(tokenProvider);

        if (options.MaxInFlightBatches is { } maxInFlight)
            builder.WithMaxInFlightBatches(maxInFlight);

        // A receive byte cap is always set, even when the caller leaves ReceiveMaxBytes null: an
        // unset receive capacity is exactly the unbounded-backlog configuration MaxInFlightBatches
        // alone does not fix (a bound at one end only moves the backlog to the other). The client
        // applies it to each transfer it receives, so a replica running several carries one bound apiece.
        var receiveMaxBytes = options.ReceiveMaxBytes
            ?? ((long)options.BatchBytes * (options.MaxInFlightBatches ?? 8));
        builder.WithReceiveCapacity(receiveMaxBytes);

        // The probe runs in the background after each registration of the client's event stream and only
        // informs: the coordinator logs and shows what the path to the hub carries, and no transfer waits
        // on it or takes its transport from it.
        builder.WithWriteTransportProbe();

        if (options.EndToEndEncryption)
        {
            if (options.EndToEndPreSharedKey is { } preSharedKey) builder.WithEndToEndEncryption(preSharedKey);
            else builder.WithEndToEndEncryption();
        }
        else if (options.EndToEndPreSharedKey is not null)
        {
            throw new ArgumentException("A pre-shared key is set while end-to-end encryption is off.", nameof(options));
        }

        return builder.Build();
    }

    private Task HandleSendRequested(ByteSend send)
    {
        HandleHandle(send.TransferId, send);
        return Task.CompletedTask;
    }

    private Task HandleTransferStarted(ByteReceive receive)
    {
        HandleHandle(receive.TransferId, receive);
        return Task.CompletedTask;
    }

    private void HandleHandle(string transferId, object handle)
    {
        var tcs = _handles.GetOrAdd(transferId, _ => new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));
        if (tcs.TrySetResult(handle)) _ = DropIfUnclaimedAsync(transferId, tcs, handle);
    }

    /// <summary>A handle no run wires within the timeout belongs to a run torn down before its Wire: it is released, not kept.</summary>
    private async Task DropIfUnclaimedAsync(string transferId, TaskCompletionSource<object> tcs, object handle)
    {
        try { await Task.Delay(_options.UnclaimedTransferTimeout); }
        catch (Exception) { return; }
        if (!_handles.TryRemove(new KeyValuePair<string, TaskCompletionSource<object>>(transferId, tcs))) return;
        _logger.LogWarning("Transfer {TransferId} was never wired by a run; releasing it", transferId);
        await ReleaseAsync(handle);
    }

    private static async ValueTask ReleaseAsync(object handle)
    {
        try
        {
            if (handle is IAsyncDisposable disposable) await disposable.DisposeAsync();
        }
        catch (Exception) { /* best-effort */ }
    }

    /// <summary>
    /// The handle <c>OnSendRequested</c> or <c>OnTransferStarted</c> produces for <paramref name="transferId"/> — before
    /// or after this call, since the handshake races the coordinator's own <c>InitTransferAsync</c> (both sides key on the
    /// transfer id, neither waits for the other). Claimed once.
    /// </summary>
    private async Task<object> ClaimHandleAsync(string transferId, CancellationToken ct)
    {
        var tcs = _handles.GetOrAdd(transferId, _ => new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));
        try
        {
            var handle = await tcs.Task.WaitAsync(_options.UnclaimedTransferTimeout, ct);
            if (!_handles.TryRemove(new KeyValuePair<string, TaskCompletionSource<object>>(transferId, tcs)))
                throw new TimeoutException($"Transfer {transferId} was released before it was wired.");
            return handle;
        }
        catch (TimeoutException)
        {
            _handles.TryRemove(new KeyValuePair<string, TaskCompletionSource<object>>(transferId, tcs));
            throw;
        }
    }

    /// <summary>
    /// Correlates the edge <paramref name="alias"/> of <paramref name="run"/> to the handle of <paramref name="transferId"/>
    /// and starts relaying it. True when it was the last edge the run declares. A transfer that never reaches this node
    /// faults the run (<see cref="FaultOrigin.Remote"/>) and returns false. Once the handle is claimed, the protection the
    /// client reports for that transfer is noted on the run under the edge's alias (<see cref="FragmentRun.EdgeProtections"/>).
    /// </summary>
    /// <exception cref="ArgumentException">The run declares no edge of that alias; the handle is not claimed.</exception>
    public async Task<bool> WireAsync(FragmentRun run, string alias, string transferId, CancellationToken ct = default)
    {
        if (run.Edges.All(e => e.Alias != alias))
            throw new ArgumentException($"The run declares no edge '{alias}'.", nameof(alias));
        object handle;
        try { handle = await ClaimHandleAsync(transferId, ct); }
        catch (TimeoutException ex)
        {
            run.Fault(FaultOrigin.Remote, $"transfer {transferId} for edge '{alias}' never reached this node: {ex.Message}");
            return false;
        }
        if (ProtectionOf(transferId) is { } protection) run.NoteProtection(alias, protection);
        return run.Wire(alias, handle);
    }

    /// <summary>
    /// What the client reports it applies to the transfer <paramref name="transferId"/>, or null when it lists no such transfer. The client
    /// holds the transfer's session before it hands over the handle, so a transfer wired now is listed unless it has already ended, which
    /// leaves no session to ask. The reading informs only: a client that cannot list its transfers says nothing, and wiring goes on.
    /// </summary>
    private TransferProtection? ProtectionOf(string transferId)
    {
        try { return _client.GetTransfers().FirstOrDefault(t => t.TransferId == transferId)?.Protection; }
        catch (Exception) { return null; }
    }

    /// <summary>
    /// Whether the hub knows this client's connection, which is what a registration is: false once the hub has lost it,
    /// and null while the connection is not up to be asked.
    /// </summary>
    public async Task<bool?> IsRegisteredAsync(CancellationToken ct = default)
    {
        try { return await _client.IsRegisteredAsync(ct); }
        catch (Exception) when (!ct.IsCancellationRequested) { return null; }
    }

    /// <summary>
    /// Has the hub take the groups this node's identity holds now, and a fresh token, with the client's own call: the
    /// client keeps its id and its transfers, and the hub judges each transfer again against the new groups, keeps the ones they
    /// allow and ends the others. It returns once the hub has written both. It may be made at any time, runs in flight or
    /// not. Refused with an <see cref="InvalidOperationException"/> while the client's connection is not up (a connection
    /// that comes back registers by itself, with the groups of that moment), and with a <c>HubRequestFailedException</c> when the
    /// identity holds no group: nothing is written then, and the hub keeps the groups it held until the client's next
    /// token renewal withdraws them.
    /// </summary>
    public Task RefreshRegistrationAsync(CancellationToken ct = default) => _client.RefreshRegistrationAsync(ct);

    public async ValueTask DisposeAsync()
    {
        try { await _client.DisconnectAsync(); } catch { }
        await _client.DisposeAsync();

        // A handle delivered and never wired belongs to no run any more.
        foreach (var (_, tcs) in _handles)
            if (tcs.Task.IsCompletedSuccessfully) await ReleaseAsync(tcs.Task.Result);
        _handles.Clear();
    }
}
