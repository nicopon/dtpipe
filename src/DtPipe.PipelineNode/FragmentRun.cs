using System.Diagnostics;
using System.IO.Pipes;
using Microsoft.Extensions.Logging;
using TransportR.Client;

namespace DtPipe.PipelineNode;

/// <summary>
/// One run of a fragment: its dtpipe child, the named pipes of its excess edges, the relay of each edge
/// between the child's streams and the transfer handle of that edge, and the first fault that ended it.
/// It knows neither the TransportR client the handles come from nor the coordinator: it is given each
/// handle once resolved, and says how it ended.
/// </summary>
/// <remarks>
/// Cancellation is by stream rupture, never by signal - Windows has no console to deliver one to a
/// child: a fault closes the child's own stdio, which is exactly what its own <c>arrow:</c>
/// reader/writer already turns into a truncated-stream exit 1, then the child is killed after a grace
/// period if closing its streams alone did not end it.
/// </remarks>
public sealed class FragmentRun : IAsyncDisposable
{
    private const int GracePeriodMs = 3000;

    /// <summary>How long the relays get to fail on their own once the child has died, before the fragment reports without them.</summary>
    private const int RelayDrainAfterChildFailureMs = 1000;

    /// <summary>How many of the child's last non-empty stderr lines a non-zero exit logs, and how long it waits for them.</summary>
    private const int StderrTailLines = 5;
    private const int StderrTailWaitMs = 2000;

    private readonly FragmentLaunch _options;
    private readonly ILogger _logger;
    private Process _child = null!;

    /// <summary>The child's last non-empty stderr lines, complete once its stderr ends.</summary>
    private Task<IReadOnlyList<string>> _stderrTail = Task.FromResult<IReadOnlyList<string>>([]);

    /// <summary>
    /// One server pipe per excess edge (the second-and-later edge of a direction), keyed by
    /// <see cref="EdgeBinding.Alias"/> — empty for a fragment with at most one inbound and one
    /// outbound edge, which still rides stdin/stdout.
    /// </summary>
    private Dictionary<string, NamedPipeServerStream> _pipes = new(StringComparer.Ordinal);

    private readonly List<Task> _relayTasks = new();
    private readonly Dictionary<string, long> _rowCounts = new();
    private readonly object _rowCountsLock = new();
    private readonly Dictionary<string, TransferProtection> _edgeProtections = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TransferFailureCategory> _edgeFailures = new(StringComparer.Ordinal);
    private int _faulted;

    /// <summary>Completed when the child exits with a non-zero code, whatever its relays are doing.</summary>
    private readonly TaskCompletionSource _childFailed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// The child's exit code, read once by <see cref="ObserveChildExit"/> and published here: no other member reads
    /// <c>Process.ExitCode</c>. It faults, never completes with a code, when the child cannot be observed.
    /// </summary>
    private readonly TaskCompletionSource<int> _childExit = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _ruptured;

    /// <summary>The first fault, origin and reason together: one value, so a reader never sees a reason without its origin.</summary>
    private sealed record FaultInfo(FaultOrigin Origin, string Reason);
    private FaultInfo? _fault;

    private int _wiredCount;
    /// <summary>Wire pushes received, counted on arrival: the coordinator's own view of "fully wired".</summary>
    private int _wireRequests;

    internal FragmentRun(FragmentLaunch options, ILogger logger)
    {
        _options = options;
        _logger = logger;
    }

    /// <summary>The edges this run declares, in order.</summary>
    public IReadOnlyList<EdgeBinding> Edges => _options.Edges;

    public int ChildProcessId => _child.Id;
    public bool ChildHasExited => _child.HasExited;
    public IReadOnlyDictionary<string, long> RowCounts { get { lock (_rowCountsLock) return new Dictionary<string, long>(_rowCounts); } }

    /// <summary>
    /// What the TransportR client reported it applied to the transfer of each edge, by alias, as <see cref="PipelineNode"/> read it when it handed
    /// the run the handle. An edge the client did not list at that moment has no entry: the run says nothing of it rather than guess.
    /// </summary>
    public IReadOnlyDictionary<string, TransferProtection> EdgeProtections { get { lock (_edgeProtections) return new Dictionary<string, TransferProtection>(_edgeProtections); } }

    /// <summary>
    /// The category TransportR gave the failure of each edge's transfer, by alias, read from the <see cref="TransferFailedException"/> a relay
    /// caught; never from its message. An edge whose transfer did not fail, or failed with no category (a cancellation, a framing the counter
    /// refused), has no entry. <see cref="FirstFault"/> keeps the message of the first fault whatever this holds.
    /// </summary>
    public IReadOnlyDictionary<string, TransferFailureCategory> EdgeFailures { get { lock (_edgeFailures) return new Dictionary<string, TransferFailureCategory>(_edgeFailures); } }

    public string? FirstFault => _fault?.Reason;
    public FaultOrigin? Origin => _fault?.Origin;

    /// <summary>True once <see cref="Launch"/> has spawned the child - before that, <see cref="ChildProcessId"/> throws.</summary>
    public bool IsLaunched => _child is not null;

    /// <summary>The Wire requests received so far.</summary>
    public int WireRequests => Volatile.Read(ref _wireRequests);

    /// <summary>Spawns the child and watches it.</summary>
    internal void Launch()
    {
        (_child, _pipes, _stderrTail) = LaunchChild(_options, _logger);
        ObserveChildExit();
        WatchChild();
    }

    /// <summary>Counts a Wire request on arrival, before its handle is awaited.</summary>
    public void NoteWireRequested() => Interlocked.Increment(ref _wireRequests);

    /// <summary>Keeps what the client reported of the transfer of the edge <paramref name="alias"/>, for <see cref="EdgeProtections"/>.</summary>
    internal void NoteProtection(string alias, TransferProtection protection)
    {
        lock (_edgeProtections) _edgeProtections[alias] = protection;
    }

    /// <summary>Keeps the category of the failure of the edge <paramref name="alias"/>'s transfer, for <see cref="EdgeFailures"/>.</summary>
    private void NoteFailure(string alias, TransferFailedException failure)
    {
        lock (_edgeFailures) _edgeFailures[alias] = failure.Category;
    }

    /// <summary>Starts relaying the outbound edge <paramref name="alias"/> through <paramref name="send"/>; true when it was the last edge declared.</summary>
    public bool Wire(string alias, ByteSend send)
    {
        ArgumentNullException.ThrowIfNull(send);
        var edge = _options.Edges.FirstOrDefault(e => e.Alias == alias)
            ?? throw new ArgumentException($"The run declares no edge '{alias}'.", nameof(alias));
        if (edge.Direction != EdgeDirection.Outbound)
            throw new ArgumentException($"Edge '{alias}' is inbound but received an outbound {nameof(ByteSend)} handle.", nameof(send));
        lock (_relayTasks) _relayTasks.Add(Task.Run(() => RelayOutboundAsync(alias, send)));
        return Interlocked.Increment(ref _wiredCount) == _options.Edges.Count;
    }

    /// <summary>Starts relaying the inbound edge <paramref name="alias"/> through <paramref name="receive"/>; true when it was the last edge declared.</summary>
    public bool Wire(string alias, ByteReceive receive)
    {
        ArgumentNullException.ThrowIfNull(receive);
        var edge = _options.Edges.FirstOrDefault(e => e.Alias == alias)
            ?? throw new ArgumentException($"The run declares no edge '{alias}'.", nameof(alias));
        if (edge.Direction != EdgeDirection.Inbound)
            throw new ArgumentException($"Edge '{alias}' is outbound but received an inbound {nameof(ByteReceive)} handle.", nameof(receive));
        lock (_relayTasks) _relayTasks.Add(Task.Run(() => RelayInboundAsync(alias, receive)));
        return Interlocked.Increment(ref _wiredCount) == _options.Edges.Count;
    }

    /// <summary>Starts relaying the edge <paramref name="alias"/> through <paramref name="handle"/>; true when it was the last edge declared.</summary>
    public bool Wire(string alias, object handle)
    {
        if (_options.Edges.All(e => e.Alias != alias))
            throw new ArgumentException($"The run declares no edge '{alias}'.", nameof(alias));
        return handle switch
        {
            ByteSend send => Wire(alias, send),
            ByteReceive receive => Wire(alias, receive),
            _ => throw new ArgumentException($"Unsupported transfer handle type '{handle?.GetType().Name ?? "null"}' for edge '{alias}'.", nameof(handle))
        };
    }

    /// <summary>Short and random, never a readable composed name (alias + run id): on Unix the pipe is a
    /// socket under the host's temp directory, and a long <c>TMPDIR</c> (macOS routinely runs ~60
    /// characters) already leaves little of the 104-character <c>sun_path</c> budget spare. The path is
    /// given whole, since a bare name resolves under the temp directory of whoever opens it and the
    /// child's is its run directory. A Windows pipe lives in one namespace, which no temp directory changes.</summary>
    private static string NewPipeName()
    {
        var name = Guid.NewGuid().ToString("N")[..10];
        return OperatingSystem.IsWindows() ? name : Path.Combine(Path.GetTempPath(), "dtpipe-" + name);
    }

    private static (Process Child, Dictionary<string, NamedPipeServerStream> Pipes, Task<IReadOnlyList<string>> StderrTail) LaunchChild(
        FragmentLaunch options, ILogger logger)
    {
        var inbound = options.Edges.Where(e => e.Direction == EdgeDirection.Inbound).ToList();
        var outbound = options.Edges.Where(e => e.Direction == EdgeDirection.Outbound).ToList();

        // The first edge of each direction keeps riding stdin/stdout - the path already proven;
        // only an excess edge (a join's second source, a fan-out's second sink) needs a pipe of
        // its own, created here as server before the child that connects to it as client starts.
        var pipes = new Dictionary<string, NamedPipeServerStream>(StringComparer.Ordinal);
        var bindInputPairs = new List<string>();
        var bindOutputPairs = new List<string>();

        foreach (var edge in inbound.Skip(1))
        {
            var pipeName = NewPipeName();
            pipes[edge.Alias] = new NamedPipeServerStream(pipeName, PipeDirection.Out, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
            // AliasBindingApplier prepends its own 'arrow:' to this location - adding it here too
            // would double it into 'arrow:arrow:pipe://...' and fail closed with "file not found".
            bindInputPairs.Add($"{edge.Alias}=pipe://{pipeName}");
        }
        foreach (var edge in outbound.Skip(1))
        {
            var pipeName = NewPipeName();
            pipes[edge.Alias] = new NamedPipeServerStream(pipeName, PipeDirection.In, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
            bindOutputPairs.Add($"{edge.Alias}=pipe://{pipeName}");
        }

        var args = new List<string> { "--job", options.FragmentJobPath };
        if (options.EdgesOnly) args.Add(EdgesOnlyEnvironment.Flag);
        if (bindInputPairs.Count > 0) { args.Add("--bind-input"); args.Add(string.Join(",", bindInputPairs)); }
        if (bindOutputPairs.Count > 0) { args.Add("--bind-output"); args.Add(string.Join(",", bindOutputPairs)); }
        // The codec applies to the fragment's 'arrow:-' boundaries: the ones bound above and the first
        // outbound edge, which rides stdout.
        if (!string.IsNullOrEmpty(options.ArrowCompression))
        {
            args.Add("--bind-compression"); args.Add(options.ArrowCompression);
            if (options.ArrowCompressionLevel is { } level)
            {
                args.Add("--bind-compression-level");
                args.Add(level.ToString(System.Globalization.CultureInfo.InvariantCulture));
            }
        }

        if (options.RunDirectory is { } runDir)
            Directory.CreateDirectory(runDir);

        Process? process = null;
        try
        {
            if (options.StartPrewarmed is { } startPrewarmed)
                process = startPrewarmed(args);

            if (process is null)
            {
                var psi = new ProcessStartInfo
                {
                    RedirectStandardInput = true,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                };
                DtPipeProgram.Apply(psi, options.DtPipeExecutable);
                if (options.EdgesOnly) EdgesOnlyEnvironment.Restrict(psi.Environment);
                foreach (var (name, value) in options.ChildEnvironment ?? new Dictionary<string, string>())
                    psi.Environment[name] = value;
                if (options.RunDirectory is { } runDirectory)
                {
                    // A single-file dtpipe extracts its native libraries under the temp directory where nothing else says where
                    // (Windows, or Unix with no HOME): pinned to the host's, so a run directory does not extract them for each run.
                    string? Variable(string name) => psi.Environment.TryGetValue(name, out var value) ? value : null;
                    if (string.IsNullOrEmpty(Variable(BundleExtractDir))
                        && (OperatingSystem.IsWindows() || string.IsNullOrEmpty(Variable("HOME"))))
                        psi.Environment[BundleExtractDir] = Path.Combine(Path.GetTempPath(), ".net");
                    foreach (var name in new[] { "TMPDIR", "TEMP", "TMP" }) psi.Environment[name] = runDirectory;
                    if (options.EdgesOnly) psi.WorkingDirectory = runDirectory;
                }
                foreach (var arg in args) psi.ArgumentList.Add(arg);

                // The fragment's own primary 'arrow:-' already means the child's own stdin/stdout, piped
                // to this node rather than inherited (AliasBindingApplier); no binding flag is needed for
                // it. An excess edge's 'arrow:-' is overridden above instead.
                process = new Process { StartInfo = psi, EnableRaisingEvents = true };
                DtPipeProgram.Start(process);
            }
        }
        catch
        {
            foreach (var pipe in pipes.Values) pipe.Dispose();
            RemoveRunDirectory(options);
            throw;
        }
        var stderrTail = DrainStderrAsync(process, logger);

        // An edge-less direction still has to be a live pipe (never the node's own stdio), but
        // nothing ever wires it: close it, or drain it, so the child cannot block writing to or
        // reading from a pipe nobody is ever going to service.
        if (inbound.Count == 0)
            process.StandardInput.Close();
        if (outbound.Count == 0)
            _ = DrainAsync(process.StandardOutput.BaseStream, logger, "stdout");

        return (process, pipes, stderrTail);
    }

    /// <summary>
    /// Races the excess edge's own <see cref="NamedPipeServerStream.WaitForConnectionAsync()"/>
    /// against the child's own exit: without this, a child that dies before ever connecting to its
    /// bound pipe (an invalid job, a binding error) would block this relay task, and so this whole
    /// node, forever - nothing else was ever going to connect to a server nobody dials into after
    /// its only prospective client is dead.
    /// </summary>
    private async Task<Stream> ConnectPipeAsync(NamedPipeServerStream pipe, string alias)
    {
        var childExited = _child.WaitForExitAsync();
        var connected = pipe.WaitForConnectionAsync();
        if (await Task.WhenAny(connected, childExited) == childExited)
            throw new IOException($"child dtpipe exited before connecting to the named pipe for edge '{alias}'.");
        await connected;
        return pipe;
    }

    /// <summary>
    /// Logs every line of the child's stderr at Debug and keeps its last non-empty lines, which <see cref="WatchChild"/> logs when the
    /// child exits non-zero: a child's cause is at the end of what it prints, after its topology.
    /// </summary>
    private static async Task<IReadOnlyList<string>> DrainStderrAsync(Process process, ILogger logger)
    {
        var tail = new Queue<string>(StderrTailLines);
        string? line;
        try
        {
            while ((line = await process.StandardError.ReadLineAsync()) is not null)
            {
                logger.LogDebug("child stderr: {Line}", line);
                if (string.IsNullOrWhiteSpace(line)) continue;
                if (tail.Count == StderrTailLines) tail.Dequeue();
                tail.Enqueue(line.Trim());
            }
        }
        catch (ObjectDisposedException) { /* process/stream torn down concurrently — nothing left to drain */ }
        return [.. tail];
    }

    private static async Task DrainAsync(Stream stream, ILogger logger, string label)
    {
        var buffer = new byte[4096];
        try
        {
            while (await stream.ReadAsync(buffer) > 0) { }
        }
        catch (Exception ex) when (ex is ObjectDisposedException or IOException)
        {
            logger.LogDebug("draining child's {Label} ended: {Message}", label, ex.Message);
        }
    }

    private async Task RelayOutboundAsync(string alias, ByteSend send)
    {
        var counter = new ArrowIpcRowCounter();
        var buffer = new byte[_options.ReadChunkBytes];
        var sending = false;
        try
        {
            var stream = _pipes.TryGetValue(alias, out var pipe)
                ? await ConnectPipeAsync(pipe, alias)
                : _child.StandardOutput.BaseStream;

            while (true)
            {
                int read = await stream.ReadAsync(buffer);
                if (read == 0) break;
                counter.Feed(buffer.AsSpan(0, read));
                sending = true;
                await send.WriteAsync(buffer.AsMemory(0, read));
                sending = false;
            }

            var exitCode = await _childExit.Task;
            if (exitCode == 0)
            {
                sending = true;
                await send.CompleteAsync();
            }
            else
                Fault(FaultOrigin.Local, $"outbound edge '{alias}': child dtpipe exited {exitCode}");
        }
        catch (ObjectDisposedException) when (sending)
        {
            // The handle itself was disposed under the call: the transfer was torn down, the same
            // as TransferFailedException - not a local failure worth naming as the run's cause.
            Fault(FaultOrigin.Remote, $"outbound edge '{alias}': the transfer was torn down");
        }
        catch (Exception ex) when (ex is TransferFailedException or OperationCanceledException)
        {
            // TransferFailedException is the documented contract for WriteAsync/CompleteAsync. An
            // OperationCanceledException here is never this code's own doing - no cancellation
            // token reaches WriteAsync - so it can only be the transfer failing underneath it, the
            // same as TransferFailedException, though it carries no category.
            if (ex is TransferFailedException failure) NoteFailure(alias, failure);
            Fault(FaultOrigin.Remote, $"outbound edge '{alias}': {ex.Message}");
        }
        catch (Exception ex)
        {
            // Anything else - reading the child's own stdout failed locally.
            Fault(FaultOrigin.Local, $"outbound edge '{alias}': {ex.Message}");
        }
        finally
        {
            lock (_rowCountsLock) _rowCounts[alias] = counter.RowCount;
            if (_pipes.TryGetValue(alias, out var ownPipe)) { try { await ownPipe.DisposeAsync(); } catch { /* best-effort */ } }
            try { await send.DisposeAsync(); } catch { /* best-effort: the fault is already recorded */ }
        }
    }

    private async Task RelayInboundAsync(string alias, ByteReceive receive)
    {
        var counter = new ArrowIpcRowCounter();
        var buffer = new byte[_options.ReadChunkBytes];
        try
        {
            var stream = _pipes.TryGetValue(alias, out var pipe)
                ? await ConnectPipeAsync(pipe, alias)
                : _child.StandardInput.BaseStream;

            while (true)
            {
                int read = await receive.ReadAsync(buffer);
                if (read == 0) break;
                counter.Feed(buffer.AsSpan(0, read));
                await stream.WriteAsync(buffer.AsMemory(0, read));
            }
            await stream.FlushAsync();
            await receive.WaitForCompletionAsync();
        }
        catch (Exception ex) when (ex is TransferFailedException or OperationCanceledException or InvalidDataException)
        {
            // Thrown by receive's own ReadAsync or WaitForCompletionAsync: the child was
            // still fine, the transfer itself failed. OperationCanceledException here is never this
            // code's own doing either, for the same reason as the outbound side. InvalidDataException is
            // the counter refusing the peer's framing. Only TransferFailedException carries a category.
            if (ex is TransferFailedException failure) NoteFailure(alias, failure);
            Fault(FaultOrigin.Remote, $"inbound edge '{alias}': {ex.Message}");
        }
        catch (Exception ex)
        {
            // Anything else - writing to the child's own stdin failed locally (a dead child closes
            // its end of the pipe first).
            Fault(FaultOrigin.Local, $"inbound edge '{alias}': {ex.Message}");
        }
        finally
        {
            lock (_rowCountsLock) _rowCounts[alias] = counter.RowCount;
            // Never synthesises dtpipe's own end-of-stream marker: on success it was already part of
            // the relayed bytes, on failure the child's arrow: reader turns this truncation into its
            // own EndOfStreamException — the propagation this node adds is exactly one closed stream,
            // the primary edge's real stdin or an excess edge's own named pipe, never the other one.
            if (_pipes.TryGetValue(alias, out var ownPipe)) { try { await ownPipe.DisposeAsync(); } catch { /* already closed */ } }
            else { try { _child.StandardInput.Close(); } catch { /* already closed */ } }
            try { await receive.DisposeAsync(); } catch { /* best-effort: the fault is already recorded */ }
        }
    }

    /// <summary>
    /// Records only the first fault: both origin and message come from that single winning call, so
    /// a second relay task's own fault (this fragment can have one inbound and one outbound edge)
    /// never mixes its origin with the first one's message. Every fault ruptures the child at once.
    /// </summary>
    public void Fault(FaultOrigin origin, string reason)
    {
        if (Interlocked.CompareExchange(ref _fault, new FaultInfo(origin, reason), null) is null)
            _logger.LogError("Node faulted ({Origin}): {Reason}", origin, reason);
        Interlocked.Exchange(ref _faulted, 1);
        Rupture();
    }

    /// <summary>
    /// Closes the child's stdin and every named pipe, then kills the child if it has not exited
    /// within the grace period - once, at the first fault. It cannot wait for the relays to finish:
    /// an outbound relay blocked reading a child that has nothing to write (an aggregate over a slow
    /// source) finishes only when that child's stdout closes, which is what the kill brings about.
    /// Closes every pipe regardless of whether its own relay task already did (a harmless second
    /// dispose): an excess edge never wired has no relay task, and its pipe would otherwise sit
    /// listening for a client that is never coming.
    /// </summary>
    private void Rupture()
    {
        var child = _child;
        if (child is null || Interlocked.Exchange(ref _ruptured, 1) != 0) return;

        try { child.StandardInput.Close(); } catch { }
        foreach (var pipe in _pipes.Values) { try { pipe.Dispose(); } catch { } }

        _ = Task.Run(async () =>
        {
            try { await child.WaitForExitAsync().WaitAsync(TimeSpan.FromMilliseconds(GracePeriodMs)); }
            catch (TimeoutException) { try { child.Kill(entireProcessTree: true); } catch { } }
            catch (Exception) { /* disposed with the node: nothing left to kill */ }
        });
    }

    /// <summary>
    /// The one place the child's exit code is read: waits for the exit, reads <c>Process.ExitCode</c> once and
    /// publishes it to <see cref="_childExit"/>. The runtime stores the exit before the code, unlocked, so two
    /// readers woken by the same exit could each see a different code; every reader takes this value instead.
    /// A child that cannot be observed (disposed with the node) faults <see cref="_childExit"/>, never reads as exit 0.
    /// </summary>
    private void ObserveChildExit()
    {
        _ = Task.Run(async () =>
        {
            try
            {
                await WaitForChildExitAsync(CancellationToken.None);
                _childExit.TrySetResult(_child.ExitCode);
            }
            catch (Exception ex) { _childExit.TrySetException(ex); }
        });
    }

    /// <summary>
    /// Watches the child independently of the relays: a child that exits non-zero is this fragment's
    /// own failure from that instant. A relay only notices it on its next read or write, which a
    /// fragment waiting on a silent peer never makes, so without this the fragment would never report.
    /// </summary>
    private void WatchChild()
    {
        _ = Task.Run(async () =>
        {
            try
            {
                var code = await _childExit.Task;
                if (code == 0) return;
                Fault(FaultOrigin.Local, $"child dtpipe exited {code}");
                _childFailed.TrySetResult();
                // The exit code alone says nothing of the cause, which the child printed last; its stderr ends with it.
                IReadOnlyList<string> tail;
                try { tail = await _stderrTail.WaitAsync(TimeSpan.FromMilliseconds(StderrTailWaitMs)); }
                catch (TimeoutException) { tail = []; }
                _logger.LogWarning("child dtpipe exited {Code}; the end of its stderr:{Tail}", code,
                    tail.Count == 0 ? " nothing" : string.Concat(tail.Select(l => Environment.NewLine + "  " + l)));
            }
            catch (Exception) { /* disposed with the node: nothing left to watch */ }
        });
    }

    /// <summary>
    /// Waits for every wired edge to finish relaying - a fault has already ruptured the child - then
    /// for the child itself. Returns the child's own exit code, or 1 if the fragment faulted. A relay
    /// still waiting on its peer once the child has failed gets a short delay to fail on its own, then
    /// is left behind: the coordinator's teardown ends its transfer.
    /// </summary>
    public async Task<int> RunToCompletionAsync(CancellationToken ct = default)
    {
        Task[] tasks;
        lock (_relayTasks) tasks = _relayTasks.ToArray();
        var relays = Task.WhenAll(tasks);
        if (await Task.WhenAny(relays, _childFailed.Task) != relays)
            await Task.WhenAny(relays, Task.Delay(RelayDrainAfterChildFailureMs, ct));

        if (_faulted != 0)
        {
            Rupture();
            try { _child.StandardOutput.Close(); } catch { }
        }

        var exitCode = await _childExit.Task.WaitAsync(ct);
        return _faulted != 0 ? Math.Max(exitCode, 1) : exitCode;
    }

    /// <summary>
    /// <c>Process.WaitForExitAsync</c> alone can stay pending after the process has exited, which would
    /// hold the fragment's <c>Exited</c> report - and the run's verdict - back for good. Polling
    /// <c>HasExited</c> beside it bounds that.
    /// </summary>
    private async Task WaitForChildExitAsync(CancellationToken ct)
    {
        var exited = _child.WaitForExitAsync(ct);
        while (!exited.IsCompleted && !_child.HasExited)
            await Task.WhenAny(exited, Task.Delay(ExitPollMs, ct));
        if (exited.IsFaulted || exited.IsCanceled) await exited;
    }

    private const int ExitPollMs = 200;

    /// <summary>Runs <see cref="RunToCompletionAsync"/> and says how the run ended, as the coordinator is told.</summary>
    public async Task<FragmentOutcome> CompleteAsync(CancellationToken ct = default)
    {
        var exitCode = await RunToCompletionAsync(ct);
        return new FragmentOutcome(exitCode, Origin, FirstFault, RowCounts, EdgeProtections, EdgeFailures);
    }

    public ValueTask DisposeAsync()
    {
        // A launch that could not start its child leaves nothing to tear down.
        if (_child is null) return ValueTask.CompletedTask;

        if (!_child.HasExited)
        {
            try { _child.Kill(entireProcessTree: true); } catch { }
            // Windows keeps a directory a live process works in: the run directory goes once the child has gone.
            try { _child.WaitForExit(GracePeriodMs); } catch { }
        }
        _child.Dispose();
        foreach (var pipe in _pipes.Values) { try { pipe.Dispose(); } catch { } }
        RemoveRunDirectory(_options);
        return ValueTask.CompletedTask;
    }

    private const string BundleExtractDir = "DOTNET_BUNDLE_EXTRACT_BASE_DIR";

    private static void RemoveRunDirectory(FragmentLaunch options)
    {
        if (options.RunDirectory is not { } runDirectory) return;
        try { Directory.Delete(runDirectory, recursive: true); }
        catch (DirectoryNotFoundException) { }
        catch (Exception) { /* best-effort: a file the child left open on Windows */ }
    }
}
