using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.Logging;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// The run protocol of one replica: what it does with the coordinator's <c>Launch</c>, <c>Wire</c>, <c>Cancel</c>,
/// <c>Check</c> and <c>Kill</c>, and how it reports <c>Exited</c>. The replica's TransportR side is one
/// <see cref="PipelineNode"/> at a time (<see cref="UseNode"/>); each run is a <see cref="FragmentRun"/> in a table keyed by (run, fragment). Every
/// handler answers as soon as it has received the message and never waits for a transfer or for a run: the node
/// channel's client handles messages one after another, and the coordinator bounds each answer. A run ends in
/// one place, <see cref="CompleteAndReportAsync"/>: it is reported, then thrown away.
/// </summary>
internal sealed class ReplicaRuns : IAsyncDisposable
{
    private sealed class Entry(
        FragmentRun run, FragmentSpec spec, string jobPath, PipelineNode node, string launchToken, IReadOnlyDictionary<string, string> cursorFiles)
    {
        /// <summary>The state file of each sink branch that tracks a cursor, by alias.</summary>
        public IReadOnlyDictionary<string, string> CursorFiles { get; } = cursorFiles;

        public FragmentRun Run { get; } = run;
        public PipelineNode Node { get; } = node;
        public FragmentSpec Spec { get; } = spec;
        public string JobPath { get; } = jobPath;

        /// <summary>The file the child writes its refusal of a source in, read before the run's directory goes; null when it was given none.</summary>
        public string? SchemaRefusalPath { get; init; }

        /// <summary>The rule each source is held to by the contract of its launch, by branch (<see cref="FragmentContracts.Arm"/>).</summary>
        public required IReadOnlyDictionary<string, string> Held { get; init; }

        /// <summary>The token the coordinator minted for the launch that started this child, returned in its report.</summary>
        public string LaunchToken { get; } = launchToken;
        public int CompletionStarted;
        public readonly CancellationTokenSource Unwired = new();
    }

    private readonly HubConnection _channel;
    private volatile PipelineNode? _node;
    private readonly string _name;
    private readonly string _dtpipe;
    private readonly IReadOnlyDictionary<string, string> _environment;
    private readonly string _jobsDirectory;
    private readonly Func<FragmentSpec, (string? Yaml, string? Reason)> _intake;
    private readonly Func<string, string, ILogger> _loggerOf;
    private readonly ILogger _logger;
    private readonly TimeSpan _unwiredTimeout;
    private readonly bool _faultInjection;
    private readonly string _arrowCompression;
    private readonly int? _arrowCompressionLevel;
    private readonly int _readChunkBytes;

    // A runner's: each child runs under --edges-only, in its run directory.
    private readonly bool _edgesOnly;

    // The node's dtpipe holds a source to a schema it is handed and writes why it refused one: false leaves both out of a launch.
    private readonly bool _launchContracts;
    private readonly FragmentStandbyPool? _standbyPool;

    // The bound on the runs held at once (0 for none), and the runs admitted under it: taken before the child starts and given back
    // when the launch fails or the run leaves _runs, so two launches handled at once cannot both take the last place.
    private readonly int _maxRuns;
    private readonly object _admission = new();
    private int _admitted;

    private readonly ConcurrentDictionary<(string RunId, string Fragment), Entry> _runs = new();
    private readonly List<FragmentExit> _held = [];

    // Counts the announcements the coordinator accepted: a report that was in flight when one landed is sent again, not held for the next.
    private int _announcements;

    private static readonly TimeSpan ReportTimeout = TimeSpan.FromSeconds(30);

    public ReplicaRuns(
        HubConnection channel, PipelineNode node, string name, string dtpipe, IReadOnlyDictionary<string, string> environment, string jobsDirectory,
        Func<FragmentSpec, (string? Yaml, string? Reason)> intake, Func<string, string, ILogger> loggerOf, ILogger logger, TimeSpan unwiredTimeout,
        bool faultInjection = false, string arrowCompression = "lz4", int? arrowCompressionLevel = null, int readChunkBytes = 262144,
        bool edgesOnly = false, int maxRuns = 0, FragmentStandbyPool? standbyPool = null, bool launchContracts = false)
    {
        _edgesOnly = edgesOnly;
        _launchContracts = launchContracts;
        _maxRuns = maxRuns;
        _standbyPool = standbyPool;
        (_channel, _node, _name, _dtpipe, _environment, _jobsDirectory) = (channel, node, name, dtpipe, environment, jobsDirectory);
        (_intake, _loggerOf, _logger, _unwiredTimeout, _faultInjection) = (intake, loggerOf, logger, unwiredTimeout, faultInjection);
        _arrowCompression = arrowCompression;
        _arrowCompressionLevel = arrowCompressionLevel;
        _readChunkBytes = readChunkBytes;
        Directory.CreateDirectory(_jobsDirectory);
    }

    /// <summary>
    /// The TransportR client new runs are launched and wired with: null once it was dropped, until another is registered. A
    /// run keeps the node it was launched with, so a transfer is never claimed from another client's book.
    /// </summary>
    public void UseNode(PipelineNode? node) => _node = node;

    /// <summary>
    /// Answers the coordinator's run messages on the node channel: the one table from message to method, for the agent
    /// and for anything that stands in for one. Each handler returns as soon as it has received the message.
    /// </summary>
    public void Bind()
    {
        _channel.On<LaunchRequest, LaunchResult>(NodeChannel.Launch, request => LaunchAsync(request));
        _channel.On<string, string, string, string, bool>(NodeChannel.Wire, (runId, fragment, alias, transferId) =>
            Task.FromResult(Wire(runId, fragment, alias, transferId)));
        _channel.On<string, string, bool>(NodeChannel.Cancel, (runId, fragment) => Task.FromResult(Cancel(runId, fragment)));
        _channel.On<FragmentSpec, FragmentCheck>(NodeChannel.Check, spec => Task.FromResult(Check(spec)));
        _channel.On<string, int>(NodeChannel.Kill, fragment => Task.FromResult(Kill(fragment)));
    }

    /// <summary>The runs in flight on this replica.</summary>
    public int Count => _runs.Count;

    /// <summary>Raised when the last run in flight is gone.</summary>
    public event Action? Idle;

    /// <summary>A run of <paramref name="fragment"/> in flight, if any.</summary>
    public FragmentRun? Find(string fragment) => _runs.FirstOrDefault(r => r.Key.Fragment == fragment).Value?.Run;

    /// <summary>Whether this replica would run <paramref name="spec"/>, spawning nothing: the decision <see cref="LaunchAsync"/> makes first.</summary>
    public FragmentCheck Check(FragmentSpec spec)
    {
        var (yaml, reason) = _intake(spec);
        return new FragmentCheck(yaml is not null, reason);
    }

    /// <summary>
    /// Decides the fragment (the node composes its job from its own bricks, and runs only what its own policy allows),
    /// writes the job and spawns the child. A refusal is an answer, not a failure: the replica ran nothing.
    /// </summary>
    public async Task<LaunchResult> LaunchAsync(LaunchRequest request)
    {
        lock (_admission)
        {
            if (_maxRuns > 0 && _admitted >= _maxRuns)
            {
                _logger.LogWarning("Refusing {Fragment} of {RunId}: {Count} runs are held, the most MaxRuns allows", request.Spec.Fragment, request.RunId, _maxRuns);
                return new LaunchResult(false, $"{_name} already holds {_maxRuns} runs, the most its MaxRuns setting allows.");
            }
            _admitted++;
        }
        LaunchResult result;
        try
        {
            result = await LaunchAdmittedAsync(request);
        }
        catch
        {
            Release();
            throw;
        }
        if (!result.Started) Release();
        return result;
    }

    private void Release()
    {
        lock (_admission) _admitted--;
    }

    private async Task<LaunchResult> LaunchAdmittedAsync(LaunchRequest request)
    {
        var spec = request.Spec;
        var key = (request.RunId, spec.Fragment);
        if (_runs.ContainsKey(key)) return new LaunchResult(false, $"{spec.Fragment} already runs in {request.RunId}.");
        if (_node is not { } node) return new LaunchResult(false, "this replica holds no data plane client.");

        var (yaml, reason) = _intake(spec);
        if (yaml is null)
        {
            _logger.LogWarning("Refusing {Fragment} of {RunId}: {Reason}", spec.Fragment, request.RunId, reason);
            return new LaunchResult(false, reason);
        }

        // A runner's child gets none of the node's variables: its job is a designer's text, and a runner hosts no data to name.
        IReadOnlyDictionary<string, string> environment = _edgesOnly ? new Dictionary<string, string>() : _environment;
        if (_maxRuns > 1)
            environment = new Dictionary<string, string>(environment, StringComparer.Ordinal) { ["DTPIPE_MAX_RUNS"] = _maxRuns.ToString(System.Globalization.CultureInfo.InvariantCulture) };
        if (request.Cursor is { } cursor)
        {
            if (CursorValues.Refusal(cursor.Type, cursor.Value) is { } refusal)
                return new LaunchResult(false, $"the cursor value for {spec.Fragment} is refused: {refusal}");
            environment = new Dictionary<string, string>(environment, StringComparer.Ordinal) { [FragmentCursors.OverrideVariable] = cursor.Value };
        }
        // The values of the run's parameters go to this child alone, judged against the declarations of the bricks this node composed
        // the job from. A runner has no brick and takes no value, and a fragment written as a job has no declaration of the node's own.
        if (request.Parameters is { Count: > 0 } parameters)
        {
            if (_edgesOnly || spec.Units is null)
                return new LaunchResult(false, $"{spec.Fragment} is not a fragment of bricks, so it takes no parameter value.");
            if (FragmentParameters.Refusal(yaml, parameters) is { } refusal)
                return new LaunchResult(false, $"the parameter values for {spec.Fragment} are refused: {refusal}");
            environment = new Dictionary<string, string>(environment, StringComparer.Ordinal) { [ParameterValues.Variable] = FragmentParameters.Text(parameters) };
        }

        // Only a job this node composed from its bricks, by a dtpipe that takes it, is held to a contract.
        var contracts = _launchContracts && spec.Units is not null ? request.Contracts : null;
        if (contracts is not null && FragmentContracts.Refusal(yaml, spec.Units!, contracts, request.Parameters) is { } unheld) return new LaunchResult(false, unheld);

        var stem = SafeFileName($"{request.RunId}-{spec.Fragment}");
        var jobPath = Path.Combine(_jobsDirectory, stem + ".yaml");
        var runDirectory = Path.Combine(_jobsDirectory, stem);
        IReadOnlyDictionary<string, string> cursorFiles = new Dictionary<string, string>();
        try
        {
            if (spec.Units is not null) (yaml, cursorFiles) = FragmentCursors.Arm(yaml, _jobsDirectory, stem);
            IReadOnlyDictionary<string, string> held = new Dictionary<string, string>();
            if (contracts is not null) (yaml, held) = FragmentContracts.Arm(yaml, spec.Units!, contracts, request.Parameters, runDirectory);
            await File.WriteAllTextAsync(jobPath, yaml, new UTF8Encoding(false));
            var cursorValue = request.Cursor?.Value;
            var paramValues = request.Parameters is { Count: > 0 } pv ? pv : null;
            var launch = new FragmentLaunch
            {
                DtPipeExecutable = _dtpipe,
                FragmentJobPath = jobPath,
                ChildEnvironment = environment,
                ArrowCompression = _arrowCompression,
                ArrowCompressionLevel = _arrowCompressionLevel,
                ReadChunkBytes = _readChunkBytes,
                RunDirectory = runDirectory,
                EdgesOnly = _edgesOnly,
                SchemaRefusalPath = _launchContracts && spec.Units is not null ? FragmentContracts.RefusalPath(runDirectory) : null,
                StartPrewarmed = _standbyPool is { } pool
                    ? args => pool.TryClaim(args, runDirectory, cursorValue, paramValues)
                    : null,
                Edges = spec.Edges
                    .Select(e => new EdgeBinding(e.Alias, e.Direction == FragmentEdgeDirection.Inbound ? EdgeDirection.Inbound : EdgeDirection.Outbound))
                    .ToList(),
            };
            var entry = new Entry(node.Launch(launch, _loggerOf(request.RunId, spec.Fragment)), spec, jobPath, node, request.LaunchToken, cursorFiles)
            {
                SchemaRefusalPath = launch.SchemaRefusalPath,
                Held = held,
            };
            if (!_runs.TryAdd(key, entry))
            {
                await entry.Run.DisposeAsync();
                return new LaunchResult(false, $"{spec.Fragment} already runs in {request.RunId}.");
            }
            _logger.LogInformation("Running {Fragment} of {RunId} ({Edges}){Cursor}{Parameters}{Contracts}", spec.Fragment, request.RunId,
                string.Join(", ", spec.Edges.Select(e => $"{e.Direction} {e.Alias}")),
                request.Cursor is { } start ? $", its source starting from {start.Column} {start.Value}" : "",
                request.Parameters is { Count: > 0 } given ? $", with {ParameterSets.Show(given)}" : "",
                held.Count > 0 ? $", holding {string.Join(", ", held.Keys)} to the contract observed last" : "");
            if (spec.Edges.Count == 0) StartCompletion(key, entry);
            else _ = AbandonIfUnwiredAsync(key, entry);
            return new LaunchResult(true);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Could not start {Fragment} of {RunId}", spec.Fragment, request.RunId);
            TryDelete(jobPath);
            foreach (var file in cursorFiles.Values) TryDelete(file);
            try { Directory.Delete(runDirectory, recursive: true); } catch (Exception) { /* best-effort: gone with the child that did not start */ }
            return new LaunchResult(false, $"could not start dtpipe: {ex.Message}");
        }
    }

    /// <summary>
    /// Hands one edge of a run its transfer, in the background: the handle of the transfer is delivered by TransportR
    /// on its own schedule, and this answers at once. False when the replica knows no such run or edge.
    /// </summary>
    public bool Wire(string runId, string fragment, string alias, string transferId)
    {
        if (!_runs.TryGetValue((runId, fragment), out var entry) || entry.Run.Edges.All(e => e.Alias != alias)) return false;
        entry.Run.NoteWireRequested();
        // Every edge asked for: the run is the coordinator's to finish, not to abandon for want of a Wire.
        if (entry.Run.WireRequests >= entry.Run.Edges.Count) entry.Unwired.Cancel();
        _ = WireInBackgroundAsync((runId, fragment), entry, alias, transferId);
        return true;
    }

    private async Task WireInBackgroundAsync((string RunId, string Fragment) key, Entry entry, string alias, string transferId)
    {
        try
        {
            // A client dropped since the launch carries no transfer: the run fails now, not after the wait for a handle that cannot come.
            if (!ReferenceEquals(entry.Node, _node))
            {
                entry.Run.Fault(FaultOrigin.Remote, $"the replica's data plane client was dropped before edge '{alias}' was wired");
                StartCompletion(key, entry);
                return;
            }
            var lastEdge = await entry.Node.WireAsync(entry.Run, alias, transferId);
            // Once every declared edge is relaying, the run goes to completion and reports on its own.
            if (lastEdge || entry.Run.WireRequests >= entry.Run.Edges.Count && entry.Run.Origin is not null) StartCompletion(key, entry);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Wiring edge {Alias} of {Fragment} in {RunId} failed", alias, key.Fragment, key.RunId);
            entry.Run.Fault(FaultOrigin.Local, $"wiring edge '{alias}' failed: {ex.Message}");
            StartCompletion(key, entry);
        }
    }

    /// <summary>
    /// The coordinator abandons the run. A fragment wired on every edge is already completing on its own, and its torn-down
    /// transfers fault it - but only once a relay touches them, which a child with nothing to write never makes happen: its
    /// fault is <see cref="FaultOrigin.Remote"/>, the run ended around it. A fragment not yet fully wired has nothing else
    /// to finish it, so it is faulted <see cref="FaultOrigin.Local"/> and run to completion; the coordinator excludes that
    /// one from cause and consequence. Judged on the <c>Wire</c> messages received, as the coordinator judges on the ones
    /// it sent. False when the replica knows no such run.
    /// </summary>
    public bool Cancel(string runId, string fragment)
    {
        if (!_runs.TryGetValue((runId, fragment), out var entry)) return false;
        if (entry.Run.WireRequests == entry.Run.Edges.Count)
        {
            entry.Run.Fault(FaultOrigin.Remote, "run torn down by the coordinator");
            return true;
        }
        entry.Run.Fault(FaultOrigin.Local, "cancelled by coordinator before this fragment opened any transfer");
        StartCompletion((runId, fragment), entry);
        return true;
    }

    /// <summary>
    /// Fault injection: kills the child of every run of <paramref name="fragment"/>, the way a crashed host would, and says how many it
    /// killed. A host that did not enable fault injection kills none, even when a run of the fragment is in flight: it answers 0 and
    /// logs a warning that names the setting.
    /// </summary>
    public int Kill(string fragment)
    {
        if (!_faultInjection)
        {
            _logger.LogWarning(
                "Declining to kill the child of {Fragment}: this host did not enable fault injection (DtPipeNodeOptions.FaultInjection, DtPipeNode__FaultInjection)",
                fragment);
            return 0;
        }

        var killed = 0;
        foreach (var (key, entry) in _runs)
        {
            if (key.Fragment != fragment || entry.Run is not { IsLaunched: true, ChildHasExited: false } run) continue;
            try
            {
                Process.GetProcessById(run.ChildProcessId).Kill(entireProcessTree: false);
                killed++;
            }
            catch (Exception) { /* already gone */ }
        }
        _logger.LogWarning("Killed {Count} dtpipe child(ren) of {Fragment}", killed, fragment);
        return killed;
    }

    private void StartCompletion((string RunId, string Fragment) key, Entry entry)
    {
        if (Interlocked.Exchange(ref entry.CompletionStarted, 1) == 1) return;
        _ = Task.Run(() => CompleteAndReportAsync(key, entry));
    }

    /// <summary>A run launched and not wired by <c>UnwiredRunTimeout</c> (the coordinator is gone, or gave up on it) is abandoned.</summary>
    private async Task AbandonIfUnwiredAsync((string RunId, string Fragment) key, Entry entry)
    {
        try { await Task.Delay(_unwiredTimeout, entry.Unwired.Token); }
        catch (OperationCanceledException) { return; }
        _logger.LogWarning("{Fragment} of {RunId} was never wired within {Timeout}; abandoning it", key.Fragment, key.RunId, _unwiredTimeout);
        entry.Run.Fault(FaultOrigin.Local, $"the coordinator did not wire this fragment within {_unwiredTimeout}");
        StartCompletion(key, entry);
    }

    private async Task CompleteAndReportAsync((string RunId, string Fragment) key, Entry entry)
    {
        try
        {
            var outcome = await entry.Run.CompleteAsync();
            await ReportAsync(ExitOf(
                key.RunId, key.Fragment, entry.LaunchToken, outcome, outcome.ExitCode == 0 ? FragmentCursors.Read(entry.CursorFiles, _logger) : null,
                outcome.ExitCode != 0 && entry.SchemaRefusalPath is { } refusal ? FragmentContracts.Read(refusal, entry.Held, _logger) : null));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "{Fragment} of {RunId} could not be completed", key.Fragment, key.RunId);
        }
        finally
        {
            await DiscardAsync(key, entry);
        }
    }

    /// <summary>
    /// What a run reports when it ends. The protection of each edge is what the client reported for that edge's transfer
    /// (<see cref="FragmentRun.EdgeProtections"/>), in the words of <see cref="DataPlaneProtections"/>: never the node's setting or its
    /// announcement, which the client may not apply, and no entry for an edge the client reported nothing of. The failure of each edge is
    /// the category the client gave its transfer's failure (<see cref="FragmentRun.EdgeFailures"/>), in the words of
    /// <see cref="TransferFailures"/>: no entry for an edge that failed with none, and never the message, which stays in the first fault.
    /// </summary>
    internal static FragmentExit ExitOf(
        string runId, string fragment, string launchToken, FragmentOutcome outcome, IReadOnlyDictionary<string, CursorReport>? cursors,
        SchemaRefusal? schemaRefusal = null) =>
        new(runId, fragment, outcome.ExitCode, OriginWord(outcome.Origin), outcome.FirstFault, outcome.RowCounts, launchToken, cursors,
            EndToEndKey.WordsOf(outcome.EdgeProtections), TransferFailureWords.WordsOf(outcome.EdgeFailures), schemaRefusal);

    /// <summary>The word a fault's origin travels as: <c>Remote</c> for a fault of the run's transfer, <c>Local</c> for any other and for a run with none.</summary>
    internal static string OriginWord(FaultOrigin? origin) => origin == FaultOrigin.Remote ? ExitOrigins.Remote : ExitOrigins.Local;

    /// <summary>
    /// Tells the coordinator how a run ended. A report that cannot be delivered, or that reaches a connection the coordinator
    /// does not know, is held and sent once after the next successful announcement; one the coordinator says it did not admit
    /// is not sent again. A report that was in flight when an announcement was accepted is sent again at once: the connection it
    /// went out on may be the one that was just accepted.
    /// </summary>
    private async Task ReportAsync(FragmentExit exit)
    {
        for (var attempt = 0; ; attempt++)
        {
            var announced = Volatile.Read(ref _announcements);
            try
            {
                switch (await SendAsync(exit))
                {
                    case ExitedAck.Accepted:
                        return;
                    case ExitedAck.NotAdmitted:
                        _logger.LogWarning("The coordinator did not admit this replica for {Fragment} of {RunId}", exit.Fragment, exit.RunId);
                        return;
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to report Exited for {Fragment} of {RunId}; it is sent after the next announcement", exit.Fragment, exit.RunId);
            }

            lock (_held)
            {
                if (attempt > 0 || Volatile.Read(ref _announcements) == announced)
                {
                    _held.Add(exit);
                    return;
                }
            }
        }
    }

    private async Task<ExitedAck> SendAsync(FragmentExit exit)
    {
        if (_channel.State != HubConnectionState.Connected) throw new InvalidOperationException("The node channel is not connected.");
        using var bounded = new CancellationTokenSource(ReportTimeout);
        return await _channel.InvokeAsync<ExitedAck>(NodeChannel.Exited, exit, bounded.Token);
    }

    /// <summary>The replica was accepted by the coordinator again: sends, once, the reports it could not deliver before.</summary>
    public async Task OnAnnouncedAsync()
    {
        Interlocked.Increment(ref _announcements);
        FragmentExit[] held;
        lock (_held)
        {
            held = [.. _held];
            _held.Clear();
        }
        foreach (var exit in held)
        {
            try
            {
                if (await SendAsync(exit) != ExitedAck.Accepted)
                    _logger.LogWarning("The coordinator did not take the held report of {Fragment} of {RunId}", exit.Fragment, exit.RunId);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "The held report of {Fragment} of {RunId} could not be delivered", exit.Fragment, exit.RunId);
            }
        }
    }

    private async Task DiscardAsync((string RunId, string Fragment) key, Entry entry)
    {
        if (!_runs.TryRemove(key, out _)) return;
        Release();
        entry.Unwired.Cancel();
        try { await entry.Run.DisposeAsync(); } catch (Exception) { /* best-effort */ }
        TryDelete(entry.JobPath);
        foreach (var file in entry.CursorFiles.Values) TryDelete(file);
        if (_runs.IsEmpty)
        {
            _standbyPool?.WarmInBackground();
            Idle?.Invoke();
        }
    }

    /// <summary>An orderly stop throws every run away, so no dtpipe child outlives the host.</summary>
    public async ValueTask DisposeAsync()
    {
        foreach (var (key, entry) in _runs.ToArray())
        {
            if (!_runs.TryRemove(key, out _)) continue;
            Release();
            entry.Unwired.Cancel();
            try { await entry.Run.DisposeAsync(); } catch (Exception) { /* shutting down */ }
            TryDelete(entry.JobPath);
            foreach (var file in entry.CursorFiles.Values) TryDelete(file);
        }
    }

    private static void TryDelete(string path)
    {
        try { File.Delete(path); }
        catch (Exception) { /* best-effort */ }
    }

    private static string SafeFileName(string name) =>
        string.Concat(name.Select(c => char.IsLetterOrDigit(c) || c is '-' or '_' or '.' ? c : '_'));
}
