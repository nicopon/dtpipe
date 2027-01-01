using System.Text.Json.Serialization;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Library;

/// <summary>
/// What a binding's mode found of its brick, a <see cref="BindingVerdicts"/> word and its report. <see cref="Blocking"/>: the verdict
/// that refuses a run, <see cref="BindingVerdicts.Breaking"/> or <see cref="BindingVerdicts.Unread"/> (nothing recent says what the brick
/// produces, which is no verdict on it but never lets a run through). <see cref="Contract"/> is what a run that starts on the verdict holds
/// its source to, null for a sink: what the source was observed to produce when the verdict was given, never the pinned one, or, on
/// <see cref="BindingVerdicts.Unobserved"/> alone, the pinned one, since nothing else is known of the source. It is shown nowhere.
/// </summary>
public sealed record BindingVerdict(string Verdict, string Report = "")
{
    [JsonIgnore]
    public string? Contract { get; init; }

    public bool Blocking => Verdict is BindingVerdicts.Breaking or BindingVerdicts.Unread;
}

/// <summary>
/// What is known of a bound brick's contract without waiting for its node. <see cref="Verdict"/> is what the binding's mode finds of the
/// last observation that could be read, made at <see cref="ReadAt"/>, and null when there is none that still counts;
/// <see cref="Failure"/> says why the last attempt failed, <see cref="BindingVerdicts.Unread"/> or <see cref="BindingVerdicts.Unobserved"/>
/// with its report, and is null when it did not. Neither: the first one is being made.
/// </summary>
public sealed record BindingObservation(BindingVerdict? Verdict, DateTimeOffset ReadAt, BindingVerdict? Failure);

/// <summary>
/// The contracts of the bound bricks, as their nodes observe them. A brick pinned with a contract is observed whatever its version: its
/// text may stand still while its source moves. A source's node reads the contract it produces now (<c>ObserveBrick</c>), which is
/// the pinned one when their hashes agree, and otherwise says how the two differ (<c>CheckSource</c>); a sink's checks its target against
/// the pinned contract (<c>CheckSink</c>). The server runs no dtpipe.
/// <para>
/// An observation belongs to the brick, its version and the pin, never to a pipeline: the pipelines that pin one contract share it, and
/// each binding's mode judges it. It counts for <see cref="CoordinatorServerOptions.HealthContractMaxAge"/>. Only a health read
/// (<see cref="Observe"/>, which starts one in the background and never waits) or a launch (<see cref="VerdictAsync"/>, which waits for it)
/// makes one: nothing here asks a node of its own accord. While a new one is made, and when it fails, the last one that could be read
/// holds, until <see cref="AgesUntilLost"/> ages have passed over it.
/// </para>
/// <para>
/// Once nothing holds any more, what ended the last attempt decides. Time alone (a slow first row, no place for the read, on the node or
/// here) says nothing of the brick: the run goes ahead, its source held to the pinned contract by its own node. An error of the source and
/// a node that is away refuse it.
/// </para>
/// <para>
/// A pin without a contract gives nothing to observe, and a tolerant binding refuses nothing: a launch asks no node for either.
/// </para>
/// </summary>
public class BindingVerifier(BrickCatalog bricks, NodeRequests nodes, EventBus bus, CoordinatorServerOptions options, TimeProvider? time = null)
{
    /// <summary>The event published when an observation ends: what the health says of the brick may have changed.</summary>
    public const string Subject = "health";

    /// <summary>How many ages an observation that cannot be renewed still counts for.</summary>
    public const int AgesUntilLost = 3;

    /// <summary>How long a node has to answer a question once it is sent.</summary>
    private static readonly TimeSpan NodeBound = TimeSpan.FromSeconds(40);

    /// <summary>How long a launch waits for an observation, its turn among the node's reads included.</summary>
    private static readonly TimeSpan LaunchBound = TimeSpan.FromSeconds(80);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly TimeSpan _age = options.HealthContractMaxAge;

    // A node that fails is asked again no sooner than a health read is computed anew.
    private readonly TimeSpan _retry = options.HealthMaxAge < options.HealthContractMaxAge ? options.HealthMaxAge : options.HealthContractMaxAge;

    private readonly object _lock = new();
    private readonly Dictionary<(string Node, string Brick, string Version, BindingPin Pin), Watch> _watches = new();
    private readonly Dictionary<(string Node, string Brick, string Version), Task<BrickObservation>> _observing = new();

    /// <summary>What was observed of one brick against one pin, before any mode judges it; guarded by the lock.</summary>
    private sealed class Watch
    {
        public BindingVerdict? Found;
        public DateTimeOffset ReadAt;

        /// <summary>A run refused the source on what was found: it is read again before it is believed, however recent.</summary>
        public bool Outdated;
        public BindingVerdict? Failure;
        public DateTimeOffset FailedAt;
        public Task? Reading;
    }

    /// <summary>
    /// What a launch is told of <paramref name="binding"/>. An observation that is recent lets it through as it stands; one that is
    /// absent, old or would refuse the run is made again first, so that a source put right is not refused on what it was.
    /// </summary>
    public async Task<BindingVerdict> VerdictAsync(Binding binding, CancellationToken ct)
    {
        var mode = Bindings.ModeOf(binding);
        if (mode == BindingModes.Strict && binding.Pin?.Contract is null) return new BindingVerdict(BindingVerdicts.Exact);
        if (bricks.Find($"{binding.Node}/{binding.Brick}") is not { } brick)
            return new BindingVerdict(BindingVerdicts.Unread, $"{binding.Node} offers no brick '{binding.Brick}'{bricks.DidYouMean(binding.Node, binding.Brick)}.");
        if (binding.Pin is not { } pin)
            return new BindingVerdict(BindingVerdicts.Unread, "No check has pinned this binding.");
        if (mode == BindingModes.Tolerant || pin.Contract is null)
            return new BindingVerdict(
                pin.Version == brick.Version ? BindingVerdicts.Unchanged : mode == BindingModes.Tolerant ? BindingVerdicts.Tolerated : BindingVerdicts.Unpinned);

        Watch watch;
        Task reading;
        lock (_lock)
        {
            watch = WatchOf(brick, pin);
            if (watch.Found is { } found && !watch.Outdated && _time.GetUtcNow() - watch.ReadAt < _age && Under(mode, found) is { Blocking: false } verdict) return verdict;
            reading = watch.Reading ??= Task.Run(() => ReadAsync(watch, brick, pin), CancellationToken.None);
        }
        BindingVerdict? late = null;
        try { await reading.WaitAsync(LaunchBound, _time, ct); }
        catch (TimeoutException) { late = Unanswered(brick, LaunchBound); }
        lock (_lock)
        {
            var failure = late ?? watch.Failure;
            if (watch.Found is { } found && (failure is null || !Lost(watch))) return Under(mode, found);
            return failure is { Verdict: BindingVerdicts.Unobserved } && brick.Kind == BrickKind.Source
                ? failure with { Contract = pin.Contract }
                : failure ?? new BindingVerdict(BindingVerdicts.Unread);
        }
    }

    /// <summary>
    /// What is known of the brick of <paramref name="binding"/>, or null when nothing observes it (a pin without a contract, a brick no
    /// connected node offers). It waits for no node: an observation that is due starts in the background and publishes <see cref="Subject"/> when it ends.
    /// </summary>
    public BindingObservation? Observe(Binding binding)
    {
        if (binding.Pin is not { Contract: not null } pin || bricks.Find($"{binding.Node}/{binding.Brick}") is not { } brick) return null;
        lock (_lock)
        {
            var watch = WatchOf(brick, pin);
            var now = _time.GetUtcNow();
            if ((watch.Found is null || watch.Outdated || now - watch.ReadAt >= _age) && (watch.Failure is null || now - watch.FailedAt >= _retry))
                watch.Reading ??= Task.Run(() => ReadAsync(watch, brick, pin));
            var counts = watch.Found is not null && (watch.Failure is null || !Lost(watch));
            return new BindingObservation(counts ? Under(Bindings.ModeOf(binding), watch.Found!) : null, watch.ReadAt, watch.Failure);
        }
    }

    /// <summary>
    /// Says that a run was held to what is known of the brick of <paramref name="binding"/> and failed on it: the source moved since, in one
    /// sense or the other, so the next launch or health read observes it again rather than refuse it on what it was.
    /// </summary>
    public void Outdate(Binding binding)
    {
        if (binding.Pin is not { } pin || bricks.Find($"{binding.Node}/{binding.Brick}") is not { } brick) return;
        lock (_lock) if (_watches.TryGetValue((brick.Node, brick.Id, brick.Version, pin), out var watch)) watch.Outdated = true;
    }

    /// <summary>Why <paramref name="binding"/> refuses a run, as a launch and the health both say it.</summary>
    public static string Refusal(string alias, Binding binding, BindingVerdict verdict)
    {
        var where = $"'{alias}' is bound to brick '{binding.Brick}' on {binding.Node} in mode '{Bindings.ModeOf(binding)}', and its ";
        return (where + (verdict.Verdict == BindingVerdicts.Unread
            ? $"brick could not be checked: {verdict.Report}"
            : $"contract changed beyond it (if the change is meant, publish the pipeline again, then deploy it): {verdict.Report}")).TrimEnd();
    }

    /// <summary>What an attempt that could not tell is worth: nothing on the brick, and a run goes ahead without it when time alone ended it.</summary>
    private static BindingVerdict Failed(bool timedOut, string report) => new(timedOut ? BindingVerdicts.Unobserved : BindingVerdicts.Unread, report);

    private static BindingVerdict Unanswered(BrickView brick, TimeSpan bound) =>
        Failed(timedOut: true, $"{brick.Node} did not answer within {bound.TotalSeconds:F0}s.");

    private bool Lost(Watch watch) => _time.GetUtcNow() - watch.ReadAt >= _age * AgesUntilLost;

    /// <summary>What <paramref name="mode"/> makes of what was found: a schema that changed and breaks no consumer passes <c>compatible</c>, and <c>tolerant</c>, alone.</summary>
    private static BindingVerdict Under(string mode, BindingVerdict found) =>
        found.Verdict == BindingVerdicts.Compatible && mode is BindingModes.Strict or BindingModes.Contract
            ? found with { Verdict = BindingVerdicts.Breaking } : found;

    private Watch WatchOf(BrickView brick, BindingPin pin)
    {
        var key = (brick.Node, brick.Id, brick.Version, pin);
        if (!_watches.TryGetValue(key, out var watch)) _watches[key] = watch = new Watch();
        return watch;
    }

    private async Task ReadAsync(Watch watch, BrickView brick, BindingPin pin)
    {
        var at = _time.GetUtcNow();
        BindingVerdict found;
        try
        {
            found = await AskAsync(brick, pin, watch.Found);
        }
        catch (Exception ex)
        {
            found = ex is OperationCanceledException
                ? Unanswered(brick, NodeBound)
                : Failed(ex is TimeoutException, $"{brick.Node}: {ex.Message}");
        }
        lock (_lock)
        {
            if (found.Verdict is BindingVerdicts.Unread or BindingVerdicts.Unobserved) (watch.Failure, watch.FailedAt) = (found, _time.GetUtcNow());
            else (watch.Found, watch.ReadAt, watch.Failure, watch.Outdated) = (found, at, null, false);
            watch.Reading = null;
        }
        bus.Publish(Subject, new { });
    }

    /// <summary>
    /// What the node says of <paramref name="brick"/> against <paramref name="pin"/>, whatever the mode; <paramref name="last"/> is what it
    /// said the time before. A test replaces it.
    /// </summary>
    protected virtual async Task<BindingVerdict> AskAsync(BrickView brick, BindingPin pin, BindingVerdict? last)
    {
        if (brick.Kind == BrickKind.Sink)
        {
            var sink = await nodes.AskAsync<SinkCheck>(
                brick.Node, NodeChannel.CheckSink, [brick.Id, pin.Contract], NodeBound, CancellationToken.None, wait: _age);
            return sink.Accepted || sink.Judged
                ? new BindingVerdict(sink.Accepted ? BindingVerdicts.Accepted : BindingVerdicts.Breaking, sink.Report)
                : Failed(sink.TimedOut, sink.Report);
        }

        var seen = await ObservedAsync(brick);
        if (seen.Error is { } error) return Failed(seen.TimedOut, error);
        if (seen.Refused is { } refused)
        {
            if (pin.Version == brick.Version) return new BindingVerdict(BindingVerdicts.Unwatched, refused);
            // A text that changed is judged once, by the sample a publication reads: what a sample run refuses is not read again and again.
            if (last is not null) return last;
        }
        else if (seen.Contract is null) return new BindingVerdict(BindingVerdicts.Unwatched, "its source shows no column now.");
        else if (BindingPin.HashOf(seen.Contract) is { } hash && hash == BindingPin.HashOf(pin.Contract!))
            return new BindingVerdict(BindingVerdicts.Same) { Contract = seen.Contract };

        // The question is the widest one, which every host answers by the structure of the two contracts: the modes judge the answer.
        var check = await nodes.AskAsync<SourceCheck>(
            brick.Node, NodeChannel.CheckSource, [brick.Id, pin.Contract, BindingModes.Compatible], NodeBound, CancellationToken.None, wait: _age);
        return new BindingVerdict(check.Verdict switch
        {
            SourceVerdicts.Same => BindingVerdicts.Same,
            SourceVerdicts.Compatible => check.Report.Length == 0 ? BindingVerdicts.Same : BindingVerdicts.Compatible,
            SourceVerdicts.Breaking => BindingVerdicts.Breaking,
            _ => Failed(check.TimedOut, check.Report).Verdict,
        }, check.Report)
        { Contract = seen.Contract };
    }

    /// <summary>The contract the brick produces now, read once for the pins that ask for it at the same time.</summary>
    private Task<BrickObservation> ObservedAsync(BrickView brick)
    {
        lock (_lock)
        {
            var key = (brick.Node, brick.Id, brick.Version);
            if (_observing.TryGetValue(key, out var running) && !running.IsCompleted) return running;
            return _observing[key] = nodes.ObserveBrickAsync(brick.Node, brick.Id, NodeBound, wait: _age);
        }
    }
}
