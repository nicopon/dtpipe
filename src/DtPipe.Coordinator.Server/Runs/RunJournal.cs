using System.Text.Json;
using System.Text.Json.Serialization;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Stores;

namespace DtPipe.Coordinator.Server.Runs;

/// <summary>
/// A fragment of the plan a run ran, as the plan named it. <see cref="Parameters"/> are the values the fragment's bricks ran with, a
/// default included, for the names those bricks declare; null for a fragment whose bricks declare none.
/// </summary>
public sealed record RunPlanFragment(string Name, string Node, string Version, IReadOnlyDictionary<string, string>? Parameters = null);

/// <summary>
/// A binding as a run met it: the brick it names and that brick's version then, the mode it is held to and what that mode found
/// (<see cref="BindingVerifier"/>).
/// </summary>
public sealed record RunPlanBinding(string Alias, string Node, string Brick, string BrickVersion, string Mode, string Verdict);

/// <summary>Verdicts of a binding's mode, as <see cref="RunPlanBinding.Verdict"/>.</summary>
public static class BindingVerdicts
{
    /// <summary>The brick's text is the one a <see cref="Jobs.Coordinator.BindingModes.Strict"/> binding was checked at, and its pin holds no contract to watch: no node was asked.</summary>
    public const string Exact = "exact";

    /// <summary>The brick is at the version its binding was checked at, and its contract was not judged: no node was asked.</summary>
    public const string Unchanged = "unchanged";

    /// <summary>The brick changed and its binding is <see cref="Jobs.Coordinator.BindingModes.Tolerant"/>: no node was asked.</summary>
    public const string Tolerated = "tolerated";

    /// <summary>A source produces the schema it was pinned with.</summary>
    public const string Same = "same";

    /// <summary>What a source produces is no longer the pinned schema and still satisfies its consumers.</summary>
    public const string Compatible = "compatible";

    /// <summary>A sink's target accepts the pinned contract.</summary>
    public const string Accepted = "accepted";

    /// <summary>The brick changed and its pin holds no contract to judge it by: no node was asked, and the run goes ahead.</summary>
    public const string Unpinned = "unpinned";

    /// <summary>The brick's contract cannot be observed by its nature, so nothing says whether it moved: the run goes ahead.</summary>
    public const string Unwatched = "unwatched";

    /// <summary>The brick's contract changed beyond what its mode accepts: the run is refused.</summary>
    public const string Breaking = "breaking";

    /// <summary>
    /// Time alone kept the node from telling, and nothing it said before still counts: the run goes ahead, a source held to the pinned contract.
    /// </summary>
    public const string Unobserved = "unobserved";

    /// <summary>The node could not tell and nothing it said before still counts, so the run is refused; it says nothing about the brick.</summary>
    public const string Unread = "unread";
}

/// <summary>
/// The plan a run ran, computed when it started: its id, the runner it chose (null when no branch needed one), its fragments
/// and its bindings. A run refused before it had a plan has none.
/// </summary>
public sealed record RunPlan(
    string PlanId, string? Runner, IReadOnlyList<RunPlanFragment> Fragments, IReadOnlyList<RunPlanBinding> Bindings);

/// <summary>
/// <see cref="Plan"/> is the plan the run ran, journaled with it. <see cref="LaunchedBy"/> names who started it
/// (<see cref="TrustedIdp.CallerOf"/>): a person's email, or the id of the identity that did, a service or a person verified by a
/// key; an id holds no <c>@</c> and is unique among the identities of every kind, so a launcher's id names its own runs only.
/// <see cref="IdempotencyKey"/> is the key a service sent with the request, when it sent one; it means something only together
/// with <see cref="LaunchedBy"/>. <see cref="SinkMayBePartial"/> is
/// true for a run a restart ended after it had started: its fragments had been launched and may have written part of their
/// sinks. It ranks no recovery strategy and nothing reruns the run; a run that was only queued, or that ended any other way, is not
/// labelled. <see cref="Cursors"/> says what became of each cursor a run that succeeded reported: kept, or not and why.
/// <see cref="Parameters"/> are the values the launcher gave (name to value), never a default and never changed after the launch; null
/// when it gave none. What a fragment ran with, a default included, is <see cref="RunPlanFragment.Parameters"/>. A value is never a secret.
/// </summary>
public sealed record RunView(
    string RunId, string PlanId, [property: JsonConverter(typeof(WireEnumConverter<RunState>))] RunState State, DateTimeOffset StartedAt,
    DateTimeOffset? FinishedAt,
    RunResult? Result, string? Description, string? Refusal,
    string? PipelineId = null, DateTimeOffset? QueuedAt = null, RunPlan? Plan = null, string? LaunchedBy = null, string? IdempotencyKey = null,
    bool SinkMayBePartial = false, IReadOnlyList<CursorOutcome>? Cursors = null, IReadOnlyDictionary<string, string>? Parameters = null)
{
    [JsonIgnore] public bool IsOver => State is not (RunState.Queued or RunState.Running);

    /// <summary>
    /// Why the run did not succeed, in one line a person reads: the first line of the failing fragment's own error, the
    /// fragment that stopped answering, why an edge or a receiver failed (<see cref="FailureLine"/>), or the refusal without the
    /// runner it was tried on. It is presentation, derived from
    /// <see cref="Result"/> and <see cref="Refusal"/> each time it is read: it changes no state, code or verdict, and is null
    /// for a run that succeeded or that its requester cancelled.
    /// </summary>
    public string? Reason => State switch
    {
        RunState.Failed when Result is { Cause: { } cause } result => FailureLine(result, cause, Plan),
        RunState.Refused or RunState.Error => RefusalLine(Refusal),
        _ => null,
    };

    /// <summary>
    /// The one line of a failed run's reason. A result that says what its cause names (<see cref="RunResult.CauseKind"/>) is read by
    /// that word: an edge says why it failed, a receiver that it did not acknowledge, a source that is refused why (<see cref="DriftLine"/>), a
    /// message is itself. A result that says nothing of it (kept before the field, or written by an older coordinator) is read as a
    /// fragment is, by guessing from the reports: the cause's own report when it names a fragment that reported, else the cause itself.
    /// </summary>
    private static string? FailureLine(RunResult result, string cause, RunPlan? plan)
    {
        switch (result.CauseKind)
        {
            case CauseKinds.Edge:
                return $"The ends of {cause} are set differently for end-to-end encryption, or its stream was altered on its way.";
            case CauseKinds.MuteReceiver:
                return $"{cause} stopped acknowledging what it was sent.";
            case CauseKinds.ContractDrift when result.Reports.GetValueOrDefault(cause)?.SchemaRefusal is { } refusal:
                return DriftLine(refusal, plan);
            case CauseKinds.Message:
                return cause;
        }
        if (result.Reports.TryGetValue(cause, out var report))
            return FirstLine(report.FirstFault);
        return result.CauseIsUnresponsive ? $"{cause} stopped answering." : cause;
    }

    /// <summary>
    /// Why a source was refused before its first row: the columns that differ and, when the run held it to the mode of its reference
    /// (<see cref="SchemaRefusal.Rule"/>), that mode, what it accepts and what to do if the change is meant. A source its own brick holds to
    /// a schema has neither: its node's owner declared it, and publishing the pipeline again changes nothing there.
    /// </summary>
    private static string DriftLine(SchemaRefusal refusal, RunPlan? plan)
    {
        var refused = $"The source of '{refusal.Brick}' no longer has the schema it is held to";
        var columns = string.Join("; ", refusal.Differences.Take(MaxColumnsNamed).Select(d => $"'{d.Column}' {d.Detail}"))
            + (refusal.Differences.Count > MaxColumnsNamed ? $"; and {refusal.Differences.Count - MaxColumnsNamed} more." : ".");
        if (ContractRules.Known(refusal.Rule) is not { } rule || plan?.Bindings.FirstOrDefault(b => b.Alias == refusal.Brick) is not { } binding)
            return $"{refused}: {columns}";
        return $"{refused} in mode '{binding.Mode}', which accepts no {(rule == ContractRules.Same ? "difference" : "change that breaks a consumer")}: {columns}"
            + " If the change is meant, publish the pipeline again, then deploy it.";
    }

    // A line a person reads: the report of the run holds every column.
    private const int MaxColumnsNamed = 5;

    private static string? RefusalLine(string? refusal)
    {
        var line = FirstLine(refusal);
        return line is null ? null : System.Text.RegularExpressions.Regex.Replace(line, @"^Runner \S+: ", "");
    }

    private static string? FirstLine(string? text) =>
        text?.Split('\n').Select(l => l.Trim()).FirstOrDefault(l => l.Length > 0);
}

/// <summary>
/// Every run, a JSON document each in the <see cref="IRunStore"/>, read back at start. Runs are what happened, not what was
/// designed: the library's git history never holds them. A run is written when it is queued, again when it starts and when it
/// ends, so a restart finds what it interrupted: those runs are ended then (<see cref="RestartedRefusal"/>), and the ones that had
/// started are labelled <see cref="RunView.SinkMayBePartial"/> and leave their fragments <see cref="Owed"/>: their children may still run, and the abandonment is kept in the store until
/// a replica gives them up, so a second restart before the replicas announce forgets nothing. History (<see cref="List"/>, <see cref="Find"/>) holds the runs
/// that are over and keeps the latest <see cref="CoordinatorServerOptions.RunsKeptPerPipeline"/> of each pipeline, in memory as in the store: the journal decides, and
/// names the runs it drops for the store to erase in the write that ends the run that pushed them out, or at start; the runs of no pipeline
/// share one bucket of that size, and the runs of a pipeline no longer in the library are kept like the others. A run in flight is in the store
/// only. A run not yet over that cannot be written throws <see cref="StoreUnavailableException"/>, so none starts without its
/// record; one that is over is kept in memory whatever the store says, since refusing it would help nobody, and a store that missed
/// it leaves it in flight for the next start to end; the documents that write should have erased stay in the store until that start,
/// which drops them as it drops any run beyond the bucket.
/// </summary>
public sealed class RunJournal
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter() },
    };

    private readonly IRunStore _store;
    private readonly ILogger<RunJournal> _logger;
    private readonly int _keptPerPipeline;
    private readonly object _lock = new();
    private readonly List<RunView> _runs = [];

    /// <summary>The refusal of a run a restart interrupted.</summary>
    public const string RestartedRefusal = "The coordinator restarted before this run ended.";

    /// <summary>
    /// <paramref name="keptPerPipeline"/> is how many runs that are over the journal keeps of each pipeline
    /// (<see cref="CoordinatorServerOptions.RunsKeptPerPipeline"/>), at least 1: the start applies it to what the store holds, and
    /// <see cref="Record"/> to each run that ends.
    /// </summary>
    public RunJournal(IRunStore store, ILogger<RunJournal> logger, int keptPerPipeline = CoordinatorServerOptions.DefaultRunsKeptPerPipeline)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(keptPerPipeline, 1);
        (_store, _logger, _keptPerPipeline) = (store, logger, keptPerPipeline);
        var stored = store.Load();
        var loaded = new Dictionary<string, RunView>(StringComparer.Ordinal);
        foreach (var document in stored.History.Concat(stored.InFlight))
        {
            try
            {
                if (JsonSerializer.Deserialize<RunView>(document, Json) is { } run) loaded[run.RunId] = run;
            }
            catch (Exception ex)
            {
                logger.LogWarning("Run journal document skipped: {Error}", ex.Message);
            }
        }
        // The counter is raised to every id read, before the buckets are cut: a run's id and its start time do not follow one order.
        store.RaiseSequenceTo(loaded.Keys.Select(IdNumber).DefaultIfEmpty(0).Max());
        foreach (var run in loaded.Values.Where(r => r.IsOver)) _runs.Add(run);
        var interrupted = loaded.Values.Where(r => !r.IsOver).ToList();
        // Owed before the runs are ended: a crash between the two finds the runs in flight again and owes them again.
        store.AddOwed(
            [.. interrupted.Where(Started)
                .SelectMany(r => r.Plan!.Fragments.Select(f => new OwedFragment(r.RunId, f.Name, f.Node)))],
            DateTimeOffset.UtcNow + IRunStore.OwedFor);
        Owed = store.ReadOwed(DateTimeOffset.UtcNow);
        foreach (var run in interrupted)
        {
            var ended = run with { State = RunState.Error, FinishedAt = DateTimeOffset.UtcNow, Refusal = RestartedRefusal, SinkMayBePartial = Started(run) };
            Write(ended, []);
            _runs.Add(ended);
        }
        // A run over that a crash left among the runs in flight is moved to the history.
        foreach (var run in stored.InFlight.Select(d => Parse(d)).Where(r => r is { IsOver: true })) Write(run!, []);
        // Newest end first, the order the store reads back and Record keeps.
        _runs.Sort(Newest);
        var forgotten = Cut();
        if (forgotten.Count == 0) return;
        try
        {
            store.Forget(forgotten);
        }
        catch (StoreUnavailableException ex)
        {
            logger.LogWarning("{Count} runs beyond the {Kept} kept of their pipeline stay in the store until the next start: {Error}", forgotten.Count, keptPerPipeline, ex.Message);
        }
    }

    /// <summary>The fragments of runs that started and were interrupted, whose replicas have not all given them up: their children may still run.</summary>
    public IReadOnlyList<OwedFragment> Owed { get; }

    /// <summary>A replica gave the fragment up. A store that cannot say so leaves it owed, to be asked again at the next start.</summary>
    public void Settle(OwedFragment owed)
    {
        try
        {
            _store.RemoveOwed(owed);
        }
        catch (StoreUnavailableException ex)
        {
            _logger.LogWarning("{Fragment} of run {RunId} stays owed; it is asked again at the next start: {Error}", owed.Fragment, owed.RunId, ex.Message);
        }
    }

    public string NextRunId() => $"run-{_store.NextSequence()}";

    /// <summary>
    /// Writes the run, whatever its state; one that is over also enters the history, and pushes out of its pipeline's bucket the runs
    /// beyond <see cref="CoordinatorServerOptions.RunsKeptPerPipeline"/>, whose documents the same write erases.
    /// </summary>
    public void Record(RunView run)
    {
        if (!run.IsOver)
        {
            Write(run, []);
            return;
        }
        IReadOnlyCollection<string> forgotten;
        lock (_lock)
        {
            _runs.RemoveAll(r => r.RunId == run.RunId);
            _runs.Insert(0, run);
            forgotten = Cut();
        }
        try
        {
            Write(run, forgotten);
        }
        catch (StoreUnavailableException ex)
        {
            _logger.LogError("Run {RunId} is over but the store did not keep it; a restart ends it as interrupted: {Error}", run.RunId, ex.Message);
        }
    }

    public IReadOnlyList<RunView> List(string? pipelineId = null, int limit = 50, RunState? state = null) => Page(pipelineId, limit, state).Runs;

    /// <summary>
    /// The newest <paramref name="limit"/> runs of <paramref name="pipelineId"/> (every pipeline when it is null) that ended in
    /// <paramref name="state"/> (any when it is null), and how many runs answer those two filters before the limit cuts them,
    /// both read from one snapshot.
    /// </summary>
    public (IReadOnlyList<RunView> Runs, int Total) Page(string? pipelineId, int limit, RunState? state = null)
    {
        lock (_lock)
        {
            var matching = _runs.Where(r => (pipelineId is null || r.PipelineId == pipelineId) && (state is null || r.State == state)).ToList();
            return (matching.Take(limit).ToList(), matching.Count);
        }
    }

    /// <summary>The latest run that is over of each pipeline, newest first; a run of no pipeline is no pipeline's latest.</summary>
    public IReadOnlyList<RunView> Latest()
    {
        lock (_lock) return _runs.Where(r => r.PipelineId is not null).DistinctBy(r => r.PipelineId).ToList();
    }

    /// <summary>The latest run kept that <paramref name="match"/> accepts, however far back it is.</summary>
    public RunView? Find(Func<RunView, bool> match)
    {
        lock (_lock) return _runs.FirstOrDefault(match);
    }

    private void Write(RunView run, IReadOnlyCollection<string> forget) =>
        _store.Put(new StoredRun(run.RunId, JsonSerializer.Serialize(run, Json), run.IsOver, EndOf(run)), forget);

    private static DateTimeOffset EndOf(RunView run) => run.FinishedAt ?? run.StartedAt;

    /// <summary>Orders runs by the end the store orders them by, newest first, the later id first among equals.</summary>
    private static int Newest(RunView a, RunView b)
    {
        var byEnd = EndOf(b).CompareTo(EndOf(a));
        return byEnd != 0 ? byEnd : IdNumber(b.RunId).CompareTo(IdNumber(a.RunId));
    }

    /// <summary>
    /// Removes from the history, newest first, every run beyond <see cref="CoordinatorServerOptions.RunsKeptPerPipeline"/> of its pipeline and returns their ids;
    /// the runs of no pipeline are one bucket. Under the lock, or before the journal is shared.
    /// </summary>
    private List<string> Cut()
    {
        var beyond = _runs.GroupBy(r => r.PipelineId).SelectMany(g => g.Skip(_keptPerPipeline)).Select(r => r.RunId).ToHashSet();
        _runs.RemoveAll(r => beyond.Contains(r.RunId));
        return [.. beyond];
    }

    private static RunView? Parse(string document)
    {
        try { return JsonSerializer.Deserialize<RunView>(document, Json); }
        catch (JsonException) { return null; }
    }

    /// <summary>A run whose fragments were launched: a sink may hold part of what they wrote.</summary>
    private static bool Started(RunView run) => run.State == RunState.Running && run.Plan is not null;

    private static long IdNumber(string runId) => long.TryParse(runId.Split('-').Last(), out var n) ? n : 0;
}
