using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Coordinator.Server.Stores;

namespace DtPipe.Coordinator.Server.Cursors;

/// <summary>
/// A brick a kept cursor was built on: its role (<c>sink</c> or <c>source</c>), its key, the version it had and the values of the
/// parameters it declares that the run gave it. A cursor kept before values were recorded has none, which reads as no values.
/// </summary>
public sealed record CursorBasis(string Role, string Brick, string Version, IReadOnlyDictionary<string, string>? Parameters = null);

/// <summary>
/// A cursor as the coordinator keeps it, for the sink branch <see cref="Alias"/> of <see cref="Pipeline"/>. <see cref="Basis"/> is
/// the sink brick and the source brick upstream of it when the value was kept; null for a value a person set before any run, which the
/// first run adopts.
/// </summary>
public sealed record CursorRecord(
    string Pipeline, string Alias, string Column, string Type, string Value, IReadOnlyList<CursorBasis>? Basis, string? RunId,
    DateTimeOffset UpdatedAt, string? SetBy);

/// <summary>
/// What a plan makes of one kept cursor: it starts <see cref="Fragment"/> from <see cref="Launch"/>, or <see cref="Refusal"/> says why it
/// cannot be served. Exactly one of the two is set.
/// </summary>
public sealed record CursorJudgment(string Alias, string? Fragment, CursorLaunch? Launch, string? Refusal)
{
    internal static CursorJudgment Refused(string alias, string refusal) => new(alias, null, null, refusal);
}

/// <summary>What became of one cursor a run reported: kept as <see cref="Value"/>, or not, and why.</summary>
public sealed record CursorOutcome(string Alias, bool Kept, string? Value, string? Reason);

/// <summary>
/// The cursors of the library's pipelines, one per branch that writes: the highest value its sink tracked in the last run that
/// succeeded as a whole. The coordinator resolves it when a run starts (the value goes to the fragment holding the source the sink is
/// fed from) and keeps the new one only at the verdict of the run, so a failed, cancelled or interrupted run advances nothing. A cursor
/// is tied to the versions of its sink brick (which holds the column) and its source brick, and to the values their parameters had:
/// when a version or a value has changed, the run is refused by name, and a person resets the cursor or sets a value. A cursor kept
/// under one value of a parameter and read under another would filter the wrong rows and skip the others. Memory is the truth, read once at start; the store is written first.
/// </summary>
public sealed class CursorKeeper
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly ICursorStore _store;
    private readonly BrickCatalog _bricks;
    private readonly ILogger _logger;
    private readonly object _lock = new();
    private readonly Dictionary<(string Pipeline, string Alias), CursorRecord> _cursors = [];

    public CursorKeeper(ICursorStore store, BrickCatalog bricks, ILogger<CursorKeeper> logger)
    {
        (_store, _bricks, _logger) = (store, bricks, logger);
        foreach (var stored in store.Load())
        {
            try
            {
                if (JsonSerializer.Deserialize<CursorRecord>(stored.Document, Json) is { } record
                    && record.Pipeline == stored.Pipeline && record.Alias == stored.Alias)
                    _cursors[(stored.Pipeline, stored.Alias)] = record;
                else
                    logger.LogWarning("Cursor {Pipeline}/{Alias} skipped: its document names another cursor", stored.Pipeline, stored.Alias);
            }
            catch (JsonException ex)
            {
                logger.LogWarning("Cursor {Pipeline}/{Alias} skipped: {Error}", stored.Pipeline, stored.Alias, ex.Message);
            }
        }
    }

    /// <summary>Whether the pipeline has a kept cursor: a launch while one of its runs is in flight is then refused, not queued.</summary>
    public bool Has(string pipeline)
    {
        lock (_lock) return _cursors.Keys.Any(k => k.Pipeline == pipeline);
    }

    /// <summary>The pipeline's cursors, by alias.</summary>
    public IReadOnlyList<CursorRecord> Of(string pipeline)
    {
        lock (_lock) return _cursors.Where(c => c.Key.Pipeline == pipeline).Select(c => c.Value).OrderBy(c => c.Alias, StringComparer.Ordinal).ToList();
    }

    /// <summary>Every kept cursor, by pipeline and then alias.</summary>
    public IReadOnlyList<CursorRecord> All()
    {
        lock (_lock)
            return _cursors.Values.OrderBy(c => c.Pipeline, StringComparer.Ordinal).ThenBy(c => c.Alias, StringComparer.Ordinal).ToList();
    }

    /// <summary>
    /// What each fragment of <paramref name="plan"/> starts from: the kept value of every cursor of the pipeline, to the fragment that
    /// holds its source, keyed by fragment name, for a run that gives its parameters <paramref name="values"/>. Throws
    /// <see cref="ConflictException"/> with the first refusal of <see cref="Judge"/>.
    /// </summary>
    public IReadOnlyDictionary<string, CursorLaunch> Launches(string pipeline, DistributionPlan plan, IReadOnlyDictionary<string, string> values)
    {
        var judgments = Judge(pipeline, plan, values);
        if (judgments.FirstOrDefault(j => j.Refusal is not null) is { } refused) throw new ConflictException(refused.Refusal!);
        return judgments.ToDictionary(j => j.Fragment!, j => j.Launch!, StringComparer.Ordinal);
    }

    /// <summary>
    /// What <paramref name="plan"/> makes of each kept cursor of the pipeline, in the order of their aliases, and never throws: where it
    /// starts from, or the sentence that says why it cannot be served (a brick changed since it was kept, its sink or its source is no
    /// longer what it was, its value is out of the rule, or another cursor already starts from the same fragment). The one judgment a
    /// launch and the health of a pipeline both read; <see cref="Launches"/> is its projection. It judges the plan it is given: a plan
    /// that is not deployable may have lost the fragment of a sink, which this would read as a cursor without a branch.
    /// <paramref name="values"/> are the values the run gives its parameters; null for the health, which launches nothing and so judges
    /// no values: a cursor kept under one value is not critical because the default is another.
    /// </summary>
    public IReadOnlyList<CursorJudgment> Judge(string pipeline, DistributionPlan plan, IReadOnlyDictionary<string, string>? values = null)
    {
        var judgments = new List<CursorJudgment>();
        var owners = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var record in Of(pipeline))
        {
            var shape = Shape.Of(plan, record.Alias);
            if (shape is null)
            {
                judgments.Add(CursorJudgment.Refused(record.Alias,
                    $"The cursor of '{record.Alias}' was kept for a branch that writes, and the plan of '{pipeline}' has none of that name: reset the cursor."));
                continue;
            }
            if (shape.Refusal is { } unserved)
                judgments.Add(CursorJudgment.Refused(record.Alias, $"The cursor of '{record.Alias}' cannot be served: {unserved}"));
            else if (record.Basis is { } basis && Changed(record, basis, BasisOf(shape, values), values is not null) is { } changed)
                judgments.Add(CursorJudgment.Refused(record.Alias, changed));
            else if (CursorValues.Refusal(record.Type, record.Value) is { } bad)
                judgments.Add(CursorJudgment.Refused(record.Alias, $"The kept value of the cursor of '{record.Alias}' is refused: {bad} Reset the cursor or set a value."));
            else if (owners.TryGetValue(shape.SourceFragment!, out var other))
                judgments.Add(CursorJudgment.Refused(record.Alias,
                    $"The cursors of '{other}' and '{record.Alias}' both start from {shape.SourceFragment}, which takes one: reset one of them."));
            else
            {
                owners[shape.SourceFragment!] = record.Alias;
                judgments.Add(new CursorJudgment(record.Alias, shape.SourceFragment, new CursorLaunch(record.Column, CursorValues.TypeOf(record.Type)!, record.Value), null));
            }
        }
        return judgments;
    }

    /// <summary>
    /// Keeps the cursors a run that succeeded as a whole reported, and says what became of each. A cursor that cannot be kept (a sink or
    /// a source the plan does not give it, a value out of the rule, a store that refuses) advances nothing and is told by name; the run
    /// stays what it was. The cursor is kept under the <paramref name="values"/> the run gave its parameters.
    /// </summary>
    public IReadOnlyList<CursorOutcome> Commit(
        string runId, string pipeline, DistributionPlan plan, RunResult result, IReadOnlyDictionary<string, string> values)
    {
        var reported = result.Reports.Values.Where(r => r.Cursors is not null)
            .SelectMany(r => r.Cursors!).OrderBy(c => c.Key, StringComparer.Ordinal).ToList();
        var outcomes = new List<CursorOutcome>();
        var ready = new List<(string Alias, CursorReport Report, Shape Shape)>();
        foreach (var (alias, report) in reported)
        {
            var shape = Shape.Of(plan, alias);
            if (shape is null) outcomes.Add(Not(alias, "no branch of that name writes in the pipeline."));
            else if (shape.Refusal is { } unserved) outcomes.Add(Not(alias, unserved));
            else if (CursorValues.Refusal(report.Type, report.Value) is { } bad) outcomes.Add(Not(alias, bad));
            else ready.Add((alias, report, shape));
        }
        foreach (var group in ready.GroupBy(r => r.Shape.SourceFragment))
        {
            if (group.Count() > 1)
            {
                outcomes.AddRange(group.Select(r => Not(r.Alias, $"{string.Join(" and ", group.Select(g => $"'{g.Alias}'"))} track a cursor from {group.Key}, which takes one.")));
                continue;
            }
            var (alias, report, shape) = group.Single();
            var record = new CursorRecord(
                pipeline, alias, report.Column, CursorValues.TypeOf(report.Type)!, report.Value, BasisOf(shape, values), runId, DateTimeOffset.UtcNow, null);
            try
            {
                _store.Save(pipeline, alias, JsonSerializer.Serialize(record, Json));
                lock (_lock) _cursors[(pipeline, alias)] = record;
                outcomes.Add(new CursorOutcome(alias, true, report.Value, null));
            }
            catch (StoreUnavailableException ex)
            {
                _logger.LogError(ex, "The cursor of {Pipeline}/{Alias} could not be kept", pipeline, alias);
                outcomes.Add(Not(alias, "the coordinator's store refused the write, so the cursor did not advance."));
            }
        }
        return outcomes.OrderBy(o => o.Alias, StringComparer.Ordinal).ToList();

        static CursorOutcome Not(string alias, string reason) => new(alias, false, null, $"the cursor of '{alias}' was not kept: {reason}");
    }

    /// <summary>
    /// Forgets a cursor: the next run starts from the default of its source's token. False when there was none. The reset is logged with
    /// <paramref name="by"/> and the value it forgot.
    /// </summary>
    public bool Reset(string pipeline, string alias, string by)
    {
        lock (_lock)
        {
            if (!_cursors.TryGetValue((pipeline, alias), out var existing)) return false;
            _store.Delete(pipeline, alias);
            _cursors.Remove((pipeline, alias));
            _logger.LogInformation("The cursor of {Pipeline}/{Alias} was reset by {By}: {Old} -> reset", pipeline, alias, by, existing.Value);
            return true;
        }
    }

    /// <summary>
    /// Sets a value. A cursor that exists keeps its column and its type: a value is substituted as text into a query written for that
    /// type, so another type is refused until the cursor is reset. Its basis and its run are dropped, as for one that does not exist,
    /// which is created without a column: the first run that reports it adopts the bricks it meets, so a value set after a brick changed
    /// serves the run that change refused. Throws <see cref="ConflictException"/> when the type or the value is out of the rule. The change
    /// is logged with <paramref name="by"/>, the value it replaced and the new one.
    /// </summary>
    public CursorRecord Set(string pipeline, string alias, string? type, string value, string by)
    {
        lock (_lock)
        {
            _cursors.TryGetValue((pipeline, alias), out var existing);
            var kind = CursorValues.TypeOf(type ?? existing?.Type)
                ?? throw new ConflictException(type is null ? "Name the type of the value: integer, datetime or string." : $"The type '{type}' is none of integer, datetime, string.");
            if (existing is not null && kind != existing.Type)
                throw new ConflictException($"The cursor of '{alias}' is kept as {existing.Type}, and a value of type {kind} would be written into a query made for it: reset the cursor first.");
            if (CursorValues.Refusal(kind, value) is { } bad) throw new ConflictException($"The value is refused: {bad}");
            var record = new CursorRecord(pipeline, alias, existing?.Column ?? "", kind, value, null, null, DateTimeOffset.UtcNow, by);
            _store.Save(pipeline, alias, JsonSerializer.Serialize(record, Json));
            _cursors[(pipeline, alias)] = record;
            _logger.LogInformation("The cursor of {Pipeline}/{Alias} was set by {By}: {Old} -> {New}", pipeline, alias, by, existing?.Value ?? "(none)", value);
            return record;
        }
    }

    /// <summary>
    /// The bricks a cursor is built on, each with its version and, when <paramref name="values"/> are given, the values of the parameters
    /// that brick declares (a brick declares none: no values).
    /// </summary>
    private IReadOnlyList<CursorBasis> BasisOf(Shape shape, IReadOnlyDictionary<string, string>? values) =>
    [
        BasisOf("sink", $"{shape.SinkNode}/{shape.SinkBrick}", values),
        BasisOf("source", $"{shape.SourceNode}/{shape.SourceBrick}", values),
    ];

    private CursorBasis BasisOf(string role, string key, IReadOnlyDictionary<string, string>? values)
    {
        var brick = _bricks.Find(key);
        var own = values is null ? null : (brick?.Parameters ?? []).Where(p => values.ContainsKey(p.Name)).ToDictionary(p => p.Name, p => values[p.Name], StringComparer.Ordinal);
        return new CursorBasis(role, key, brick?.Version ?? "", own is { Count: > 0 } ? own : null);
    }

    private static string? Changed(CursorRecord record, IReadOnlyList<CursorBasis> kept, IReadOnlyList<CursorBasis> current, bool judgeValues)
    {
        foreach (var brick in kept)
        {
            var same = current.FirstOrDefault(c => c.Role == brick.Role && c.Brick == brick.Brick);
            if (same is null)
                return $"The {brick.Role} brick '{brick.Brick}' is no longer the one the cursor of '{record.Alias}' was kept with: reset the cursor or set a value.";
            if (same.Version != brick.Version)
                return $"The {brick.Role} brick '{brick.Brick}' changed since the cursor of '{record.Alias}' was kept (version {brick.Version} → {same.Version}): reset the cursor or set a value.";
            if (judgeValues && !ParameterSets.Same(brick.Parameters, same.Parameters))
                return $"The {brick.Role} brick '{brick.Brick}' is given other parameter values than when the cursor of '{record.Alias}' was kept ({ParameterSets.Show(brick.Parameters)} → {ParameterSets.Show(same.Parameters)}): reset the cursor or set a value.";
        }
        return current.Count != kept.Count
            ? $"The source of the cursor of '{record.Alias}' is no longer the one it was kept with: reset the cursor or set a value."
            : null;
    }

    /// <summary>
    /// What the plan makes of a sink alias: the sink unit, the one source unit upstream of it through the pipeline's dependencies, and
    /// the fragments holding them; or why it cannot be served.
    /// </summary>
    private sealed record Shape(
        string? SinkFragment, string? SinkNode, string? SinkBrick, string? SourceFragment, string? SourceNode, string? SourceBrick, string? Refusal)
    {
        public static Shape? Of(DistributionPlan plan, string alias)
        {
            var units = plan.Fragments.Where(f => f.Composition is not null)
                .SelectMany(f => f.Composition!.Select(u => (Fragment: f, Unit: u)))
                .Where(x => x.Unit.Kind is FragmentUnitKind.Source or FragmentUnitKind.SourceSend or FragmentUnitKind.Sink)
                .GroupBy(x => x.Unit.Key, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);
            if (!units.TryGetValue(alias, out var sink) || sink.Unit.Kind != FragmentUnitKind.Sink) return null;

            var depends = plan.Units.ToDictionary(u => u.Id, u => u.DependsOn, StringComparer.Ordinal);
            var seen = new HashSet<string>(StringComparer.Ordinal) { alias };
            var queue = new Queue<string>(depends.GetValueOrDefault(alias) ?? []);
            var sources = new List<(PlannedFragment Fragment, FragmentUnit Unit)>();
            while (queue.Count > 0)
            {
                var next = queue.Dequeue();
                if (!seen.Add(next)) continue;
                if (units.TryGetValue(next, out var found) && found.Unit.Kind is FragmentUnitKind.Source or FragmentUnitKind.SourceSend)
                    sources.Add((found.Fragment, found.Unit));
                foreach (var d in depends.GetValueOrDefault(next) ?? []) queue.Enqueue(d);
            }
            if (sources.Count != 1)
                return new Shape(sink.Fragment.Name, sink.Fragment.Node, sink.Unit.Brick, null, null, null,
                    sources.Count == 0 ? "no source brick feeds it." : $"{sources.Count} source bricks feed it ({string.Join(", ", sources.Select(s => $"'{s.Unit.Key}'"))}) and a cursor filters one.");
            var source = sources[0];
            return new Shape(sink.Fragment.Name, sink.Fragment.Node, sink.Unit.Brick, source.Fragment.Name, source.Fragment.Node, source.Unit.Brick, null);
        }
    }
}
