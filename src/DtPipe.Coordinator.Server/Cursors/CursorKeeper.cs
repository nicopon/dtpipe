using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Stores;
using DtPipe.Jobs;

namespace DtPipe.Coordinator.Server.Cursors;

/// <summary>
/// A brick a kept cursor was built on: its role (<c>sink</c> or <c>source</c>), its key, the version it had and the values the run gave
/// the parameters it declares with no cursor marker. A value of a parameter marked <c>per-value</c> is in the cursor's key, and one
/// marked <c>shared</c> never counts, so neither is here. A cursor kept with no values has none, which reads as no values.
/// </summary>
public sealed record CursorBasis(string Role, string Brick, string Version, IReadOnlyDictionary<string, string>? Parameters = null);

/// <summary>
/// A cursor as the coordinator keeps it, for the sink branch <see cref="Alias"/> of <see cref="Pipeline"/> and the values of
/// <see cref="Key"/>: those its sink and source bricks declare <c>per-value</c>, by name, a default counting as a value; empty when no
/// parameter keys it. <see cref="Basis"/> is the sink brick and the source brick upstream of it when the value was kept; null for a
/// value a person set, which the next run that reads it adopts.
/// </summary>
public sealed record CursorRecord(
    string Pipeline, string Alias, IReadOnlyDictionary<string, string> Key, string Column, string Type, string Value,
    IReadOnlyList<CursorBasis>? Basis, string? RunId, DateTimeOffset UpdatedAt, string? SetBy);

/// <summary>
/// What a plan makes of one kept cursor: it starts <see cref="Fragment"/> from <see cref="Launch"/>, or <see cref="Refusal"/> says why it
/// cannot be served. Exactly one of the two is set. <see cref="Key"/> is the key of the entry a refusal is about, null when it is not about
/// one entry (a branch the plan lacks, a key that has no entry) or the entry has no key.
/// </summary>
public sealed record CursorJudgment(string Alias, string? Fragment, CursorLaunch? Launch, string? Refusal, IReadOnlyDictionary<string, string>? Key = null)
{
    internal static CursorJudgment Refused(string alias, string refusal, IReadOnlyDictionary<string, string>? key = null) =>
        new(alias, null, null, refusal, key is { Count: > 0 } ? key : null);
}

/// <summary>What became of one cursor a run reported: kept as <see cref="Value"/>, or not, and why.</summary>
public sealed record CursorOutcome(string Alias, bool Kept, string? Value, string? Reason);

/// <summary>
/// The cursors of the library's pipelines, one per branch that writes and per value of the parameters that key it: the highest value
/// its sink tracked in the last run that succeeded as a whole under that key. The coordinator resolves it when a run starts (the value
/// goes to the fragment holding the source the sink is fed from) and keeps the new one only at the verdict of the run, so a failed,
/// cancelled or interrupted run advances nothing. The key is the values of the parameters the sink or source brick declares
/// <c>per-value</c>; a run reads the entry of its own key. An entry is tied to the versions of its sink brick (which holds the column)
/// and its source brick, and to the values of their parameters that have no marker: when a version or such a value has changed, the run
/// is refused by name, and a person resets the cursor or sets a value. A key with no entry starts from the default of the source's
/// token, unless another entry of its cursor was kept on a brick that changed since: then the run is refused by name too. A value
/// marked <c>shared</c> never counts. A cursor kept under one value of a parameter and read under another would filter the wrong rows
/// and skip the others.
/// <para>
/// The store keeps one document per (pipeline, alias), the entries of every key: the record alone when the only entry is that of
/// the empty key, <c>{"entries": […]}</c> otherwise; memory is the truth, read once at start. Writers
/// (<see cref="Commit"/>, <see cref="Set"/>, <see cref="Reset"/>) pass one write gate, from reading a document in memory to publishing
/// it, and write the store first; a reader takes the entries in memory without waiting.
/// </para>
/// </summary>
public sealed class CursorKeeper
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    /// <summary>The key of a cursor no parameter keys.</summary>
    public static readonly IReadOnlyDictionary<string, string> NoKey = new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>
    /// The document of one (pipeline, alias) in the store when it is not the record alone: its entries, one per key.
    /// </summary>
    private sealed record CursorDocument(IReadOnlyList<CursorRecord> Entries);

    private readonly ICursorStore _store;
    private readonly BrickCatalog _bricks;
    private readonly ILogger _logger;
    private readonly object _write = new();
    // Replaced whole, never edited: a reader takes the reference once and needs no lock.
    private volatile IReadOnlyDictionary<(string Pipeline, string Alias), IReadOnlyList<CursorRecord>> _kept;

    public CursorKeeper(ICursorStore store, BrickCatalog bricks, ILogger<CursorKeeper> logger)
    {
        (_store, _bricks, _logger) = (store, bricks, logger);
        var kept = new Dictionary<(string, string), IReadOnlyList<CursorRecord>>();
        foreach (var stored in store.Load())
        {
            try
            {
                if (Read(stored) is { Count: > 0 } entries) kept[(stored.Pipeline, stored.Alias)] = entries;
            }
            catch (JsonException ex)
            {
                logger.LogWarning("Cursor {Pipeline}/{Alias} skipped: {Error}", stored.Pipeline, stored.Alias, ex.Message);
            }
        }
        _kept = kept;
    }

    /// <summary>
    /// The entries of a stored document. A document that is one record, with no <c>entries</c>, is the entry of the empty key, so a
    /// cursor kept in that form is served as it was. An entry that names another cursor, or a key its document already holds, is
    /// skipped with a warning.
    /// </summary>
    private List<CursorRecord> Read(StoredCursor stored)
    {
        using var document = JsonDocument.Parse(stored.Document);
        var root = document.RootElement;
        IReadOnlyList<CursorRecord?> read = root.ValueKind == JsonValueKind.Object && root.TryGetProperty("entries", out var listed)
            ? listed.Deserialize<List<CursorRecord?>>(Json) ?? []
            : [root.Deserialize<CursorRecord>(Json)];
        var entries = new List<CursorRecord>();
        foreach (var entry in read)
        {
            if (entry is null || entry.Pipeline != stored.Pipeline || entry.Alias != stored.Alias)
            {
                _logger.LogWarning("Cursor {Pipeline}/{Alias}: an entry skipped, it names another cursor", stored.Pipeline, stored.Alias);
                continue;
            }
            var record = entry with { Key = entry.Key is { Count: > 0 } key ? new Dictionary<string, string>(key, StringComparer.Ordinal) : NoKey };
            if (entries.Any(e => ParameterSets.Same(e.Key, record.Key)))
            {
                _logger.LogWarning("Cursor {Pipeline}/{Alias}: an entry skipped, its document holds {Key} already", stored.Pipeline, stored.Alias, ParameterSets.Show(record.Key));
                continue;
            }
            entries.Add(record);
        }
        return entries;
    }

    /// <summary>
    /// Whether a run of the pipeline whose parameters that key a cursor take <paramref name="key"/> would start one from a kept entry: an
    /// entry whose own key it agrees with. A launch beside a run of the same key is then refused, not queued.
    /// </summary>
    public bool Has(string pipeline, IReadOnlyDictionary<string, string> key) =>
        _kept.Where(k => k.Key.Pipeline == pipeline).SelectMany(k => k.Value).Any(r => Agree(r.Key, key));

    /// <summary>The pipeline's cursors, by alias and then key.</summary>
    public IReadOnlyList<CursorRecord> Of(string pipeline) => [.. Ordered(_kept.Where(k => k.Key.Pipeline == pipeline))];

    /// <summary>Every kept cursor, by pipeline, then alias, then key.</summary>
    public IReadOnlyList<CursorRecord> All() => [.. Ordered(_kept)];

    private static IEnumerable<CursorRecord> Ordered(IEnumerable<KeyValuePair<(string Pipeline, string Alias), IReadOnlyList<CursorRecord>>> kept) =>
        kept.OrderBy(k => k.Key.Pipeline, StringComparer.Ordinal).ThenBy(k => k.Key.Alias, StringComparer.Ordinal)
            .SelectMany(k => k.Value.OrderBy(r => r.Key.Count).ThenBy(r => ParameterSets.Show(r.Key), StringComparer.Ordinal));

    /// <summary>
    /// The key of a launch, read off what the nodes announce of <paramref name="bricks"/> (<c>node/brick</c>), with no plan: the value each
    /// parameter one of them declares <c>per-value</c> takes, the one <paramref name="given"/> or its default. A run's own key is
    /// <see cref="RunKey"/>, on the plan it is made with.
    /// </summary>
    public IReadOnlyDictionary<string, string> LaunchKey(IEnumerable<string> bricks, IReadOnlyDictionary<string, string>? given)
    {
        var named = bricks.ToHashSet(StringComparer.Ordinal);
        var declared = _bricks.List().Where(b => named.Contains(b.Key)).SelectMany(b => b.Parameters ?? [])
            .Where(p => p.Cursor == ParameterValues.CursorPerValue).DistinctBy(p => p.Name);
        var key = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var parameter in declared.OrderBy(p => p.Name, StringComparer.Ordinal))
            if ((given?.GetValueOrDefault(parameter.Name) ?? parameter.Default) is { } value) key[parameter.Name] = value;
        return key;
    }

    /// <summary>
    /// The key of a run made with <paramref name="plan"/> whose parameters take <paramref name="values"/>: the value of each parameter of the
    /// plan's union declared <c>per-value</c>. A name is declared alike by every brick of a plan, so each cursor's key is part of it.
    /// </summary>
    public static IReadOnlyDictionary<string, string> RunKey(DistributionPlan plan, IReadOnlyDictionary<string, string> values)
    {
        var key = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var parameter in (plan.Parameters ?? []).Where(p => p.Cursor == ParameterValues.CursorPerValue).OrderBy(p => p.Name, StringComparer.Ordinal))
            if (values.TryGetValue(parameter.Name, out var value)) key[parameter.Name] = value;
        return key;
    }

    /// <summary>
    /// What each fragment of <paramref name="plan"/> starts from: the kept value of every cursor of the pipeline under the key the run's
    /// <paramref name="values"/> give it, to the fragment that holds its source, keyed by fragment name. Throws
    /// <see cref="ConflictException"/> with the first refusal of <see cref="Judge"/>.
    /// </summary>
    public IReadOnlyDictionary<string, CursorLaunch> Launches(string pipeline, DistributionPlan plan, IReadOnlyDictionary<string, string> values)
    {
        var judgments = Judge(pipeline, plan, values);
        if (judgments.FirstOrDefault(j => j.Refusal is not null) is { } refused) throw new ConflictException(refused.Refusal!);
        return judgments.ToDictionary(j => j.Fragment!, j => j.Launch!, StringComparer.Ordinal);
    }

    /// <summary>
    /// What <paramref name="plan"/> makes of the kept cursors of the pipeline, in the order of their aliases, and never throws: where each
    /// starts from, or the sentence that says why it cannot be served (a brick changed since it was kept, its sink or its source is no
    /// longer what it was, its value is out of the rule, or another cursor already starts from the same fragment). The one judgment a
    /// launch and the health of a pipeline both read; <see cref="Launches"/> is its projection. It judges the plan it is given: a plan
    /// that is not deployable may have lost the fragment of a sink, which this would read as a cursor without a branch.
    /// <paramref name="values"/> are the values a run gives its parameters, and then each alias is judged on the entry of the run's key
    /// for it; a key with no entry is refused by name while another entry of the alias was kept on a brick that changed since, whatever
    /// its values, and starts from the default of the source's token otherwise. Null for the health, which launches nothing: it judges
    /// every kept entry, and no value, since an entry kept under one value is not critical because the default is another. Two cursors
    /// start from one fragment when entries of two aliases that one run could read together do.
    /// </summary>
    public IReadOnlyList<CursorJudgment> Judge(string pipeline, DistributionPlan plan, IReadOnlyDictionary<string, string>? values = null)
    {
        var judgments = new List<CursorJudgment>();
        var owners = new Dictionary<string, List<(string Alias, IReadOnlyDictionary<string, string> Key)>>(StringComparer.Ordinal);
        foreach (var entries in Of(pipeline).GroupBy(r => r.Alias, StringComparer.Ordinal))
        {
            var alias = entries.Key;
            var shape = Shape.Of(plan, alias);
            if (shape is null)
            {
                judgments.Add(CursorJudgment.Refused(alias,
                    $"The cursor of '{alias}' was kept for a branch that writes, and the plan of '{pipeline}' has none of that name: reset the cursor."));
                continue;
            }
            if (shape.Refusal is { } unserved)
            {
                judgments.Add(CursorJudgment.Refused(alias, $"The cursor of '{alias}' cannot be served: {unserved}"));
                continue;
            }
            var fragment = shape.SourceFragment!;
            var current = BasisOf(shape, values);
            var key = values is null ? null : KeyOf(shape, values);
            var judged = key is null ? entries.ToList() : entries.Where(e => ParameterSets.Same(e.Key, key)).ToList();
            if (key is not null && judged.Count == 0 && Stale(alias, key, entries, current) is { } stale)
                judgments.Add(CursorJudgment.Refused(alias, stale));
            foreach (var record in judged)
            {
                var named = Named(alias, record.Key);
                var held = owners.GetValueOrDefault(fragment) ?? [];
                if (record.Basis is { } basis && Changed(null, $"the cursor of {named}", basis, current, values is not null) is { } changed)
                    judgments.Add(CursorJudgment.Refused(alias, changed, record.Key));
                else if (CursorValues.Refusal(record.Type, record.Value) is { } bad)
                    judgments.Add(CursorJudgment.Refused(alias, $"The kept value of the cursor of {named} is refused: {bad} Reset the cursor or set a value.", record.Key));
                else if (held.FirstOrDefault(h => h.Alias != alias && Agree(h.Key, record.Key, either: true)) is { Alias: { } other } owner)
                    judgments.Add(CursorJudgment.Refused(alias,
                        $"The cursors of {Named(other, owner.Key)} and {named} both start from {fragment}, which takes one: reset one of them.", record.Key));
                else
                {
                    owners[fragment] = [.. held, (alias, record.Key)];
                    judgments.Add(new CursorJudgment(alias, fragment, new CursorLaunch(record.Column, CursorValues.TypeOf(record.Type)!, record.Value), null));
                }
            }
        }
        return judgments;
    }

    /// <summary>
    /// Keeps the cursors a run that succeeded as a whole reported, and says what became of each. A cursor that cannot be kept (a sink or
    /// a source the plan does not give it, a value out of the rule, a store that refuses) advances nothing and is told by name; the run
    /// stays what it was. Each cursor is kept as the entry of the key the run's <paramref name="values"/> give it, the other entries of
    /// its alias as they were.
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
            if (shape is null) outcomes.Add(Not(alias, $"'{alias}'", "no branch of that name writes in the pipeline."));
            else if (shape.Refusal is { } unserved) outcomes.Add(Not(alias, $"'{alias}'", unserved));
            else if (CursorValues.Refusal(report.Type, report.Value) is { } bad) outcomes.Add(Not(alias, $"'{alias}'", bad));
            else ready.Add((alias, report, shape));
        }
        foreach (var group in ready.GroupBy(r => r.Shape.SourceFragment))
        {
            if (group.Count() > 1)
            {
                outcomes.AddRange(group.Select(r => Not(r.Alias, $"'{r.Alias}'", $"{string.Join(" and ", group.Select(g => $"'{g.Alias}'"))} track a cursor from {group.Key}, which takes one.")));
                continue;
            }
            var (alias, report, shape) = group.Single();
            var key = KeyOf(shape, values);
            var record = new CursorRecord(
                pipeline, alias, key, report.Column, CursorValues.TypeOf(report.Type)!, report.Value, BasisOf(shape, values), runId, DateTimeOffset.UtcNow, null);
            try
            {
                Write(pipeline, alias, entries => With(entries, record));
                outcomes.Add(new CursorOutcome(alias, true, report.Value, null));
            }
            catch (StoreUnavailableException ex)
            {
                _logger.LogError(ex, "The cursor of {Pipeline}/{Alias}{For} could not be kept", pipeline, alias, For(key));
                outcomes.Add(Not(alias, Named(alias, key), "the coordinator's store refused the write, so the cursor did not advance."));
            }
        }
        return outcomes.OrderBy(o => o.Alias, StringComparer.Ordinal).ToList();

        static CursorOutcome Not(string alias, string named, string reason) => new(alias, false, null, $"the cursor of {named} was not kept: {reason}");
    }

    /// <summary>
    /// Forgets every entry of a cursor: the next run starts from the default of its source's token whatever its key. False when there was
    /// none. The reset is logged with <paramref name="by"/> and each value it forgot.
    /// </summary>
    public bool Reset(string pipeline, string alias, string by)
    {
        IReadOnlyList<CursorRecord> forgotten = [];
        Write(pipeline, alias, entries =>
        {
            forgotten = entries;
            return entries.Count == 0 ? entries : [];
        });
        foreach (var entry in forgotten)
            _logger.LogInformation("The cursor of {Pipeline}/{Alias}{For} was reset by {By}: {Old} -> reset", pipeline, alias, For(entry.Key), by, entry.Value);
        return forgotten.Count > 0;
    }

    /// <summary>
    /// Forgets the entry of <paramref name="key"/> and no other of the alias: the next run of that key starts from the default of its
    /// source's token, or is refused by name while another entry was kept on a brick that changed since. False when there was no such entry.
    /// The reset is logged with <paramref name="by"/> and the value it forgot.
    /// </summary>
    public bool Reset(string pipeline, string alias, IReadOnlyDictionary<string, string> key, string by)
    {
        CursorRecord? forgotten = null;
        Write(pipeline, alias, entries =>
        {
            forgotten = entries.FirstOrDefault(e => ParameterSets.Same(e.Key, key));
            return forgotten is null ? entries : [.. entries.Where(e => e != forgotten)];
        });
        if (forgotten is not null)
            _logger.LogInformation("The cursor of {Pipeline}/{Alias}{For} was reset by {By}: {Old} -> reset", pipeline, alias, For(key), by, forgotten.Value);
        return forgotten is not null;
    }

    /// <summary>
    /// Sets the value of the entry of <paramref name="key"/>. An entry that exists keeps its column and its type: a value is substituted as
    /// text into a query written for that type, so another type is refused until the cursor is reset. Its basis and its run are dropped, as
    /// for one that does not exist, which is created without a column: the next run that reads it adopts the bricks it meets, so a value
    /// set after a brick changed serves the run that change refused. Throws <see cref="ConflictException"/> when the type or the value is
    /// out of the rule. The change is logged with <paramref name="by"/>, the value it replaced and the new one. The other entries of the
    /// alias stay as they are.
    /// </summary>
    public CursorRecord Set(string pipeline, string alias, IReadOnlyDictionary<string, string> key, string? type, string value, string by)
    {
        CursorRecord? existing = null;
        CursorRecord? made = null;
        Write(pipeline, alias, entries =>
        {
            existing = entries.FirstOrDefault(e => ParameterSets.Same(e.Key, key));
            var kind = CursorValues.TypeOf(type ?? existing?.Type)
                ?? throw new ConflictException(type is null ? "Name the type of the value: integer, datetime or string." : $"The type '{type}' is none of integer, datetime, string.");
            if (existing is not null && kind != existing.Type)
                throw new ConflictException($"The cursor of {Named(alias, key)} is kept as {existing.Type}, and a value of type {kind} would be written into a query made for it: reset the cursor first.");
            if (CursorValues.Refusal(kind, value) is { } bad) throw new ConflictException($"The value is refused: {bad}");
            made = new CursorRecord(
                pipeline, alias, key.Count == 0 ? NoKey : new Dictionary<string, string>(key, StringComparer.Ordinal), existing?.Column ?? "", kind, value, null, null,
                DateTimeOffset.UtcNow, by);
            return With(entries, made);
        });
        _logger.LogInformation("The cursor of {Pipeline}/{Alias}{For} was set by {By}: {Old} -> {New}", pipeline, alias, For(key), by, existing?.Value ?? "(none)", value);
        return made!;
    }

    /// <summary>
    /// The one way a document changes: under the write gate, from the entries in memory to the ones <paramref name="change"/> makes of
    /// them, written to the store and then published, so two writers of one document never write over each other's entry. A change that
    /// throws, or a store that refuses, leaves both as they were; a change that returns the entries it was given writes nothing.
    /// </summary>
    private void Write(string pipeline, string alias, Func<IReadOnlyList<CursorRecord>, IReadOnlyList<CursorRecord>> change)
    {
        lock (_write)
        {
            var kept = _kept;
            var entries = kept.GetValueOrDefault((pipeline, alias)) ?? [];
            var next = change(entries);
            if (ReferenceEquals(next, entries)) return;
            if (next.Count == 0) _store.Delete(pipeline, alias);
            else _store.Save(pipeline, alias, Serialize(next));
            var published = new Dictionary<(string, string), IReadOnlyList<CursorRecord>>(kept);
            if (next.Count == 0) published.Remove((pipeline, alias));
            else published[(pipeline, alias)] = next;
            _kept = published;
        }
    }

    /// <summary>
    /// The document of <paramref name="entries"/>: the record alone when the only entry is that of the empty key, the form a coordinator
    /// that keys none reads, and a <see cref="CursorDocument"/> otherwise.
    /// </summary>
    private static string Serialize(IReadOnlyList<CursorRecord> entries) =>
        entries is [{ Key.Count: 0 } only]
            ? JsonSerializer.Serialize(only, Json)
            : JsonSerializer.Serialize(new CursorDocument(entries), Json);

    /// <summary><paramref name="entries"/> with <paramref name="record"/> in place of the entry of its key.</summary>
    private static IReadOnlyList<CursorRecord> With(IReadOnlyList<CursorRecord> entries, CursorRecord record) =>
        [.. entries.Where(e => !ParameterSets.Same(e.Key, record.Key)), record];

    /// <summary>
    /// Whether <paramref name="kept"/> holds no value <paramref name="key"/> gives otherwise: a run of that key reads an entry kept under it.
    /// With <paramref name="either"/>, the two only agree on the names both hold: one run can read both entries.
    /// </summary>
    internal static bool Agree(IReadOnlyDictionary<string, string> kept, IReadOnlyDictionary<string, string> key, bool either = false) =>
        kept.All(p => key.TryGetValue(p.Key, out var value) ? value == p.Value : either);

    /// <summary>A cursor as a sentence names it: its alias, and the values of its key when it has one.</summary>
    private static string Named(string alias, IReadOnlyDictionary<string, string> key) => $"'{alias}'{For(key)}";

    private static string For(IReadOnlyDictionary<string, string> key) => key.Count == 0 ? "" : $" for {ParameterSets.Show(key)}";

    /// <summary>
    /// The key the entry <paramref name="alias"/> takes in a run of <paramref name="plan"/> whose parameters take <paramref name="values"/>,
    /// as <see cref="Judge"/> reads it; empty when the plan has no such branch or no parameter keys it.
    /// </summary>
    public IReadOnlyDictionary<string, string> KeyFor(DistributionPlan plan, string alias, IReadOnlyDictionary<string, string> values) =>
        Shape.Of(plan, alias) is { Refusal: null } shape ? KeyOf(shape, values) : NoKey;

    /// <summary>
    /// The parameters whose values key the cursor of <paramref name="alias"/>: those its sink and source bricks declare <c>per-value</c>,
    /// read off <paramref name="plan"/> (its sink and its one source) and off what the nodes announce of those bricks now, as
    /// <see cref="Judge"/> reads them, so an entry written under them is an entry a run reads. When they cannot be known the list is null and
    /// <c>Why</c> says the reason: no plan (<paramref name="noPlan"/>), no such branch, no one source, a brick not announced or offline, named.
    /// Empty when no parameter keys it.
    /// </summary>
    public (IReadOnlyList<ParameterInfo>? Declared, string? Why) KeyDeclarations(DistributionPlan? plan, string? noPlan, string alias)
    {
        if (plan is null) return (null, noPlan ?? "it has no plan");
        var shape = Shape.Of(plan, alias);
        if (shape is null) return (null, $"'{alias}' is no branch that writes in its plan");
        if (shape.Refusal is { } unserved) return (null, $"'{alias}' cannot be served: {unserved}");
        var bricks = new[] { $"{shape.SinkNode}/{shape.SinkBrick}", $"{shape.SourceNode}/{shape.SourceBrick}" }.Select(k => (Key: k, Brick: _bricks.Find(k))).ToList();
        if (bricks.FirstOrDefault(b => b.Brick is not { Online: true }) is { Key: { } missing } gone)
            return (null, gone.Brick is null ? $"the brick '{missing}' is not announced" : $"the brick '{missing}' is offline");
        return ([.. bricks.SelectMany(b => b.Brick!.Parameters ?? []).Where(p => p.Cursor == ParameterValues.CursorPerValue)
            .DistinctBy(p => p.Name).OrderBy(p => p.Name, StringComparer.Ordinal)], null);
    }

    /// <summary>
    /// Why a person may not set the entry of <paramref name="key"/> of <paramref name="alias"/> now, or null when it may be written: it
    /// must be exactly the parameters that key the cursor (<see cref="KeyDeclarations"/> on <paramref name="plan"/>, <paramref name="noPlan"/> saying why there is none), each with a value its
    /// <c>enum</c> lists, so the entry is one a run reads. A key given when those parameters cannot be known is refused, never written as
    /// given. No key is refused when the cursor has one: the names to give are in the sentence. When they cannot be known it is refused
    /// only if an entry kept for the alias already has one, which names them.
    /// </summary>
    public string? SetRefusal(string pipeline, string alias, DistributionPlan? plan, string? noPlan, IReadOnlyDictionary<string, string> key)
    {
        var (declared, why) = KeyDeclarations(plan, noPlan, alias);
        if (key.Count > 0)
        {
            if (declared is null)
                return $"The parameters that key the cursor of '{alias}' cannot be known now: {why}, so the entry for {ParameterSets.Show(key)} is not written.";
            if (declared.Count == 0)
                return $"The cursor of '{alias}' is keyed by no parameter: set it with no key.";
            var names = declared.Select(p => p.Name).ToHashSet(StringComparer.Ordinal);
            if (!names.SetEquals(key.Keys))
                return $"The cursor of '{alias}' is keyed by {string.Join(", ", names.Order(StringComparer.Ordinal))}, each given once: {Admitted(declared)}.";
            foreach (var parameter in declared)
                if (!(parameter.Values ?? []).Contains(key[parameter.Name]))
                    return $"'{key[parameter.Name]}' is no value of {parameter.Name} for the cursor of '{alias}': {Admitted(declared)}.";
            return null;
        }
        var expected = declared is not null
            ? declared.Select(p => p.Name).ToList()
            : Of(pipeline).Where(r => r.Alias == alias).SelectMany(r => r.Key.Keys).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
        if (expected.Count == 0) return null;
        var form = "?" + string.Join("&", expected.Select(n => $"{n}=…"));
        return $"The cursor of '{alias}' is keyed by {string.Join(", ", expected)}: name the entry to set ({form})" + (declared is null ? "." : $", {Admitted(declared)}.");

        static string Admitted(IReadOnlyList<ParameterInfo> declared) =>
            string.Join("; ", declared.Select(p => $"{p.Name} takes {string.Join(", ", p.Values ?? [])}"));
    }

    /// <summary>
    /// The key of the cursor of <paramref name="shape"/> in a run whose parameters take <paramref name="values"/>: the value of each
    /// parameter its sink or source brick declares <c>per-value</c>.
    /// </summary>
    private IReadOnlyDictionary<string, string> KeyOf(Shape shape, IReadOnlyDictionary<string, string> values)
    {
        var key = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var parameter in DeclaredBy(shape).Where(p => p.Cursor == ParameterValues.CursorPerValue).OrderBy(p => p.Name, StringComparer.Ordinal))
            if (values.TryGetValue(parameter.Name, out var value)) key[parameter.Name] = value;
        return key.Count == 0 ? NoKey : key;
    }

    private IEnumerable<ParameterInfo> DeclaredBy(Shape shape) =>
        new[] { $"{shape.SinkNode}/{shape.SinkBrick}", $"{shape.SourceNode}/{shape.SourceBrick}" }.SelectMany(b => _bricks.Find(b)?.Parameters ?? []);

    /// <summary>
    /// The bricks a cursor is built on, each with its version and, when <paramref name="values"/> are given, the values of the parameters
    /// that brick declares with no cursor marker (a brick declares none: no values). A marker this coordinator does not know is read as
    /// none, so its value still refuses a run that changes it.
    /// </summary>
    private IReadOnlyList<CursorBasis> BasisOf(Shape shape, IReadOnlyDictionary<string, string>? values) =>
    [
        BasisOf("sink", $"{shape.SinkNode}/{shape.SinkBrick}", values),
        BasisOf("source", $"{shape.SourceNode}/{shape.SourceBrick}", values),
    ];

    private CursorBasis BasisOf(string role, string key, IReadOnlyDictionary<string, string>? values)
    {
        var brick = _bricks.Find(key);
        var own = values is null ? null : (brick?.Parameters ?? [])
            .Where(p => p.Cursor is not (ParameterValues.CursorPerValue or ParameterValues.CursorShared) && values.ContainsKey(p.Name))
            .ToDictionary(p => p.Name, p => values[p.Name], StringComparer.Ordinal);
        return new CursorBasis(role, key, brick?.Version ?? "", own is { Count: > 0 } ? own : null);
    }

    /// <summary>
    /// The refusal of a run whose key has no entry for <paramref name="alias"/> while another entry of it was kept on a brick that changed
    /// since (another sink or source, another version): that entry is where the cursor stood before the change (adding a <c>per-value</c>
    /// marker is one), and starting the new key from the default would read again what it had already passed. The values of the other
    /// entries are not compared. Null when no entry is stale, and then the key starts from the default of the source's token.
    /// </summary>
    private static string? Stale(
        string alias, IReadOnlyDictionary<string, string> key, IEnumerable<CursorRecord> entries, IReadOnlyList<CursorBasis> current)
    {
        foreach (var entry in entries)
            if (entry.Basis is { } basis
                && Changed($"The cursor of '{alias}' has no entry {KeyWords(key)}", $"its entry {KeyWords(entry.Key)}", basis, current, judgeValues: false) is { } changed)
                return changed;
        return null;
    }

    private static string KeyWords(IReadOnlyDictionary<string, string> key) => key.Count == 0 ? "of the empty key" : $"for {ParameterSets.Show(key)}";

    /// <summary>
    /// How <paramref name="current"/> differs from the bricks <paramref name="kept"/> names, in one sentence about
    /// <paramref name="subject"/> that ends with the way out: a brick gone, a version moved, the source no longer the one, and the values
    /// of the parameters with no marker when <paramref name="judgeValues"/>. <paramref name="lead"/>, when given, opens the sentence.
    /// </summary>
    private static string? Changed(string? lead, string subject, IReadOnlyList<CursorBasis> kept, IReadOnlyList<CursorBasis> current, bool judgeValues)
    {
        string Say(string clause) => (lead is null ? char.ToUpperInvariant(clause[0]) + clause[1..] : $"{lead}, and {clause}") + ": reset the cursor or set a value.";
        foreach (var brick in kept)
        {
            var same = current.FirstOrDefault(c => c.Role == brick.Role && c.Brick == brick.Brick);
            if (same is null)
                return Say($"the {brick.Role} brick '{brick.Brick}' is no longer the one {subject} was kept with");
            if (same.Version != brick.Version)
                return Say($"the {brick.Role} brick '{brick.Brick}' changed since {subject} was kept (version {brick.Version} → {same.Version})");
            if (judgeValues && !ParameterSets.Same(brick.Parameters, same.Parameters))
                return Say($"the {brick.Role} brick '{brick.Brick}' is given other parameter values than when {subject} was kept ({ParameterSets.Show(brick.Parameters)} → {ParameterSets.Show(same.Parameters)})");
        }
        return current.Count != kept.Count ? Say($"the source of {subject} is no longer the one it was kept with") : null;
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
