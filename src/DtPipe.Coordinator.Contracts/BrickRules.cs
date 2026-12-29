using System.Text;
using System.Text.Json;
using DtPipe.Jobs;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Coordinator.Contracts;

/// <summary>A brick reduced to what matching needs: its kind and the canonical text of its branch.</summary>
public sealed record BrickForm(BrickKind Kind, string Canonical);

/// <summary>
/// What the dtpipe of a node says of one of its transformers. <see cref="Declarative"/>: its options say all it does.
/// <see cref="Options"/>: the keys the <c>options</c> of its step may hold, null when it does not say. <see cref="Mapped"/>: its step names
/// its columns under <c>mappings</c> alone; otherwise its options name them too.
/// </summary>
public sealed record TransformerTrait(bool Declarative, IReadOnlyList<string>? Options = null, bool Mapped = false);

/// <summary>
/// What the dtpipe of a node says of its transformers, by name, or in <see cref="Unsaid"/> why it said nothing. No name is known here: the
/// answer is dtpipe's own (<c>dtpipe providers</c>).
/// </summary>
public sealed record TransformerTraits(IReadOnlyDictionary<string, TransformerTrait> Named, string? Unsaid = null)
{
    /// <summary>No answer, and why.</summary>
    public static TransformerTraits None(string why) => new(new Dictionary<string, TransformerTrait>(), why);
}

/// <summary>
/// What a branch has to be for a data node to run it. The coordinator uses the same reading to refuse a branch that is no
/// brick and the node host uses it to refuse anything else, so the designer can
/// never call something a brick that the node then declines.
/// <para>
/// Two layers. <b>Structure</b>, always: a data node reads and writes, so a branch carries no processor and reads at most one other
/// branch; everything between belongs on a runner. The one exception is a source that hides or shapes what it hands over: its owner
/// may declare steps on it, each of them declarative, and only the branch that is that very brick carries them. <b>Bricks</b>,
/// unless the host registered a fragment gate that waives it: the branch is also one of the node's own bricks as its owner declared
/// them, or a bare arrow edge.
/// </para>
/// </summary>
public static class BrickRules
{
    public const string ArrowEndpoint = "arrow:-";

    /// <summary>
    /// provider-options keys that name a processor rather than a reader or writer: the <c>stream-processor</c> entries of
    /// <c>dtpipe providers</c>, which <c>BrickRulesProcessorsTests</c> compares with this list.
    /// </summary>
    public static readonly IReadOnlyList<string> Processors = ["sql", "merge"];

    private const string RunnerHint = "a data node only reads and writes, as its bricks do, and everything between belongs on a runner";

    // What a branch that only reads or writes may carry: where it reads and writes, and the engine
    // settings that bound how many rows or bytes move (an exported job writes them on every branch), and the
    // schema its owner declares for what it reads, a file the node reads as it reads the source. A key
    // that computes (ref) or writes to the node's disk (checkpoint, state, a log or metrics path)
    // is not on the list, so a key dtpipe adds later is refused until someone decides. Two exceptions, each judged apart:
    // a sink's cursor column (CursorKey), whose file is the node's own, never the brick's, and the steps of a source
    // (transformers), which StepsRefusal judges when it is declared and a fragment carries as that brick alone.
    // The parameters a branch declares are read and judged by ParameterValues, which DeclaredRefusal applies.
    private static readonly HashSet<string> IoKeys = new(
        [JobKeys.Input, JobKeys.Output, JobKeys.From, JobKeys.ProviderOptions, JobKeys.Parameters, "batch-size", "max-batch-bytes", "limit", "sampling-rate", "sampling-seed", SchemaKey, "schema-load-mode"],
        StringComparer.Ordinal);
    private const string SchemaKey = "schema-load";

    // The other options a reader takes the types of its columns from: beside them a schema is refused.
    private static readonly string[] SchemaOptions = [SchemaKey, "column-types", "auto-column-types"];
    private static readonly YamlScalarNode FromKey = new(JobKeys.From);

    /// <summary>The column a sink brick tracks the highest value of; the node adds the file that keeps it.</summary>
    public const string CursorKey = "cursor";
    private static readonly YamlScalarNode OutputKey = new(JobKeys.Output);

    /// <summary>The form a brick has as its node declares it.</summary>
    public static BrickForm Declared(BrickKind kind, YamlMappingNode branch) => new(kind, Canonical(branch));

    /// <summary>
    /// The version of a brick declared as <paramref name="branch"/>: the start of the SHA-256 of its canonical text, taken once
    /// by the node that owns the text. Variables stay as the <c>${{Name}}</c> tokens the text holds, so no value enters the hash.
    /// A secret written in the text itself would, and the version would let anyone who sees it test guesses offline: a brick keeps
    /// its secrets in <c>${{Name}}</c> or <c>keyring://</c> references.
    /// </summary>
    public static string VersionOf(BrickKind kind, YamlMappingNode branch) =>
        ContentHash.Of(Declared(kind, branch).Canonical, 12);

    /// <summary>
    /// The form of a whole branch, with the wiring the planner adds around a brick set aside: a sink is
    /// fed through <c>from</c>, and a source sent straight to another node gains <c>output: arrow:-</c>.
    /// </summary>
    public static BrickForm FormOf(YamlMappingNode branch)
    {
        var isSink = JobYaml.Has(branch, JobKeys.From);
        var kept = branch.Children.Where(kv =>
            !kv.Key.Equals(FromKey)
            && !(!isSink && kv.Key.Equals(OutputKey) && kv.Value is YamlScalarNode { Value: ArrowEndpoint }));
        return new BrickForm(isSink ? BrickKind.Sink : BrickKind.Source, Canonical(new YamlMappingNode(kept)));
    }

    /// <summary>
    /// Why a data node offering <paramref name="bricks"/> must not run this branch, or <c>null</c> when it
    /// may. With <paramref name="requireBricks"/> the branch must also be one of those bricks, the bare
    /// inbound end of an edge (<c>input: arrow:-</c>), or a relay of another branch of the fragment onto
    /// an edge; without it, any reader or writer passes. Anything else can reach the node's own data or
    /// environment in a way its owner never declared. A branch that carries steps is one of those bricks in either case: a step
    /// is the owner's word on the data, never what a job adds to it on the node.
    /// </summary>
    public static string? Refusal(
        string alias, YamlMappingNode branch, IReadOnlySet<string> fragmentAliases, IReadOnlyList<BrickForm> bricks,
        bool requireBricks)
    {
        var form = FormOf(branch);
        var isBrick = bricks.Any(b => b.Kind == form.Kind && b.Canonical == form.Canonical);
        if (StructureRefusal(alias, branch, mayCarrySteps: isBrick) is { } structure) return structure;
        if (!requireBricks || isBrick) return null;

        var keys = KeysOf(branch);
        if (keys.SetEquals([JobKeys.Input]) && JobYaml.Scalar(branch, JobKeys.Input) == ArrowEndpoint) return null;

        if (keys.SetEquals([JobKeys.From, JobKeys.Output]) && JobYaml.Scalar(branch, JobKeys.Output) == ArrowEndpoint
            && JobYaml.Aliases(branch, JobKeys.From) is [var source] && source != alias && fragmentAliases.Contains(source))
            return null;

        return $"'{alias}' is not one of this node's bricks as its owner declared them, nor a bare arrow edge.";
    }

    private static HashSet<string> KeysOf(YamlMappingNode branch) =>
        branch.Children.Keys.OfType<YamlScalarNode>().Select(k => k.Value ?? "").ToHashSet(StringComparer.Ordinal);

    // The first layer: what a branch does, whoever wrote it. mayCarrySteps leaves its transformers to the caller.
    private static string? StructureRefusal(string alias, YamlMappingNode branch, bool mayCarrySteps)
    {
        var keys = KeysOf(branch);

        if (keys.Contains(CursorKey) && keys.Contains(JobKeys.Input))
            return $"'{alias}' reads a source and sets a cursor: a cursor is the column a sink tracks, and a source is filtered by ${{{{cursor://|default}}}}.";
        if (keys.Contains(SchemaKey) && !keys.Contains(JobKeys.Input))
            return $"'{alias}' sets {SchemaKey} and reads no source: a schema is declared for what a brick reads.";
        if (CursorTokenRefusal(alias, branch) is { } token) return token;

        var extra = keys.Where(k => !IoKeys.Contains(k) && k != CursorKey && !(mayCarrySteps && k == JobKeys.Transformers)).Order(StringComparer.Ordinal).ToList();
        if (extra.Count > 0) return $"'{alias}' does more than read or write ({string.Join(", ", extra)}): {RunnerHint}.";

        var processor = JobYaml.Mapping(branch, JobKeys.ProviderOptions)?.Children.Keys.OfType<YamlScalarNode>()
            .Select(k => k.Value ?? "").FirstOrDefault(Processors.Contains);
        if (processor is not null) return $"'{alias}' runs the {processor} processor: {RunnerHint}.";

        return JobYaml.Aliases(branch, JobKeys.From).Count > 1 ? $"'{alias}' reads several branches at once: {RunnerHint}." : null;
    }

    /// <summary>Whether a branch carries steps: what its declaration is then judged on is the word of the dtpipe that would run them.</summary>
    public static bool HasSteps(YamlMappingNode branch) => JobYaml.Has(branch, JobKeys.Transformers);

    /// <summary>
    /// Whether the owner of a branch said the schema or the types of what it reads, on the branch or in the options of its reader, in any
    /// spelling dtpipe reads an option's key in: nothing else says them then.
    /// </summary>
    public static bool SaysItsSchema(YamlMappingNode branch) => Says(branch, SchemaOptions);

    /// <summary>Whether that owner declared a schema, which each run then holds the source to (<c>schema-load</c>).</summary>
    public static bool DeclaresItsSchema(YamlMappingNode branch) => Says(branch, [SchemaKey]);

    private static bool Says(YamlMappingNode branch, string[] options) =>
        new[] { branch }.Concat(JobYaml.Mapping(branch, JobKeys.ProviderOptions)?.Children.Values.OfType<YamlMappingNode>() ?? [])
            .SelectMany(keys => keys.Children.Keys.OfType<YamlScalarNode>())
            .Any(key => options.Any(option => Bare(option) == Bare(key.Value ?? "")));

    private static string Bare(string key) => key.Replace("-", "").Replace("_", "").ToLowerInvariant();

    /// <summary>
    /// Why the brick <paramref name="id"/> may not carry the steps its <paramref name="branch"/> holds, or <c>null</c> when it may: a
    /// source alone does, each step is declarative by the word of the dtpipe that would run it, which <paramref name="traits"/> is,
    /// each has something to do by the same word, and none reads a value that arrives with a run, which would let whoever starts it change what the brick hides.
    /// </summary>
    private static string? StepsRefusal(string id, YamlMappingNode branch, TransformerTraits? traits)
    {
        if (!JobYaml.Has(branch, JobKeys.Input) || JobYaml.Has(branch, JobKeys.Output) || JobYaml.Has(branch, JobKeys.From))
            return $"'{id}' writes and carries steps: among bricks only a source may, so put them in the pipeline.";

        var steps = branch[JobKeys.Transformers];
        if (steps is not YamlSequenceNode list || list.Children.Any(s => s is not YamlMappingNode))
            return $"'{id}' sets {JobKeys.Transformers} to something that is no list of steps: write one '- type: …' for each.";

        foreach (var token in VariableTokens.Of(JobYaml.Serialize(new YamlMappingNode { { id, steps } })))
        {
            var what = token.Expression.StartsWith(ParameterValues.Scheme, StringComparison.OrdinalIgnoreCase)
                ? $"parameter '{token.Expression[ParameterValues.Scheme.Length..]}'"
                : token.Expression.StartsWith(CursorScheme, StringComparison.OrdinalIgnoreCase) ? "cursor" : null;
            if (what is not null)
                return $"'{id}' reads the {what} in its steps: a value that arrives with a run may choose the rows a brick reads, never what its steps hide, so write the value itself.";
        }

        if (traits is not { Unsaid: null })
            return $"'{id}' carries steps, and the dtpipe this node runs does not say which of its transformers are declarative: {traits?.Unsaid ?? "it was not asked"}.";
        foreach (var step in list.Children.Cast<YamlMappingNode>())
        {
            if (JobYaml.Scalar(step, "type") is not { Length: > 0 } type)
                return $"'{id}' carries a step that names no type.";
            var known = traits.Named.Where(t => string.Equals(t.Key, type, StringComparison.OrdinalIgnoreCase)).Select(t => t.Value).ToList();
            if (known.Count == 0)
                return $"'{id}' carries the {type} step, and the dtpipe this node runs does not know it, or does not say whether it is declarative.";
            if (known.Any(t => !t.Declarative))
                return $"'{id}' carries the {type} step, which is not declarative (it runs code, or reads more than the rows it receives): put it in the pipeline, where a runner runs it.";
            if (IdleRefusal(id, type, step, known[0]) is { } idle) return idle;
        }
        return null;
    }

    /// <summary>
    /// Why a step would hand over what it was written to hide, or <c>null</c>: it sets an option it does not have, which the dtpipe that runs
    /// it leaves aside with a warning no one reads on a node, or it names no column.
    /// </summary>
    private static string? IdleRefusal(string id, string type, YamlMappingNode step, TransformerTrait trait)
    {
        if (trait.Options is not { } known)
            return $"'{id}' carries the {type} step, and the dtpipe this node runs does not say which options it takes.";
        var options = JobYaml.Mapping(step, "options")?.Children.Select(o => (Key: (o.Key as YamlScalarNode)?.Value ?? "", (o.Value as YamlScalarNode)?.Value)).ToList() ?? [];
        var takes = known.Count == 0 ? "none" : string.Join(", ", known);
        if (options.FirstOrDefault(o => !known.Any(k => Bare(k) == Bare(o.Key))).Key is { } unknown)
            return $"'{id}' sets the option '{unknown}' of its {type} step, which has none of that name, so the step would leave it aside. Its options: {takes}.";
        var named = JobYaml.Mapping(step, "mappings") is { Children.Count: > 0 } || (!trait.Mapped && options.Any(o => !string.IsNullOrWhiteSpace(o.Value)));
        return named
            ? null
            : $"'{id}' carries a {type} step that names no column, so it would do nothing: name them under 'mappings'{(trait.Mapped ? "" : $", or in its options ({takes})")}.";
    }

    private const string CursorScheme = "cursor://";

    /// <summary>The <c>${{cursor://path|default}}</c> tokens of <paramref name="text"/>, each as its path and its default (null when it has none).</summary>
    private static IEnumerable<(string Path, string? Default)> CursorTokens(string text)
    {
        foreach (var token in VariableTokens.Of(text))
        {
            if (!token.Expression.StartsWith(CursorScheme, StringComparison.OrdinalIgnoreCase)) continue;
            var body = token.Expression[CursorScheme.Length..];
            var bar = body.IndexOf('|');
            yield return bar >= 0 ? (body[..bar].Trim(), body[(bar + 1)..]) : (body.Trim(), null);
        }
    }

    /// <summary>
    /// Why a branch's <c>${{cursor://…}}</c> is refused, or <c>null</c>: the value of a cursor reaches the fragment from the coordinator, so
    /// the token names no file (<c>${{cursor://|default}}</c>) and the child reads none.
    /// </summary>
    public static string? CursorTokenRefusal(string alias, YamlMappingNode branch)
    {
        foreach (var (path, _) in CursorTokens(JobYaml.Serialize(new YamlMappingNode { { alias, branch } })))
        {
            if (path.Length > 0)
                return $"'{alias}' reads the cursor file '{path}': the coordinator gives a fragment its cursor, so write ${{{{cursor://|default}}}}.";
        }
        return null;
    }

    /// <summary>
    /// What a branch of kind <paramref name="kind"/> does with a cursor, or <c>null</c> when it does nothing: a sink that sets
    /// <see cref="CursorKey"/> keeps the highest value of that column, a source that holds a <c>${{cursor://|default}}</c> reads the value a
    /// run starts from. The one reading of it, which the node announces and nothing else repeats; it judges nothing, so a branch
    /// <see cref="Refusal"/> refuses may still have an answer.
    /// </summary>
    public static BrickCursor? CursorOf(BrickKind kind, YamlMappingNode branch)
    {
        if (kind == BrickKind.Sink)
            return JobYaml.Scalar(branch, CursorKey) is { } column && !string.IsNullOrWhiteSpace(column)
                ? new BrickCursor(CursorRoles.Keeps, Column: column)
                : null;
        foreach (var (_, fallback) in CursorTokens(JobYaml.Serialize(branch)))
            return new BrickCursor(CursorRoles.Reads, Default: fallback);
        return null;
    }

    /// <summary>
    /// Why a node must not offer the brick <paramref name="id"/> declared as <paramref name="branch"/>, or
    /// <c>null</c> when it may: a brick is something the node itself would run, so it obeys the structure
    /// rule too, and is announced only if it does. The steps of a source are judged by <paramref name="traits"/>, what the dtpipe
    /// that would run them says of its transformers, asked for when <see cref="HasSteps"/> says the branch carries some: without
    /// it, a brick that does is refused. Its parameters obey <see cref="ParameterValues.Read"/>, and each has a
    /// default: a brick is checked with its defaults, at registration and at arming, never with a run's values.
    /// </summary>
    public static string? DeclaredRefusal(string id, YamlMappingNode branch, TransformerTraits? traits = null)
    {
        if (StructureRefusal(id, branch, mayCarrySteps: true) is { } structure) return structure;
        if (HasSteps(branch) && StepsRefusal(id, branch, traits) is { } steps) return steps;
        var (declarations, refusal) = ParameterValues.Read(id, branch);
        if (refusal is not null) return refusal;
        return declarations.FirstOrDefault(d => d.Default is null) is { } missing
            ? $"'{id}' declares the parameter '{missing.Name}' without a default: a brick is checked with its defaults, so each of its parameters has one."
            : null;
    }

    /// <summary>
    /// The first branch of a fragment's job a data node may not run, described, or <c>null</c> when it may
    /// run all of it. A job it cannot read is refused too.
    /// </summary>
    public static string? FragmentRefusal(string yaml, IReadOnlyList<BrickForm> bricks, bool requireBricks)
    {
        try
        {
            var job = JobYaml.Parse(yaml);
            var aliases = JobYaml.Branches(job).Select(b => b.Alias).ToHashSet(StringComparer.Ordinal);
            foreach (var (alias, branch) in JobYaml.Branches(job))
            {
                if (Refusal(alias, branch, aliases, bricks, requireBricks) is { } reason) return reason;
            }
            return null;
        }
        catch (Exception ex)
        {
            return $"the fragment is not readable: {ex.Message}";
        }
    }

    /// <summary>
    /// A form that ignores key order and scalar style: two branches that dtpipe reads the same way
    /// have the same canonical text. What a brick is matched on, and hashed into its version.
    /// </summary>
    public static string Canonical(YamlNode node)
    {
        var text = new StringBuilder();
        void Write(YamlNode n)
        {
            switch (n)
            {
                case YamlMappingNode m:
                    text.Append('{');
                    var first = true;
                    foreach (var (key, value) in m.Children.OrderBy(kv => ((YamlScalarNode)kv.Key).Value, StringComparer.Ordinal))
                    {
                        if (!first) text.Append(',');
                        first = false;
                        text.Append(JsonSerializer.Serialize(((YamlScalarNode)key).Value)).Append(':');
                        Write(value);
                    }
                    text.Append('}');
                    break;
                case YamlSequenceNode s:
                    text.Append('[');
                    for (var i = 0; i < s.Children.Count; i++)
                    {
                        if (i > 0) text.Append(',');
                        Write(s.Children[i]);
                    }
                    text.Append(']');
                    break;
                case YamlScalarNode s:
                    text.Append(JsonSerializer.Serialize(s.Value));
                    break;
            }
        }
        Write(node);
        return text.ToString();
    }
}
