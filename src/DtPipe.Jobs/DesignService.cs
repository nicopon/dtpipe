using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Jobs;

/// <summary>
/// The kinds of card the designer draws. Each one is one branch of the job, except where
/// <see cref="DesignService.Compose"/> joins a chain of cards back into the branch they came from.
/// </summary>
public static class StepKinds
{
    public const string Source = "source";
    public const string Sink = "sink";
    public const string Transform = "transform";
    public const string Sql = "sql";
    public const string Merge = "merge";

    /// <summary>A branch no other kind describes, kept as its own YAML: imported, never lost.</summary>
    public const string Branch = "branch";
}

/// <summary>
/// One card. A source or a sink names a brick by <see cref="Brick"/> (<see cref="IBrickLookup"/>),
/// or carries its own endpoint as <see cref="Yaml"/>: <c>input</c> or <c>output</c>, the keys of
/// that side (<see cref="BranchSides"/>) and its provider-options blocks. <see cref="Transformers"/>
/// is the <c>transformers</c> list as JSON; <see cref="Yaml"/> is also the body of a
/// <see cref="StepKinds.Branch"/> step.
/// </summary>
public sealed record DesignStep(
    string Alias, string Kind, string? Brick = null, IReadOnlyList<string>? From = null, IReadOnlyList<string>? Ref = null,
    string? Query = null, JsonArray? Transformers = null, string? Yaml = null, string? Comment = null);

/// <summary>
/// The steps of a job and its header: <see cref="Header"/> holds the leading <c>#</c> comments of
/// the job verbatim, without parsing.
/// </summary>
public sealed record DesignModel(
    string? Header, IReadOnlyList<DesignStep> Steps, JsonObject? Layout = null);

/// <summary>
/// What the designer shows for a step besides the step itself: its brick, its node, and the branch
/// of the composed job that runs it (<see cref="Branch"/>, its own alias unless a chain was joined).
/// <see cref="RunnerRefusal"/> says why the step cannot be part of the job when the job uses a brick: what it reaches that a
/// runner does not (<see cref="RunnerReach"/>).
/// </summary>
public sealed record StepInfo(
    string Alias, string? Node, string? BrickVersion, string? BrickTitle, IReadOnlyList<string> DependsOn, string? Branch = null,
    string? RunnerRefusal = null);

public sealed record DesignResult(
    DesignModel Model, string Yaml, IReadOnlyList<StepInfo> Steps, IReadOnlyList<string> Errors, IReadOnlyList<string> Warnings)
{
    public bool Valid => Errors.Count == 0;
}

/// <summary>
/// Converts between the designer's cards and a dtpipe job, both ways, and is the only writer of the
/// job text, for <c>dtpipe studio</c> and the coordinator alike. A composed job is a plain dtpipe
/// job: a source or sink brick is written as the reference to it (<see cref="BrickRef"/>, which the engine never
/// reads: the node that hosts the brick composes the rest), and a branch <paramref name="endpoints"/> took apart
/// into its own source, transform and sink cards is joined back into one branch.
/// </summary>
public sealed partial class DesignService(IBrickLookup bricks, IEndpointRules? endpoints = null)
{
    /// <summary>
    /// A source or a sink inside a branch: the branch's own endpoint (<see cref="Local"/>).
    /// <see cref="Keys"/> and <see cref="Components"/> are the branch keys and provider-options
    /// blocks it accounts for.
    /// </summary>
    private sealed record Endpoint(
        string Kind, YamlMappingNode Local, IReadOnlySet<string> Keys, IReadOnlySet<string> Components);

    public DesignResult Compose(DesignModel model)
    {
        var errors = new List<string>();
        var warnings = new List<string>();
        var steps = model.Steps;
        var aliases = new HashSet<string>(StringComparer.Ordinal);
        var infos = new List<StepInfo>();

        foreach (var step in steps)
        {
            if (!AliasPattern().IsMatch(step.Alias ?? ""))
                errors.Add($"'{step.Alias}' is not a usable alias: a letter first, then letters, digits, '_' or '-'.");
            else if (!aliases.Add(step.Alias!))
                errors.Add($"Two steps are named '{step.Alias}'.");
        }

        // A step whose alias is unusable or taken is reported above and composes into nothing.
        var usable = new HashSet<string>(aliases, StringComparer.Ordinal);
        var branches = new List<(string Alias, YamlMappingNode Branch, string? Comment)>();
        var joinable = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var step in steps)
        {
            if (!usable.Remove(step.Alias ?? "")) continue;
            var from = step.From ?? [];
            var refs = step.Ref ?? [];
            DesignBrick? brick = null;
            YamlMappingNode? branch = null;
            switch (step.Kind)
            {
                case StepKinds.Source or StepKinds.Sink when step.Brick is null:
                    branch = LocalEndpoint(step, from, refs, errors, warnings);
                    if (branch is not null) joinable[step.Alias!] = step.Kind;
                    break;

                case StepKinds.Source:
                case StepKinds.Sink:
                    brick = bricks.Find(step.Brick!);
                    if (brick is null)
                    {
                        errors.Add($"'{step.Alias}': no brick '{step.Brick}' is on offer.");
                        break;
                    }
                    if (brick.Kind != step.Kind)
                    {
                        errors.Add($"'{step.Alias}': {brick.Key} is a {brick.Kind}, not a {step.Kind}.");
                        break;
                    }
                    if (step.Kind == StepKinds.Source)
                    {
                        if (from.Count > 0 || refs.Count > 0) warnings.Add($"'{step.Alias}' is a source: its inputs are ignored.");
                        branch = bricks.BranchOf(brick);
                    }
                    else
                    {
                        if (from.Count != 1) errors.Add($"'{step.Alias}' writes {brick.Key}: connect exactly one step to it.");
                        branch = new YamlMappingNode();
                        if (from.Count > 0) branch.Add(JobKeys.From, string.Join(',', from));
                        foreach (var (key, value) in bricks.BranchOf(brick).Children) branch.Add(key, value);
                    }
                    if (!brick.Online) warnings.Add($"'{step.Alias}': {brick.Node} is offline.");
                    break;

                case StepKinds.Transform:
                    if (from.Count != 1) errors.Add($"'{step.Alias}' transforms one input: connect exactly one step to it.");
                    if (step.Transformers is not { Count: > 0 }) warnings.Add($"'{step.Alias}' has no transformer yet: it passes its rows through.");
                    branch = new YamlMappingNode();
                    if (from.Count > 0) branch.Add(JobKeys.From, string.Join(',', from));
                    if (step.Transformers is { Count: > 0 }) branch.Add("transformers", TransformersYaml(step.Transformers));
                    joinable[step.Alias!] = StepKinds.Transform;
                    break;

                case StepKinds.Sql:
                    if (from.Count != 1) errors.Add($"'{step.Alias}': connect exactly one main input (from); join the others as ref.");
                    if (string.IsNullOrWhiteSpace(step.Query)) errors.Add($"'{step.Alias}' has no query.");
                    branch = new YamlMappingNode();
                    if (from.Count > 0) branch.Add(JobKeys.From, string.Join(',', from));
                    if (refs.Count > 0) branch.Add(JobKeys.Ref, new YamlSequenceNode(refs.Select(r => new YamlScalarNode(r))));
                    branch.Add(JobKeys.ProviderOptions, new YamlMappingNode { { "sql", new YamlMappingNode { { "query", JobYaml.Text(step.Query?.Trim() ?? "") } } } });
                    break;

                case StepKinds.Merge:
                    if (from.Count < 2) errors.Add($"'{step.Alias}' merges several inputs: connect at least two steps to it.");
                    branch = new YamlMappingNode();
                    if (from.Count > 0) branch.Add(JobKeys.From, string.Join(',', from));
                    branch.Add(JobKeys.ProviderOptions, new YamlMappingNode { { "merge", new YamlMappingNode() } });
                    break;

                case StepKinds.Branch:
                    branch = Body(step, errors);
                    break;

                default:
                    errors.Add($"'{step.Alias}': unknown step kind '{step.Kind}'.");
                    break;
            }

            if (branch is null) continue;
            var comment = string.IsNullOrWhiteSpace(step.Comment) ? null : step.Comment;
            branches.Add((step.Alias!, branch, comment));
            var dependsOn = JobYaml.Aliases(branch, JobKeys.From).Concat(JobYaml.Aliases(branch, JobKeys.Ref)).ToList();
            infos.Add(new StepInfo(step.Alias!, brick?.Node, brick?.Version, brick?.Title, dependsOn));
        }

        // Wiring: every input names a step, no cycle, and every step's rows end somewhere.
        var known = branches.Select(b => b.Alias).ToHashSet(StringComparer.Ordinal);
        var consumed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var info in infos)
        {
            foreach (var dep in info.DependsOn)
            {
                if (!known.Contains(dep)) errors.Add($"'{info.Alias}' reads '{dep}', which no step defines.");
                consumed.Add(dep);
            }
        }
        foreach (var (alias, branch, _) in branches)
        {
            if (!consumed.Contains(alias) && !JobYaml.Has(branch, JobKeys.Output))
                errors.Add($"'{alias}' leads nowhere: connect it to a sink, or remove it.");
        }
        // A job that uses a brick runs its other steps on a runner: each card that reaches the host is judged before the chains are
        // joined, so the warning and the mark name the card that does it.
        var reaches = RunnerReach.OfJob(branches.Select(b => (b.Alias, b.Branch)));
        if (reaches.Count > 0) warnings.Add(RunnerReach.Sentence(reaches));
        var refusalOf = reaches.GroupBy(r => r.Alias, StringComparer.Ordinal).ToDictionary(g => g.Key,
            g => $"Cannot run in a job that uses a brick: it {string.Join(" and ", g.Select(r => RunnerReach.What(r.Key)))}, and a runner of the coordinator reaches only the branches wired to it.",
            StringComparer.Ordinal);
        var branchOf = infos.ToDictionary(i => i.Alias, i => i.Alias, StringComparer.Ordinal);
        var ordered = Join(TopologicalOrder(branches, infos, errors), joinable, branchOf);
        infos = infos.Select(i => i with { Branch = branchOf[i.Alias], RunnerRefusal = refusalOf.GetValueOrDefault(i.Alias) }).ToList();
        JudgeParameters(ordered, errors);

        var text = new StringBuilder(JobYaml.FormatComments(model.Header));
        foreach (var (alias, branch, comment) in ordered)
        {
            var block = JobYaml.Serialize(new YamlMappingNode { { alias, branch } });
            if (!string.IsNullOrWhiteSpace(comment) && branch.Children.Count > 0)
            {
                var nl = block.IndexOf('\n');
                if (nl >= 0) block = block.Insert(nl + 1, JobYaml.FormatComments(comment, "  "));
            }
            text.Append(block);
        }
        return new DesignResult(model, text.ToString(), infos, errors.Distinct().ToList(), warnings);
    }

    /// <summary>
    /// Judges the parameters of the branches as composed, once joined (a declaration and the token that cites it can come from two
    /// cards that became one branch), by the one rule every reader of a job applies (<see cref="ParameterValues.Of"/>): its first
    /// refusal is an error of the composition. A declaration is written in a card's own YAML, so a branch that declares one opens
    /// as a <see cref="StepKinds.Branch"/> card, and no card holds parameters beside its YAML.
    /// </summary>
    private static void JudgeParameters(List<(string Alias, YamlMappingNode Branch, string? Comment)> ordered, List<string> errors)
    {
        if (ParameterValues.Of(ordered.Select(o => (o.Alias, o.Branch))).Refusal is { } refusal) errors.Add(refusal);
    }

    /// <summary>
    /// A job back into cards. A branch that is the reference to a brick becomes that brick; a branch that reads, writes
    /// or does both around its own work is taken apart into one card each, the last one before the
    /// sink keeping the alias its readers name, when each part is an endpoint
    /// <paramref name="endpoints"/> can place. Anything else stays one <see cref="StepKinds.Branch"/>
    /// card, with its YAML as written.
    /// </summary>
    public DesignResult Decompose(string yaml, JsonObject? layout = null)
    {
        var (header, branchComments) = JobYaml.ReadComments(yaml);
        YamlMappingNode job;
        try { job = JobYaml.Parse(yaml); }
        catch (Exception ex)
        {
            return new DesignResult(new DesignModel(header, []), yaml, [], [$"The job is not readable: {ShownFailure.Of(ex)}"], []);
        }

        var taken = JobYaml.Branches(job).Select(b => b.Alias).ToHashSet(StringComparer.Ordinal);
        string Fresh(string alias, string suffix)
        {
            var candidate = $"{alias}_{suffix}";
            for (var i = 2; !taken.Add(candidate); i++) candidate = $"{alias}_{suffix}{i}";
            return candidate;
        }

        var steps = new List<DesignStep>();
        foreach (var (alias, branch) in JobYaml.Branches(job))
        {
            var split = Split(alias, branch, Fresh).ToList();
            if (branchComments.TryGetValue(alias, out var comment))
                split = split.Select(s => s.Alias == alias ? s with { Comment = comment } : s).ToList();
            steps.AddRange(split);
        }

        var composed = Compose(new DesignModel(header, steps, layout));
        return composed;
    }

    private IEnumerable<DesignStep> Split(string alias, YamlMappingNode branch, Func<string, string, string> fresh)
    {
        var whole = bricks.Match(branch);
        if (whole is not null)
        {
            yield return whole.Kind == StepKinds.Source
                ? new DesignStep(alias, StepKinds.Source, whole.Key)
                : new DesignStep(alias, StepKinds.Sink, whole.Key, JobYaml.Aliases(branch, JobKeys.From));
            yield break;
        }

        // A reference nothing recognised (signed out, a brick the catalog lacks, the wrong direction, a branch that says more) is no
        // endpoint of a reader or a writer: it stays as written, so two such branches are never joined into one that says too much.
        if (new[] { JobKeys.Input, JobKeys.Output }.Any(key => JobYaml.Scalar(branch, key)?.StartsWith(BrickRef.Scheme, StringComparison.Ordinal) == true))
        {
            yield return RawStep(alias, branch);
            yield break;
        }

        var keys = branch.Children.Keys.OfType<YamlScalarNode>().Select(k => k.Value!).ToHashSet(StringComparer.Ordinal);
        var options = JobYaml.Mapping(branch, JobKeys.ProviderOptions);
        var components = options?.Children.Keys.OfType<YamlScalarNode>().Select(k => k.Value!).ToHashSet(StringComparer.Ordinal) ?? [];
        var owners = endpoints is not null && (keys.Contains(JobKeys.Input) || keys.Contains(JobKeys.Output))
            ? endpoints.Blocks(JobYaml.Scalar(branch, JobKeys.Input), JobYaml.Scalar(branch, JobKeys.Output), components.ToList())
            : null;
        var source = keys.Contains(JobKeys.Input) ? FindEndpoint(branch, StepKinds.Source, owners) : null;
        var sink = keys.Contains(JobKeys.Output) ? FindEndpoint(branch, StepKinds.Sink, owners) : null;
        var middle = keys.Contains(JobKeys.Input) && source is null || keys.Contains(JobKeys.Output) && sink is null
            ? NoCard(alias)
            : Middle(alias, branch, keys, components, source, sink);

        // A branch no card describes, or one whose only content is a plain tee, stays as written. A
        // branch that is nothing but one endpoint of its own is that endpoint's card.
        var alone = source is null != sink is null;
        if (middle is { Kind: "" } || middle is null && (source is null || sink is null) && !alone)
        {
            yield return RawStep(alias, branch);
            yield break;
        }

        // Readers of the branch get its rows after its own work: the alias stays with the last
        // card before the sink.
        var carriers = new List<DesignStep>();
        if (source is not null) carriers.Add(Card(source, middle is null ? alias : fresh(alias, "source"), null));
        if (middle is not null) carriers.Add(source is null ? middle : middle with { From = [carriers[0].Alias] });
        foreach (var card in carriers) yield return card;
        if (sink is not null)
            yield return carriers.Count == 0
                ? Card(sink, alias, JobYaml.Aliases(branch, JobKeys.From))
                : Card(sink, fresh(alias, "sink"), [carriers[^1].Alias]);
    }

    /// <summary>
    /// The branch's own endpoint on that side when <paramref name="owners"/> places every provider-options
    /// block it needs.
    /// </summary>
    private static Endpoint? FindEndpoint(YamlMappingNode branch, string kind, EndpointBlocks? owners)
    {
        var endpointKey = kind == StepKinds.Source ? JobKeys.Input : JobKeys.Output;
        if (owners is null) return null;

        var sideKeys = kind == StepKinds.Source ? BranchSides.Read : BranchSides.Write;
        var owned = kind == StepKinds.Source ? owners.Reader : owners.Writer;
        var local = new YamlMappingNode();
        var keys = new HashSet<string>(StringComparer.Ordinal) { endpointKey };
        var components = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (key, value) in branch.Children)
        {
            var name = ((YamlScalarNode)key).Value!;
            if (name == endpointKey || sideKeys.Contains(name))
            {
                local.Add(name, value);
                keys.Add(name);
            }
            else if (name == JobKeys.ProviderOptions && value is YamlMappingNode blocks)
            {
                var mine = blocks.Children.Where(kv => owned.Contains(((YamlScalarNode)kv.Key).Value!)).ToList();
                if (mine.Count == 0) continue;
                local.Add(JobKeys.ProviderOptions, new YamlMappingNode(mine));
                components.UnionWith(mine.Select(kv => ((YamlScalarNode)kv.Key).Value!));
            }
        }
        return new Endpoint(kind, JobYaml.CloneBranch(local), keys, components);
    }

    private static DesignStep Card(Endpoint endpoint, string alias, IReadOnlyList<string>? from) =>
        new(alias, endpoint.Kind, From: from, Yaml: BodyText(endpoint.Local));

    private static DesignStep NoCard(string alias) => new(alias, "");

    /// <summary>
    /// The card for what a branch does between its endpoints, or null when it does nothing there. A
    /// step whose <see cref="DesignStep.Kind"/> is empty means "no card fits": the branch stays raw.
    /// </summary>
    private static DesignStep? Middle(
        string alias, YamlMappingNode branch, HashSet<string> keys, HashSet<string> components, Endpoint? source, Endpoint? sink)
    {
        var rest = new HashSet<string>(components, StringComparer.Ordinal);
        if (source is not null) rest.ExceptWith(source.Components);
        if (sink is not null) rest.ExceptWith(sink.Components);
        var middleKeys = keys.Except([JobKeys.ProviderOptions]).ToHashSet(StringComparer.Ordinal);
        if (source is not null) middleKeys.ExceptWith(source.Keys);
        if (sink is not null) middleKeys.ExceptWith(sink.Keys);
        var from = JobYaml.Aliases(branch, JobKeys.From);

        if (source is not null && (middleKeys.Contains(JobKeys.From) || middleKeys.Contains(JobKeys.Ref))) return NoCard(alias);
        if (rest.Count == 0 && middleKeys.IsSubsetOf([JobKeys.From, "transformers"]))
        {
            if (!middleKeys.Contains("transformers"))
                return source is not null || sink is not null ? null : NoCard(alias);
            return new DesignStep(alias, StepKinds.Transform, From: from, Transformers: TransformersJson(branch["transformers"]) as JsonArray);
        }
        if (source is null && rest.SetEquals(["sql"]) && middleKeys.Contains(JobKeys.From) && middleKeys.IsSubsetOf([JobKeys.From, JobKeys.Ref])
            && JobYaml.Mapping(JobYaml.Mapping(branch, JobKeys.ProviderOptions)!, "sql") is { } sql
            && sql.Children.Count == 1 && JobYaml.Scalar(sql, "query") is { } query)
            return new DesignStep(alias, StepKinds.Sql, From: from, Ref: JobYaml.Aliases(branch, JobKeys.Ref), Query: query);
        if (source is null && rest.SetEquals(["merge"]) && middleKeys.SetEquals([JobKeys.From]))
            return new DesignStep(alias, StepKinds.Merge, From: from);
        return NoCard(alias);
    }

    /// <summary>
    /// A source or sink card that carries its own endpoint: a source's YAML is its whole branch, a
    /// sink's gets its one input as <c>from</c>.
    /// </summary>
    private static YamlMappingNode? LocalEndpoint(
        DesignStep step, IReadOnlyList<string> from, IReadOnlyList<string> refs, List<string> errors, List<string> warnings)
    {
        if (string.IsNullOrWhiteSpace(step.Yaml))
        {
            errors.Add($"'{step.Alias}' is a {step.Kind} with neither a brick nor an endpoint of its own.");
            return null;
        }
        var local = Body(step, errors);
        if (local is null) return null;

        var (endpointKey, other) = step.Kind == StepKinds.Source ? (JobKeys.Input, JobKeys.Output) : (JobKeys.Output, JobKeys.Input);
        if (!JobYaml.Has(local, endpointKey)) errors.Add($"'{step.Alias}' is a {step.Kind}: its YAML names no {endpointKey}.");
        var stray = new[] { JobKeys.From, JobKeys.Ref, "transformers", other }.Where(k => JobYaml.Has(local, k)).ToList();
        if (stray.Count > 0) errors.Add($"'{step.Alias}' is a {step.Kind}: {string.Join(", ", stray)} belong to other steps.");

        if (step.Kind == StepKinds.Source)
        {
            if (from.Count > 0 || refs.Count > 0) warnings.Add($"'{step.Alias}' is a source: its inputs are ignored.");
            return local;
        }
        if (from.Count != 1) errors.Add($"'{step.Alias}' writes {JobYaml.Scalar(local, JobKeys.Output)}: connect exactly one step to it.");
        var branch = new YamlMappingNode();
        if (from.Count > 0) branch.Add(JobKeys.From, string.Join(',', from));
        foreach (var (key, value) in local.Children) branch.Add(key, value);
        return branch;
    }

    /// <summary>
    /// Joins each chain the cards drew from one branch back into that branch: a source of its own
    /// into the transform or sink that alone reads it, then a transform into the sink of its own that
    /// alone reads it. The joined branch keeps the alias of the transform, or the source's when there
    /// is none, as <see cref="Decompose"/> gave it. A brick never joins: its branch is what its node
    /// runs.
    /// </summary>
    private static List<(string Alias, YamlMappingNode Branch, string? Comment)> Join(
        List<(string Alias, YamlMappingNode Branch, string? Comment)> ordered, Dictionary<string, string> joinable, Dictionary<string, string> branchOf)
    {
        var list = ordered.ToList();
        var kinds = new Dictionary<string, string>(joinable, StringComparer.Ordinal);

        bool JoinPass(string upstreamKind)
        {
            for (var i = 0; i < list.Count; i++)
            {
                var (up, upBranch, upComment) = list[i];
                if (kinds.GetValueOrDefault(up) != upstreamKind || JobYaml.Has(upBranch, JobKeys.Output)) continue;

                var readers = list.Where(b => JobYaml.Aliases(b.Branch, JobKeys.From).Concat(JobYaml.Aliases(b.Branch, JobKeys.Ref)).Contains(up)).ToList();
                if (readers.Count != 1) continue;
                var (down, downBranch, downComment) = readers[0];
                var downKind = kinds.GetValueOrDefault(down);
                var accepts = downKind == StepKinds.Sink || upstreamKind == StepKinds.Source && downKind == StepKinds.Transform;
                if (!accepts || JobYaml.Has(downBranch, JobKeys.Input) || JobYaml.Has(downBranch, JobKeys.Ref)
                    || !JobYaml.Aliases(downBranch, JobKeys.From).SequenceEqual([up])) continue;
                if (downKind == StepKinds.Sink && list.Any(b => JobYaml.Aliases(b.Branch, JobKeys.From).Concat(JobYaml.Aliases(b.Branch, JobKeys.Ref)).Contains(down))) continue;

                var joined = JoinBranches(upBranch, downBranch);
                if (joined is null) continue;
                var alias = downKind == StepKinds.Transform ? down : up;
                var j = list.FindIndex(b => b.Alias == down);
                list[i] = (alias, joined, CombineComments(upComment, downComment));
                list.RemoveAt(j);
                foreach (var card in branchOf.Where(kv => kv.Value == up || kv.Value == down).Select(kv => kv.Key).ToList())
                    branchOf[card] = alias;
                kinds.Remove(up);
                kinds.Remove(down);
                kinds[alias] = downKind == StepKinds.Transform ? StepKinds.Transform : "";
                return true;
            }
            return false;
        }

        while (JoinPass(StepKinds.Source)) { }
        while (JoinPass(StepKinds.Transform)) { }
        return list;
    }

    private static string? CombineComments(string? first, string? second) =>
        (string.IsNullOrWhiteSpace(first), string.IsNullOrWhiteSpace(second)) switch
        {
            (false, false) => $"{first}\n{second}",
            (false, true) => first,
            (true, false) => second,
            (true, true) => null,
        };

    /// <summary>
    /// The upstream branch's keys, then the downstream's without its <c>from</c>, their
    /// provider-options blocks in one mapping. Null when a key or a block appears on both sides.
    /// </summary>
    private static YamlMappingNode? JoinBranches(YamlMappingNode up, YamlMappingNode down)
    {
        var upOptions = JobYaml.Mapping(up, JobKeys.ProviderOptions);
        var downOptions = JobYaml.Mapping(down, JobKeys.ProviderOptions);
        var joined = new YamlMappingNode();
        foreach (var (key, value) in up.Children)
        {
            if (key is YamlScalarNode { Value: JobKeys.ProviderOptions } && downOptions is not null)
            {
                if (upOptions!.Children.Keys.Any(downOptions.Children.ContainsKey)) return null;
                joined.Add(key, new YamlMappingNode(upOptions.Children.Concat(downOptions.Children)));
            }
            else joined.Add(key, value);
        }
        foreach (var (key, value) in down.Children)
        {
            if (key is YamlScalarNode { Value: JobKeys.From }) continue;
            if (key is YamlScalarNode { Value: JobKeys.ProviderOptions } && upOptions is not null) continue;
            if (joined.Children.ContainsKey(key)) return null;
            joined.Add(key, value);
        }
        return JobYaml.CloneBranch(joined);
    }

    private static YamlMappingNode? Body(DesignStep step, List<string> errors)
    {
        try
        {
            var parsed = JobYaml.Parse($"b:\n{Indent(step.Yaml ?? "")}");
            return (YamlMappingNode)parsed["b"];
        }
        catch (Exception ex)
        {
            errors.Add($"'{step.Alias}': its YAML is not a branch ({ShownFailure.Of(ex)}).");
            return null;
        }
    }

    private static string BodyText(YamlMappingNode branch)
    {
        var text = JobYaml.Serialize(new YamlMappingNode { { "b", JobYaml.CloneBranch(branch) } });
        return string.Join('\n', text.Split('\n').Skip(1).Select(l => l.StartsWith("  ") ? l[2..] : l)).TrimEnd() + "\n";
    }

    private static DesignStep RawStep(string alias, YamlMappingNode branch) =>
        new(alias, StepKinds.Branch, From: JobYaml.Aliases(branch, JobKeys.From), Ref: JobYaml.Aliases(branch, JobKeys.Ref), Yaml: BodyText(branch));

    private static List<(string Alias, YamlMappingNode Branch, string? Comment)> TopologicalOrder(
        List<(string Alias, YamlMappingNode Branch, string? Comment)> branches, List<StepInfo> infos, List<string> errors)
    {
        var deps = infos.ToDictionary(i => i.Alias, i => i.DependsOn, StringComparer.Ordinal);
        var byAlias = branches.ToDictionary(b => b.Alias, b => (b.Branch, b.Comment), StringComparer.Ordinal);
        var ordered = new List<(string, YamlMappingNode, string?)>();
        var state = new Dictionary<string, int>(StringComparer.Ordinal);
        void Visit(string alias)
        {
            if (state.TryGetValue(alias, out var s))
            {
                if (s == 1) errors.Add($"'{alias}' reads its own output through a cycle.");
                return;
            }
            state[alias] = 1;
            foreach (var dep in deps.GetValueOrDefault(alias) ?? []) if (byAlias.ContainsKey(dep)) Visit(dep);
            state[alias] = 2;
            var entry = byAlias[alias];
            ordered.Add((alias, entry.Branch, entry.Comment));
        }
        foreach (var (alias, _, _) in branches) Visit(alias);
        return ordered;
    }

    /// <summary>The leading <c>#</c> header comments of a job, read verbatim without parsing.</summary>
    public static string? ReadHeader(string yaml) => JobYaml.ReadComments(yaml, headerOnly: true).Header;

    private static string Indent(string text) =>
        string.Join('\n', text.Replace("\r\n", "\n").Split('\n').Select(l => "  " + l));

    // A Transform card's transformers cross the page's edge as JSON, the page's own structure, and these two are their only
    // conversion. A scalar is its text both ways, as dtpipe reads a transformer's settings: a JSON null is the empty text,
    // which dtpipe reads the same, and the text ~ comes back as ~, never as a null. A multi-line string becomes a literal
    // block, so a script stays readable.
    private static YamlNode TransformersYaml(JsonNode? node) => node switch
    {
        JsonObject o => new YamlMappingNode(o.Select(kv => new KeyValuePair<YamlNode, YamlNode>(new YamlScalarNode(kv.Key), TransformersYaml(kv.Value)))),
        JsonArray a => new YamlSequenceNode(a.Select(TransformersYaml)),
        JsonValue v when v.GetValueKind() == JsonValueKind.String => JobYaml.Text(v.GetValue<string>()),
        JsonValue v => new YamlScalarNode(v.ToJsonString()),
        _ => JobYaml.Text(""),
    };

    private static JsonNode? TransformersJson(YamlNode node) => node switch
    {
        YamlMappingNode m => new JsonObject(m.Children.Select(kv => new KeyValuePair<string, JsonNode?>(((YamlScalarNode)kv.Key).Value!, TransformersJson(kv.Value)))),
        YamlSequenceNode s => new JsonArray(s.Children.Select(TransformersJson).ToArray()),
        YamlScalarNode s => JsonValue.Create(s.Value ?? ""),
        _ => null,
    };

    [GeneratedRegex("^[A-Za-z][A-Za-z0-9_-]*$")]
    private static partial Regex AliasPattern();
}
