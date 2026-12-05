using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Cli.Studio;

/// <summary>A card that is a coordinator's brick, by the branch of the composed job that runs it (<see cref="StepInfo.Branch"/>).</summary>
public sealed record SampledBrick(string Branch, string Key);

/// <summary>
/// A job sampled on this machine although some of its branches are a node's bricks: each source
/// brick's branch becomes <c>input: arrow:-</c>, bound to the rows its node sends; each sink brick's
/// becomes <c>output: arrow:-</c>, bound to a throwaway file, so its target is never reached. The
/// bindings go through the run's own <c>--bind-input</c>/<c>--bind-output</c>.
/// </summary>
public sealed record BrickSampling(
    string Yaml, IReadOnlyList<(string Alias, CatalogBrick Brick)> Sources, IReadOnlyList<string> Sinks, IReadOnlyList<BrickParameters>? Declared = null)
{
    public const string ArrowLink = "arrow:-";

    /// <summary>
    /// Whether a job's branches reference a brick, or use the scheme as no reference does: a job a host binds before the
    /// engine sees it, which no engine reads as written. A text that is not YAML is none: the tool's own check reports it.
    /// </summary>
    public static bool UsesBricks(string? yaml)
    {
        if (string.IsNullOrWhiteSpace(yaml)) return false;
        try { return JobYaml.Branches(JobYaml.Parse(yaml)).Any(b => BrickRef.Of(b.Alias, b.Branch) is not null || BrickRef.Misuse(b.Alias, b.Branch) is not null); }
        catch (Exception ex) when (ex is FormatException or YamlDotNet.Core.YamlException) { return false; }
    }

    /// <summary>The bricks a job references, each by the branch that holds it, as the page names them to a sample.</summary>
    public static List<SampledBrick> BricksOf(string yaml) =>
        [.. BrickRef.In(JobYaml.Parse(yaml)).Values.Select(r => new SampledBrick(r.Alias, r.Key))];

    /// <summary>
    /// Runs the job this sampling left, each source brick bound to the rows its node sends through <paramref name="link"/> (read
    /// with the values <paramref name="valuesOf"/> gives it) and each sink brick to a throwaway file, so its target is never
    /// reached. <paramref name="sampleFile"/> writes a file (none: an empty one for a sink), and every file is deleted once
    /// <paramref name="run"/> ends. <paramref name="rewrite"/> gives the job to run from the one the bricks left: the debug run's
    /// cut. The one binding of a sample, whichever host asks it.
    /// </summary>
    public async Task<string> RunBoundAsync(
        CoordinatorLink? link, int rows, Func<CatalogBrick, IReadOnlyDictionary<string, string>?> valuesOf, Func<byte[]?, string> sampleFile,
        Func<string, (string Yaml, IReadOnlySet<string> Dropped, IReadOnlySet<string> Unread)>? rewrite,
        Func<string, StudioBindings, Task<string>> run, CancellationToken ct)
    {
        var files = new List<string>();
        try
        {
            var inputs = new List<(string Alias, string Path)>();
            foreach (var (alias, brick) in Sources)
            {
                byte[] arrow;
                // The brick's node reads it with the values chosen for the job and judges them.
                var chosen = valuesOf(brick);
                try { arrow = await (link ?? throw new StudioRefusal(409, StudioHttp.NoCoordinator)).SampleAsync(brick.Node, brick.Id, Math.Min(rows, CoordinatorApi.MaxSampleRows), ct, chosen); }
                catch (CoordinatorLinkException ex) { throw new StudioRefusal(502, $"'{alias}': {ex.Message}"); }
                files.Add(sampleFile(arrow));
                inputs.Add((alias, StudioDesignContext.Bindable(files[^1])));
            }
            var outputs = new List<(string Alias, string Path)>();
            foreach (var alias in Sinks)
            {
                files.Add(sampleFile(null));
                outputs.Add((alias, StudioDesignContext.Bindable(files[^1])));
            }
            // The job to run, and the bindings of the branches it still has.
            var (yamlToRun, dropped, unread) = rewrite?.Invoke(Yaml) ?? (Yaml, new HashSet<string>(), new HashSet<string>());
            // A branch read back from a checkpoint reads nothing: no input to bind.
            string? Join(List<(string Alias, string Path)> pairs, IReadOnlySet<string> skipped) =>
                pairs.Where(p => !dropped.Contains(p.Alias) && !skipped.Contains(p.Alias)).Select(p => $"{p.Alias}={p.Path}").ToList() is { Count: > 0 } kept ? string.Join(',', kept) : null;
            return await run(yamlToRun, new StudioBindings(Join(inputs, unread), Join(outputs, new HashSet<string>())));
        }
        finally
        {
            foreach (var file in files) File.Delete(file);
        }
    }

    /// <summary>
    /// What the catalog says of the parameters of the bricks <paramref name="bricks"/> name, one entry per brick that declares any:
    /// the declarations its node announced, which the branch that references it does not repeat. A brick the catalog does not hold,
    /// or whose node is offline, adds nothing, and no parameter is invented for it.
    /// </summary>
    public static IReadOnlyList<BrickParameters> DeclaredBy(IEnumerable<SampledBrick>? bricks, BrickCatalogView? catalog) =>
        (bricks ?? []).Select(b => b.Key).Distinct(StringComparer.Ordinal)
            .Select(key => catalog?.Bricks.FirstOrDefault(b => b.Key == key))
            .Where(b => b is { Online: true, Parameters.Count: > 0 })
            .Select(b => new BrickParameters(b!.Key, b.Parameters!)).ToList();

    /// <summary>
    /// The job with each brick's branch replaced, or the job as it is with none. A brick the catalog does
    /// not hold, or a branch the job does not have, is refused by name.
    /// </summary>
    public static BrickSampling Of(string yaml, IReadOnlyList<SampledBrick>? bricks, BrickCatalogView? catalog)
    {
        if (bricks is not { Count: > 0 }) return new BrickSampling(yaml, [], [], []);
        var root = JobYaml.Parse(yaml);
        var sources = new List<(string, CatalogBrick)>();
        var sinks = new List<string>();
        foreach (var (alias, key) in bricks)
        {
            var brick = catalog?.Bricks.FirstOrDefault(b => b.Key == key)
                ?? throw new StudioRefusal(409, $"'{alias}' is the brick {key}, which no catalog read from the coordinator holds: sign in to it.");
            if (!root.Children.TryGetValue(new YamlScalarNode(alias), out var node) || node is not YamlMappingNode branch)
                throw new StudioRefusal(400, $"The job has no branch '{alias}'.");
            if (brick.Kind == StepKinds.Sink)
            {
                var sink = new YamlMappingNode();
                if (JobYaml.Scalar(branch, JobKeys.From) is { } from) sink.Add(JobKeys.From, from);
                sink.Add(JobKeys.Output, ArrowLink);
                root.Children[new YamlScalarNode(alias)] = sink;
                sinks.Add(alias);
            }
            else
            {
                root.Children[new YamlScalarNode(alias)] = new YamlMappingNode { { JobKeys.Input, ArrowLink } };
                sources.Add((alias, brick));
            }
        }
        return new BrickSampling(JobYaml.Serialize(root), sources, sinks, DeclaredBy(bricks, catalog));
    }
}
