using System.Security.Cryptography;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Cli.Coordinator;

/// <summary>A card that is a coordinator's brick, by the branch of the composed job that runs it (<see cref="StepInfo.Branch"/>).</summary>
public sealed record SampledBrick(string Branch, string Key);

/// <summary>
/// The parameters a brick of the catalog declares on its node (<see cref="BrickSampling.DeclaredBy"/>), keyed by <c>node/brick</c>:
/// a branch that references a brick declares none of its own, so the job's union adds these to those of its text branches.
/// </summary>
public sealed record BrickParameters(string Key, IReadOnlyList<ParameterDeclaration> Declarations);

/// <summary>
/// A job sampled on this machine although some of its branches are a node's bricks: each source
/// brick's branch becomes <c>input: arrow:-</c>, bound to the rows its node sends; each sink brick's
/// becomes <c>output: arrow:-</c>, bound to a throwaway file, so its target is never reached. The
/// bindings go through the run's own <c>--bind-input</c>/<c>--bind-output</c>. The judgment and the binding every host of the
/// link shares: a host passes its link, the values it chose and where its files go, never a loop of its own.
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
    /// The job a sample or a run gives the engine on this machine, each brick bound, judged over <paramref name="link"/> (read once
    /// for the whole judgment), or the refusal that says why it cannot run here: a source brick while nobody is signed in, a branch
    /// that uses the brick scheme as no reference does, a reference left unbound. The engine has no <c>brick:</c>, and what is left of
    /// it fails there before the branch can give a reason. <paramref name="gesture"/> is the verb the refusal says.
    /// </summary>
    public static BrickSampling RunnableHere(string yaml, IReadOnlyList<SampledBrick>? bricks, string gesture, CoordinatorLink? link)
    {
        var sampling = Of(yaml, bricks, link?.Catalog);
        if (sampling.Sources.Count > 0 && link?.Status().State != CoordinatorLink.SignedIn)
            throw new CoordinatorRefusal(RefusalKind.Conflict, $"This job reads a node's brick: sign in to the coordinator to {gesture} it.");
        RefuseMisusedReferences(sampling.Yaml);
        RefuseReferences(sampling.Yaml, SignedInCatalog(link));
        return sampling;
    }

    /// <summary>The catalog <paramref name="link"/> read last while a person is signed in to it, or null.</summary>
    public static BrickCatalogView? SignedInCatalog(CoordinatorLink? link) =>
        link is not null && link.Status().State == CoordinatorLink.SignedIn ? link.Catalog : null;

    /// <summary>
    /// Refuses a job in which a branch uses the brick scheme as no reference does (<see cref="BrickRef.Misuse"/>): one that
    /// reads a brick and says more, a malformed reference. No card binds such a branch, here or on a node.
    /// </summary>
    public static void RefuseMisusedReferences(string yaml)
    {
        List<string> misuses;
        try { misuses = JobYaml.Branches(JobYaml.Parse(yaml)).Select(b => BrickRef.Misuse(b.Alias, b.Branch)).OfType<string>().ToList(); }
        catch (Exception ex) when (ex is FormatException or YamlDotNet.Core.YamlException) { return; }
        if (misuses.Count > 0) throw new CoordinatorRefusal(RefusalKind.Conflict, string.Join(" ", misuses));
    }

    /// <summary>
    /// Refuses a job in which a branch still references a brick: the engine has no <c>brick:</c>, so what a sample or a run
    /// does not bind to a throwaway file or a node's rows must not reach it. A job that is not readable is the engine's to report.
    /// With <paramref name="signedIn"/>, the catalog read last while a person is signed in: a reference it does not hold is
    /// named as no node's brick, not as a sign-in to make. Without it, the refusal asks for a sign-in.
    /// </summary>
    public static void RefuseReferences(string yaml, BrickCatalogView? signedIn = null)
    {
        IReadOnlyDictionary<string, BrickReference> left;
        try { left = BrickRef.In(JobYaml.Parse(yaml)); }
        catch (Exception ex) when (ex is FormatException or YamlDotNet.Core.YamlException) { return; }
        if (left.Count == 0) return;
        var unknown = signedIn is null ? new List<BrickReference>() : left.Values.Where(r => signedIn.Bricks.All(b => b.Key != r.Key)).ToList();
        if (unknown.Count > 0)
            throw new CoordinatorRefusal(RefusalKind.Conflict, "No node offers the brick a branch references: "
                + string.Join(", ", unknown.Select(r => $"'{r.Alias}' ({r.Key})"))
                + ". Choose a brick the coordinator lists, or write the branch's own endpoint.");
        throw new CoordinatorRefusal(RefusalKind.Conflict, "A branch references a brick, which only its node reads: "
            + string.Join(", ", left.Values.Select(r => $"'{r.Alias}' ({r.Key})"))
            + ". Sign in to the coordinator to sample it.");
    }

    /// <summary>A location a binding can carry: its pairs are separated by commas.</summary>
    public static string Bindable(string path) => path.Contains(',')
        ? throw new CoordinatorRefusal(RefusalKind.Invalid, "The path of a sample file holds a comma, which a binding cannot carry: work from a folder whose path holds none.")
        : path;

    /// <summary>
    /// A new throwaway file in <paramref name="directory"/>, which the caller made and confined, created readable by its owner only
    /// and holding <paramref name="bytes"/>; with none, only its path, for a run to write. The caller deletes it.
    /// </summary>
    public static string NewSampleFile(string directory, byte[]? bytes)
    {
        var path = Path.Combine(directory, Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16)) + ".arrows");
        if (bytes is null) return path;
        var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
        if (!OperatingSystem.IsWindows()) options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        using var stream = new FileStream(path, options);
        stream.Write(bytes);
        return path;
    }

    /// <summary>
    /// Runs the job this sampling left, each source brick bound to the rows its node sends through <paramref name="link"/> (read
    /// with the values <paramref name="valuesOf"/> gives it) and each sink brick to a throwaway file, so its target is never
    /// reached. <paramref name="sampleFile"/> writes a file (none: an empty one for a sink), and every file is deleted once
    /// <paramref name="run"/> ends. <paramref name="rewrite"/> gives the job to run from the one the bricks left: the debug run's
    /// cut. <paramref name="run"/> takes the job and its <c>--bind-input</c>/<c>--bind-output</c> values.
    /// </summary>
    public async Task<string> RunBoundAsync(
        CoordinatorLink? link, int rows, Func<CatalogBrick, IReadOnlyDictionary<string, string>?> valuesOf, Func<byte[]?, string> sampleFile,
        Func<string, (string Yaml, IReadOnlySet<string> Dropped, IReadOnlySet<string> Unread)>? rewrite,
        Func<string, (string? Input, string? Output), Task<string>> run, CancellationToken ct)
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
                var reading = link ?? throw new CoordinatorRefusal(RefusalKind.Conflict, $"'{alias}' reads a node's brick, and no coordinator is connected.");
                try { arrow = await reading.SampleAsync(brick.Node, brick.Id, Math.Min(rows, CoordinatorApi.MaxSampleRows), ct, chosen); }
                catch (CoordinatorLinkException ex) { throw new CoordinatorRefusal(RefusalKind.Unreachable, $"'{alias}': {ex.Message}"); }
                files.Add(sampleFile(arrow));
                inputs.Add((alias, Bindable(files[^1])));
            }
            var outputs = new List<(string Alias, string Path)>();
            foreach (var alias in Sinks)
            {
                files.Add(sampleFile(null));
                outputs.Add((alias, Bindable(files[^1])));
            }
            // The job to run, and the bindings of the branches it still has.
            var (yamlToRun, dropped, unread) = rewrite?.Invoke(Yaml) ?? (Yaml, new HashSet<string>(), new HashSet<string>());
            // A branch read back from a checkpoint reads nothing: no input to bind.
            string? Join(List<(string Alias, string Path)> pairs, IReadOnlySet<string> skipped) =>
                pairs.Where(p => !dropped.Contains(p.Alias) && !skipped.Contains(p.Alias)).Select(p => $"{p.Alias}={p.Path}").ToList() is { Count: > 0 } kept ? string.Join(',', kept) : null;
            return await run(yamlToRun, (Join(inputs, unread), Join(outputs, new HashSet<string>())));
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
                ?? throw new CoordinatorRefusal(RefusalKind.Conflict, $"'{alias}' is the brick {key}, which no catalog read from the coordinator holds: sign in to it.");
            if (!root.Children.TryGetValue(new YamlScalarNode(alias), out var node) || node is not YamlMappingNode branch)
                throw new CoordinatorRefusal(RefusalKind.Invalid, $"The job has no branch '{alias}'.");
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
