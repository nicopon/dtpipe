using System.Text.RegularExpressions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Pipelines.Dag;
using YamlDotNet.Serialization;
using YamlDotNet.Serialization.NamingConventions;
using YamlDotNet.Core;

namespace DtPipe.Configuration;

/// <summary>
/// Parses YAML job files into JobDefinition.
/// Supports ${{ENV_VAR}} and ${{keyring://alias}} interpolation.
/// </summary>
public static partial class JobFileParser
{
    // Regex to match ${{ENV_VAR}} or ${{keyring://alias}} patterns (double braces to avoid collision with {COLUMN})
    [GeneratedRegex(@"\$\{\{([^}]+)\}\}", RegexOptions.Compiled)]
    private static partial Regex EnvVarPattern();

    /// <summary>
    /// Parses a YAML job file into a dictionary of JobDefinitions (DAG).
    /// Single-job files are automatically wrapped in a dictionary with key "main".
    /// </summary>
    /// <param name="filePath">Path to the YAML file or a memory:// job URL.</param>
    /// <param name="secretsManager">Optional secrets manager to resolve keyring:// references.</param>
    /// <param name="interpolate">
    /// False loads the job as written, leaving every <c>${{…}}</c> token in place. A caller that is
    /// going to WRITE the job back out passes false; one that is going to RUN it does not, and a
    /// token nothing resolves is then refused by its name.
    /// </param>
    /// <param name="state">The state file a command line gives beside the job, as <see cref="ParseContent"/> takes it.</param>
    /// <returns>Dictionary of JobDefinitions keyed by branch alias.</returns>
    public static Dictionary<string, DtPipe.Core.Models.JobDefinition> Parse(string filePath, DtPipe.Cli.Security.ISecretsManager? secretsManager = null, bool interpolate = true, string? state = null)
    {
        string content;

        if (filePath.StartsWith("memory://", StringComparison.OrdinalIgnoreCase))
        {
            var name = filePath.Substring("memory://".Length).Trim();
            var tempPath = Path.Combine(Path.GetTempPath(), "dtpipe-job-" + name + ".yaml");
            try
            {
                if (!File.Exists(tempPath))
                {
                    throw new FileNotFoundException($"Memory job file not found at: {tempPath}");
                }
                content = AuthoredText.Read(tempPath);
            }
            catch (Exception ex)
            {
                throw new FileNotFoundException($"Failed to read memory job '{name}': {ex.Message}", ex);
            }
        }
        else
        {
            if (!File.Exists(filePath))
            {
                throw new FileNotFoundException($"Job file not found: {filePath}");
            }
            content = AuthoredText.Read(filePath);
        }

        return ParseContent(content, secretsManager, interpolate, state);
    }

    /// <summary>
    /// Parses a YAML job content string into a dictionary of JobDefinitions (DAG).
    /// </summary>
    /// <param name="state">
    /// The state file a command line gives beside the job (<c>--state</c>), which every branch keeps in place of its own. It is set
    /// here, before a cursor is judged, so that a token reading the file is judged against the branch it is given to.
    /// </param>
    public static Dictionary<string, DtPipe.Core.Models.JobDefinition> ParseContent(string content, DtPipe.Cli.Security.ISecretsManager? secretsManager = null, bool interpolate = true, string? state = null)
    {
        // YamlDotNet wraps the real cause — the property it could not match — in a YamlException
        // whose own Message is the useless "Exception during deserialization". The unwrap belongs
        // here, on the one method both entry points reach: posted on the file path alone, it left
        // 'dry-run' and 'get-dag-topology' answering an unknown key with the bare property name
        // while 'validate-yaml-job' named the key, its line and the legal key list — the same YAML,
        // the same server, two answers.
        try
        {
            YamlDuplicateKeyGuard.Check(content);
            // Read before anything is deserialized: a declaration is judged as written, and each token is held to a parameter its
            // own branch declares, so the union of the branches resolves every token as its own branch would.
            var branches = Branches(content);
            foreach (var (alias, branch) in branches)
                if (DtPipe.Cli.Pipeline.RetiredOptions.KeyRefusal(alias, branch) is { } retired) throw new InvalidOperationException(retired);
            var declared = ReadParameters(branches);
            var run = interpolate ? RunParameters(declared) : default;
            using var parameters = interpolate ? DtPipe.Cli.Expressions.ParameterScope.Arm(run.Union, run.Values) : null;
            var keys = interpolate ? CursorKeys(content, state, branches, declared, run) : null;
            // Each scalar is resolved with its place in the text noted, so a cursor token is known by the branches that carry it.
            using var cursors = interpolate ? DtPipe.Cli.Incremental.CursorInterpolator.Record(keys) : null;
            var jobs = Deserialize(content, secretsManager, interpolate, cursors is null ? null : at => cursors.At = at);
            WithState(jobs, state);
            if (interpolate)
            {
                // Each branch carries the values of the parameters the branches linked to it declare, those that key its cursor apart:
                // a branch that keeps a cursor writes them in its entry. A token read its state file while the job was read; it is
                // judged against the branch that keeps the file now that each branch carries its values, before anything reads or writes.
                var links = Links(jobs, Carried(branches, cursors!.Cited));
                foreach (var alias in jobs.Keys.ToList())
                {
                    var (key, basis) = ParametersOf(Linked([alias], links), declared, run.Values);
                    jobs[alias] = jobs[alias] with { CursorKey = key, ResolvedParameters = basis };
                }
                DtPipe.Cli.Incremental.CursorInterpolator.Judge(jobs, cursors.Kept);
            }

            // Reported here because this is the last place that still holds the job as written: the
            // cursor:// token is replaced during deserialization, so afterwards there is no way to
            // tell a job that filters from one that only tracks.
            foreach (var advisory in DtPipe.Cli.Incremental.CursorAdvisory.Advise(jobs, content))
                Console.Error.WriteLine($"[dtpipe] Warning: {advisory}");

            return jobs;
        }
        catch (YamlException ex)
        {
            throw new InvalidOperationException(DtPipe.Cli.Mcp.ToolError.Describe(ex, content), ex);
        }
    }

    /// <summary>
    /// The key of the entry each state file a cursor token cites is read under, by the file's path, when a parameter of the job is
    /// declared <c>cursor: per-value</c>; null when none is, and every token reads the entry of the empty key. The key is known only
    /// once the branches are linked, and the tokens are resolved while the job is deserialized, so the job is read once beforehand
    /// with its tokens reading nothing and noting nothing (<see cref="DtPipe.Cli.Incremental.CursorInterpolator.Probe"/>), and without
    /// the keyring, which opening can ask the person: every other value resolves as it will, so that reading gives the files, the
    /// states and the links of the run. Should a value it leaves unresolved change them, a token that read another key than the branch
    /// keeping its file takes is refused by name (<see cref="DtPipe.Cli.Incremental.CursorInterpolator.Judge"/>). A file a branch keeps
    /// takes the key of that branch, as <see cref="ParametersOf"/> gives it; a file no branch keeps, the key of the branches whose
    /// tokens cite it.
    /// </summary>
    private static Dictionary<string, IReadOnlyDictionary<string, string>>? CursorKeys(
        string content, string? state,
        IReadOnlyList<(string Alias, YamlDotNet.RepresentationModel.YamlMappingNode Branch)> branches,
        IReadOnlyList<(string Owner, IReadOnlyList<DtPipe.Jobs.ParameterDeclaration> Declarations)> declared,
        (IReadOnlyDictionary<string, DtPipe.Jobs.ParameterDeclaration> Union, IReadOnlyDictionary<string, string> Values) run)
    {
        if (!run.Union.Values.Any(d => d.Cursor == DtPipe.Jobs.ParameterValues.CursorPerValue)) return null;
        Dictionary<string, DtPipe.Core.Models.JobDefinition> probed;
        IReadOnlyList<(long At, string Path)> tokens;
        using (var probe = DtPipe.Cli.Incremental.CursorInterpolator.Probe())
        {
            probed = Deserializer(secretsManager: null, interpolate: true, at => probe.At = at)
                .Deserialize<Dictionary<string, DtPipe.Core.Models.JobDefinition>>(content) ?? [];
            tokens = probe.Cited;
        }
        WithState(probed, state);
        var cited = Carried(branches, tokens).ToList();
        var links = Links(probed, cited);
        var keys = new Dictionary<string, IReadOnlyDictionary<string, string>>(StringComparer.Ordinal);
        foreach (var path in cited.Select(c => c.Path).Distinct(StringComparer.Ordinal))
        {
            var keepers = probed.Where(j => DtPipe.Cli.Incremental.CursorInterpolator.SameFile(j.Value.State, path)).Select(j => j.Key).ToList();
            var seeds = keepers.Count > 0 ? keepers : cited.Where(c => c.Path == path).Select(c => c.Owner).ToList();
            keys[path] = ParametersOf(Linked(seeds, links), declared, run.Values).Key;
        }
        return keys;
    }

    /// <summary>Sets the state file a command line gives beside the job on every branch, in place of its own.</summary>
    private static void WithState(Dictionary<string, DtPipe.Core.Models.JobDefinition> jobs, string? state)
    {
        if (string.IsNullOrEmpty(state)) return;
        foreach (var alias in jobs.Keys.ToList())
            jobs[alias] = jobs[alias] with { State = state };
    }

    private static IDeserializer Deserializer(DtPipe.Cli.Security.ISecretsManager? secretsManager, bool interpolate, Action<long>? at) =>
        // A key this loader does not know is refused, not dropped. Three defects of one shape have
        // been found this way — 'columns:' on a project transformer, an 'options:' block that built
        // nothing, and 'providers:' for 'provider-options:' — each silently discarded, each leaving
        // a job that validated and did not do what it said. The parser reports the line, which
        // ToolError then quotes back to the caller.
        new DeserializerBuilder()
            .WithNamingConvention(HyphenatedNamingConvention.Instance)
            .WithNodeDeserializer(new InterpolatingNodeDeserializer(secretsManager, interpolate, at), s => s.OnTop())
            .WithAttributeOverride(typeof(DtPipe.Core.Models.JobDefinition), nameof(DtPipe.Core.Models.JobDefinition.ResolvedParameters), new YamlIgnoreAttribute())
            .WithAttributeOverride(typeof(DtPipe.Core.Models.JobDefinition), nameof(DtPipe.Core.Models.JobDefinition.CursorKey), new YamlIgnoreAttribute())
            .Build();

    private static Dictionary<string, DtPipe.Core.Models.JobDefinition> Deserialize(
        string content, DtPipe.Cli.Security.ISecretsManager? secretsManager, bool interpolate, Action<long>? at = null)
    {
        var deserializer = Deserializer(secretsManager, interpolate, at);

        // 1. Deserialize as a dictionary (DAG)
        var branches = deserializer.Deserialize<Dictionary<string, DtPipe.Core.Models.JobDefinition>>(content);
        if (branches == null || branches.Count == 0)
        {
            throw new InvalidOperationException("The job file is empty or invalid. A job file must define at least one named branch (DAG format).");
        }

        // Successfully loaded as a DAG. Now handle transformers for each branch.
        var rootMap = deserializer.Deserialize<Dictionary<string, object>>(content);
        foreach (var alias in branches.Keys)
        {
            if (rootMap != null && rootMap.TryGetValue(alias, out var branchObj) && branchObj is System.Collections.IDictionary branchData)
            {
                if (branchData.Contains("transformers") && branchData["transformers"] is System.Collections.IEnumerable transList)
                {
                    var yamlTransformers = transList.Cast<object>()
                        .Select(t => t as System.Collections.IDictionary)
                        .Where(t => t != null)
                        .Cast<System.Collections.IDictionary>()
                        .ToList();
                    branches[alias] = branches[alias] with { Transformers = ParseTransformers(yamlTransformers) };
                }
            }
        }
        return branches;
    }

    /// <summary>
    /// The branches of the text as written. A text that is no mapping of branches has none: the deserializer says what is wrong
    /// with it.
    /// </summary>
    private static IReadOnlyList<(string Alias, YamlDotNet.RepresentationModel.YamlMappingNode Branch)> Branches(string content)
    {
        var stream = new YamlDotNet.RepresentationModel.YamlStream();
        using (var reader = new StringReader(content)) stream.Load(reader);
        if (stream.Documents.Count == 0 || stream.Documents[0].RootNode is not YamlDotNet.RepresentationModel.YamlMappingNode root) return [];
        return root.Children
            .Where(entry => entry.Key is YamlDotNet.RepresentationModel.YamlScalarNode { Value: not null } && entry.Value is YamlDotNet.RepresentationModel.YamlMappingNode)
            .Select(entry => (((YamlDotNet.RepresentationModel.YamlScalarNode)entry.Key).Value!, (YamlDotNet.RepresentationModel.YamlMappingNode)entry.Value))
            .ToList();
    }

    /// <summary>
    /// The file each cursor token of a branch cites. A token is noted at the place of the text it was resolved at
    /// (<paramref name="cited"/>), and every branch whose value holds that place carries it: a value an alias (<c>*name</c>) repeats
    /// is resolved once, at its anchor, and is held by each branch that names it.
    /// </summary>
    private static IEnumerable<(string Owner, string Path)> Carried(
        IReadOnlyList<(string Alias, YamlDotNet.RepresentationModel.YamlMappingNode Branch)> branches, IReadOnlyList<(long At, string Path)> cited)
    {
        foreach (var (alias, branch) in branches)
        {
            var places = branch.AllNodes.OfType<YamlDotNet.RepresentationModel.YamlScalarNode>().Select(scalar => scalar.Start.Index).ToHashSet();
            foreach (var (at, path) in cited)
                if (places.Contains(at))
                    yield return (alias, path);
        }
    }

    /// <summary>
    /// The parameters each branch of the text declares, by <see cref="DtPipe.Jobs.ParameterValues.Declared"/>; the first branch it
    /// refuses is refused by its name. It reads the text as written, since the deserializer interpolates every scalar: a
    /// <c>${{…}}</c> inside a declaration, and every <c>${{param://…}}</c> token, are judged before any resolver sees them.
    /// </summary>
    private static IReadOnlyList<(string Owner, IReadOnlyList<DtPipe.Jobs.ParameterDeclaration> Declarations)> ReadParameters(
        IReadOnlyList<(string Alias, YamlDotNet.RepresentationModel.YamlMappingNode Branch)> branches)
    {
        var (declared, refusal) = DtPipe.Jobs.ParameterValues.Declared(branches);
        return refusal is null ? declared : throw new InvalidOperationException(refusal);
    }

    /// <summary>
    /// The parameters of a job loaded to run: the union of its branches' declarations and the value each takes in the run, which
    /// <see cref="DtPipe.Cli.Expressions.ParameterScope"/> arms while the job is read. Refused before the job reads, writes or
    /// creates anything: two branches that declare a name differently, then what <see cref="DtPipe.Jobs.ParameterValues.ResolveAll"/>
    /// refuses of the values the run is given (a name no branch declares, a value missing with no default or refused by its type).
    /// The values are noted for the run's output (<see cref="DtPipe.Cli.Expressions.RunInputs"/>), a default marked as such.
    /// </summary>
    private static (IReadOnlyDictionary<string, DtPipe.Jobs.ParameterDeclaration> Union, IReadOnlyDictionary<string, string> Values) RunParameters(
        IReadOnlyList<(string Owner, IReadOnlyList<DtPipe.Jobs.ParameterDeclaration> Declarations)> declared)
    {
        var (union, conflict) = DtPipe.Jobs.ParameterValues.Union(declared);
        if (conflict is not null) throw new InvalidOperationException(conflict);
        var (values, refusal) = DtPipe.Jobs.ParameterValues.ResolveAll(union, DtPipe.Cli.Expressions.ParameterOverride.Values, "the job");
        if (refusal is not null)
            throw new InvalidOperationException(
                $"The job cannot run: {refusal} A run gives its values with --params name=VALUE, or {DtPipe.Jobs.ParameterValues.Variable}.");
        var given = DtPipe.Cli.Expressions.ParameterOverride.Values;
        if (values.Count > 0)
            DtPipe.Cli.Expressions.RunInputs.Note("Parameters: " + string.Join(", ", values.OrderBy(p => p.Key, StringComparer.Ordinal)
                .Select(p => given.ContainsKey(p.Key) ? $"{p.Key}={p.Value}" : $"{p.Key}={p.Value} (default)")));
        return (union, values);
    }

    /// <summary>
    /// The branches each branch of <paramref name="jobs"/> is linked to: through <c>from</c> and <c>ref</c>, and through a
    /// <c>${{cursor://…}}</c> that cites the state file another keeps, each link either way. They are read off the job's keys and off
    /// the tokens the loader resolved (<see cref="Carried"/>), never off a query.
    /// </summary>
    private static Dictionary<string, HashSet<string>> Links(
        IReadOnlyDictionary<string, DtPipe.Core.Models.JobDefinition> jobs, IEnumerable<(string Owner, string Path)> cited)
    {
        var links = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
        void Link(string one, string other)
        {
            foreach (var (a, b) in new[] { (one, other), (other, one) })
            {
                if (!links.TryGetValue(a, out var linked)) links[a] = linked = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                linked.Add(b);
            }
        }

        foreach (var (alias, job) in jobs)
        {
            var branch = BranchDefinition.FromJob(alias, job);
            foreach (var read in branch.StreamingAliases.Concat(branch.RefAliases))
                Link(alias, read);
        }
        foreach (var (owner, path) in cited)
            foreach (var keeper in jobs.Where(j => DtPipe.Cli.Incremental.CursorInterpolator.SameFile(j.Value.State, path)))
                Link(owner, keeper.Key);
        return links;
    }

    /// <summary>The branches linked to <paramref name="seeds"/> (<see cref="Links"/>), themselves included, transitively.</summary>
    private static HashSet<string> Linked(IEnumerable<string> seeds, IReadOnlyDictionary<string, HashSet<string>> links)
    {
        var linked = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var pending = new Stack<string>(seeds);
        while (pending.TryPop(out var current))
            if (linked.Add(current) && links.TryGetValue(current, out var next))
                foreach (var other in next) pending.Push(other);
        return linked;
    }

    /// <summary>
    /// The values of the parameters the branches of <paramref name="group"/> declare, as the state file of one of them keeps them
    /// beside a cursor, as the coordinator keeps those of a cursor's sink and source: a branch linked either way can select the rows
    /// a kept value skips. Those declared <c>cursor: per-value</c> are the key of the cursor's entry, by name; those declared with no
    /// marker its basis, which a run that gives other values is refused; those declared <c>shared</c> are neither.
    /// </summary>
    private static (IReadOnlyDictionary<string, string> Key, IReadOnlyDictionary<string, string> Basis) ParametersOf(
        IReadOnlySet<string> group,
        IReadOnlyList<(string Owner, IReadOnlyList<DtPipe.Jobs.ParameterDeclaration> Declarations)> declared,
        IReadOnlyDictionary<string, string> values)
    {
        var declarations = declared.Where(d => group.Contains(d.Owner)).SelectMany(d => d.Declarations).ToList();
        IReadOnlyDictionary<string, string> Of(Func<DtPipe.Jobs.ParameterDeclaration, bool> marked)
        {
            var names = declarations.Where(marked).Select(d => d.Name).ToHashSet(StringComparer.Ordinal);
            return values.Where(p => names.Contains(p.Key)).OrderBy(p => p.Key, StringComparer.Ordinal).ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        }
        return (Of(d => d.Cursor == DtPipe.Jobs.ParameterValues.CursorPerValue), Of(d => d.Cursor is null));
    }

    /// <summary>
    /// Interpolates ${{VAR}} patterns through <see cref="DtPipe.Cli.Expressions.CompositeStringContentResolver.Standard"/>,
    /// the chain CLI connection strings go through.
    /// </summary>
    internal static string InterpolateVariables(string content, DtPipe.Cli.Security.ISecretsManager? secretsManager) =>
        DtPipe.Cli.Expressions.CompositeStringContentResolver.Standard(secretsManager)
            .ResolveAsync(content).GetAwaiter().GetResult() ?? content;

    private static List<TransformerConfig>? ParseTransformers(List<System.Collections.IDictionary>? transformers)
    {
        if (transformers is null || transformers.Count == 0)
            return null;

        var result = new List<TransformerConfig>();

        foreach (var dict in transformers)
        {
            if (dict.Contains("type"))
            {
                var typeObj = dict["type"];
                var config = new TransformerConfig { Type = typeObj?.ToString() ?? string.Empty };

                if (dict.Contains("mappings") && dict["mappings"] is System.Collections.IDictionary mDict)
                    config = config with { Mappings = ParseStringDictionary(mDict) };

                if (dict.Contains("options") && dict["options"] is System.Collections.IDictionary oDict)
                    config = config with { Options = ParseStringDictionary(oDict) };

                result.Add(config);
            }
            else
            {
                Console.Error.WriteLine("Warning: Skipping transformer without 'type' property. The legacy 'shortcut' format is no longer supported.");
            }
        }

        return result;
    }

    private static Dictionary<string, string>? ParseStringDictionary(System.Collections.IDictionary? dict)
    {
        if (dict is null) return null;

        var result = new Dictionary<string, string>();
        foreach (System.Collections.DictionaryEntry kvp in dict)
        {
            if (kvp.Key != null)
                result[kvp.Key.ToString()!] = kvp.Value?.ToString() ?? string.Empty;
        }
        return result;
    }

    /// <summary>
    /// Resolves <c>${{…}}</c> in every scalar as it is read.
    /// </summary>
    /// <remarks>
    /// It stays registered when <c>_interpolate</c> is false, and returns the scalar verbatim. It is
    /// also what forces every scalar to a string: dropping it would hand <c>object</c>-typed values
    /// — a provider-options block — to YamlDotNet's own inference, so the way to load a job as
    /// written is to keep this seam and neutralise it, not to remove it.
    /// </remarks>
    private sealed class InterpolatingNodeDeserializer : YamlDotNet.Serialization.INodeDeserializer
    {
        private readonly DtPipe.Cli.Security.ISecretsManager? _secretsManager;
        private readonly bool _interpolate;
        private readonly Action<long>? _at;

        /// <param name="at">Told where each scalar it resolves stands in the text, before the scalar is resolved.</param>
        public InterpolatingNodeDeserializer(DtPipe.Cli.Security.ISecretsManager? secretsManager, bool interpolate, Action<long>? at)
        {
            _secretsManager = secretsManager;
            _interpolate = interpolate;
            _at = at;
        }

        private string Interpolate(YamlDotNet.Core.Events.Scalar scalar)
        {
            if (!_interpolate) return scalar.Value;
            _at?.Invoke(scalar.Start.Index);
            return InterpolateVariables(scalar.Value, _secretsManager);
        }

        public bool Deserialize(YamlDotNet.Core.IParser parser, Type expectedType, Func<YamlDotNet.Core.IParser, Type, object?> nestedObjectDeserializer, out object? value, YamlDotNet.Serialization.ObjectDeserializer rootDeserializer)
        {
            if (expectedType == typeof(string) && parser.TryConsume<YamlDotNet.Core.Events.Scalar>(out var scalar))
            {
                value = Interpolate(scalar);
                return true;
            }

            // For objects typed as object (like elements in Dictionary<string, object>), YamlDotNet's ObjectNodeDeserializer
            // normally reads scalars as strings. We want to intercept those too, but ONLY if the next event is a scalar.
            if (expectedType == typeof(object) && parser.TryConsume<YamlDotNet.Core.Events.Scalar>(out var objScalar))
            {
                value = Interpolate(objScalar);
                return true;
            }

            value = null;
            return false;
        }
    }
}
