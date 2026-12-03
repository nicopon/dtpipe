using System.Text.RegularExpressions;
using DtPipe.Core.Pipelines;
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
    /// going to WRITE the job back out passes false; one that is going to RUN it does not.
    /// </param>
    /// <returns>Dictionary of JobDefinitions keyed by branch alias.</returns>
    public static Dictionary<string, DtPipe.Core.Models.JobDefinition> Parse(string filePath, DtPipe.Cli.Security.ISecretsManager? secretsManager = null, bool interpolate = true)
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
                content = File.ReadAllText(tempPath);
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
            content = File.ReadAllText(filePath);
        }

        return ParseContent(content, secretsManager, interpolate);
    }

    /// <summary>
    /// Parses a YAML job content string into a dictionary of JobDefinitions (DAG).
    /// </summary>
    public static Dictionary<string, DtPipe.Core.Models.JobDefinition> ParseContent(string content, DtPipe.Cli.Security.ISecretsManager? secretsManager = null, bool interpolate = true)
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
            // Read before anything is deserialized: a declaration is judged as written, and the scalars of a branch are
            // resolved against the declarations of that branch alone.
            var declared = ReadParameters(content);
            if (interpolate) JudgeRunParameters(declared);
            var jobs = Deserialize(content, secretsManager, interpolate, declared);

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

    private static Dictionary<string, DtPipe.Core.Models.JobDefinition> Deserialize(
        string content, DtPipe.Cli.Security.ISecretsManager? secretsManager, bool interpolate, IReadOnlyList<BranchParameters> declared)
    {
        // A key this loader does not know is refused, not dropped. Three defects of one shape have
        // been found this way — 'columns:' on a project transformer, an 'options:' block that built
        // nothing, and 'providers:' for 'provider-options:' — each silently discarded, each leaving
        // a job that validated and did not do what it said. The parser reports the line, which
        // ToolError then quotes back to the caller.
        var deserializer = new DeserializerBuilder()
            .WithNamingConvention(HyphenatedNamingConvention.Instance)
            .WithNodeDeserializer(new InterpolatingNodeDeserializer(secretsManager, interpolate, declared), s => s.OnTop())
            .Build();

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

    /// <summary>A branch of the text as written: its alias, where its node stands in the text, and the parameters it declares.</summary>
    private sealed record BranchParameters(string Alias, long Start, long End, IReadOnlyList<DtPipe.Jobs.ParameterDeclaration> Declarations);

    /// <summary>
    /// The parameters of every branch, each read by <see cref="DtPipe.Jobs.ParameterValues.Read"/>; the first branch it refuses is
    /// refused by its name. It reads the text as written, since the deserializer interpolates every scalar: a <c>${{…}}</c> inside a
    /// declaration, and every <c>${{param://…}}</c> token, are judged before any resolver sees them.
    /// </summary>
    private static List<BranchParameters> ReadParameters(string content)
    {
        var branches = new List<BranchParameters>();
        var stream = new YamlDotNet.RepresentationModel.YamlStream();
        using (var reader = new StringReader(content)) stream.Load(reader);
        if (stream.Documents.Count == 0 || stream.Documents[0].RootNode is not YamlDotNet.RepresentationModel.YamlMappingNode root) return branches;
        // A branch ends where the next top-level key starts: the end mark of a node is not the end of its text.
        var entries = root.Children.ToList();
        for (var i = 0; i < entries.Count; i++)
        {
            if (entries[i].Key is not YamlDotNet.RepresentationModel.YamlScalarNode { Value: { } alias }
                || entries[i].Value is not YamlDotNet.RepresentationModel.YamlMappingNode branch) continue;
            var (declarations, refusal) = DtPipe.Jobs.ParameterValues.Read(alias, branch);
            if (refusal is not null) throw new InvalidOperationException(refusal);
            var end = i + 1 < entries.Count ? entries[i + 1].Key.Start.Index : long.MaxValue;
            branches.Add(new BranchParameters(alias, branch.Start.Index, end, declarations));
        }
        return branches;
    }

    /// <summary>
    /// What a job loaded to run is refused for, before it reads, writes or creates anything: two branches that declare a name
    /// differently, a value given for a name no branch declares, and a parameter whose value is missing (no default, none given)
    /// or refused by its type.
    /// </summary>
    private static void JudgeRunParameters(IReadOnlyList<BranchParameters> branches)
    {
        var (union, conflict) = DtPipe.Jobs.ParameterValues.Union(branches.Select(b => (b.Alias, b.Declarations)));
        if (conflict is not null) throw new InvalidOperationException(conflict);
        if (DtPipe.Cli.Expressions.ParameterOverride.Names.FirstOrDefault(n => !union.ContainsKey(n)) is { } unknown)
            throw new InvalidOperationException(
                $"A value is given for '{unknown}', which no branch of the job declares: "
                + (union.Count == 0 ? "the job declares no parameter (a branch declares them under parameters:)." : $"it declares {string.Join(", ", union.Keys)}."));
        foreach (var declaration in union.Values)
        {
            if (DtPipe.Jobs.ParameterValues.Resolve(declaration, DtPipe.Cli.Expressions.ParameterOverride.Get(declaration.Name)).Refusal is { } refusal)
                throw new InvalidOperationException($"The job cannot run: {DtPipe.Cli.Expressions.ParameterInterpolator.Explained(declaration.Name, refusal)}");
        }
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
        private readonly IReadOnlyList<BranchParameters> _branches;

        public InterpolatingNodeDeserializer(DtPipe.Cli.Security.ISecretsManager? secretsManager, bool interpolate, IReadOnlyList<BranchParameters> branches)
        {
            _secretsManager = secretsManager;
            _interpolate = interpolate;
            _branches = branches;
        }

        /// <summary>
        /// A scalar resolved with the declarations of the branch it stands in armed, found by its position in the text; a scalar
        /// outside every branch has none.
        /// </summary>
        private string Interpolated(YamlDotNet.Core.Events.Scalar scalar)
        {
            if (!_interpolate) return scalar.Value;
            var at = scalar.Start.Index;
            var branch = _branches.FirstOrDefault(b => b.Start <= at && at < b.End);
            using var armed = DtPipe.Cli.Expressions.ParameterScope.Arm(branch is null ? null : new DtPipe.Cli.Expressions.ParameterScope.Branch(branch.Alias, branch.Declarations));
            return InterpolateVariables(scalar.Value, _secretsManager);
        }

        public bool Deserialize(YamlDotNet.Core.IParser parser, Type expectedType, Func<YamlDotNet.Core.IParser, Type, object?> nestedObjectDeserializer, out object? value, YamlDotNet.Serialization.ObjectDeserializer rootDeserializer)
        {
            if (expectedType == typeof(string) && parser.TryConsume<YamlDotNet.Core.Events.Scalar>(out var scalar))
            {
                value = Interpolated(scalar);
                return true;
            }

            // For objects typed as object (like elements in Dictionary<string, object>), YamlDotNet's ObjectNodeDeserializer
            // normally reads scalars as strings. We want to intercept those too, but ONLY if the next event is a scalar.
            if (expectedType == typeof(object) && parser.TryConsume<YamlDotNet.Core.Events.Scalar>(out var objScalar))
            {
                value = Interpolated(objScalar);
                return true;
            }

            value = null;
            return false;
        }
    }
}
