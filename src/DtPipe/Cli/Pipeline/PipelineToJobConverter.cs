using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using DtPipe.Configuration;
using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Pipelines.Dag;

namespace DtPipe.Cli.Pipeline;

public static class PipelineToJobConverter
{
    public static (Dictionary<string, JobDefinition> Jobs, JobDagDefinition Dag, Dictionary<string, CliJobContext> Contexts) Convert(
        ParsedPipeline parsed,
        IEnumerable<IStreamTransformerFactory>? streamTransformerFactories = null,
        DtPipe.Cli.Security.ISecretsManager? secretsManager = null,
        IEnumerable<IStreamReaderFactory>? readerFactories = null,
        IEnumerable<IDataWriterFactory>? writerFactories = null,
        IEnumerable<IDataTransformerFactory>? dataTransformerFactories = null,
        FlagRegistry? lineFlags = null,
        bool interpolate = true)
    {
        // --job mode: load from YAML file and apply CLI overrides
        if (!string.IsNullOrEmpty(parsed.Globals.JobFile))
            return ConvertFromJobFile(parsed, streamTransformerFactories, secretsManager, interpolate);

        var jobs = new Dictionary<string, JobDefinition>(StringComparer.OrdinalIgnoreCase);
        var contexts = new Dictionary<string, CliJobContext>(StringComparer.OrdinalIgnoreCase);
        var branches = new List<BranchDefinition>();

        // Pass 1: Collect explicit aliases to avoid collisions
        var explicitAliases = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var b in parsed.Branches)
        {
            if (!string.IsNullOrEmpty(b.Alias))
                explicitAliases.Add(b.Alias);
        }

        var processorFactories = streamTransformerFactories?.ToList();

        int branchCounter = 1;
        foreach (var branchSpec in parsed.Branches)
        {
            var alias = branchSpec.Alias;
            if (string.IsNullOrEmpty(alias))
            {
                if (parsed.Branches.Count == 1)
                {
                    alias = "main";
                }
                else
                {
                    while (explicitAliases.Contains($"stream{branchCounter}"))
                        branchCounter++;
                    alias = $"stream{branchCounter}";
                    branchCounter++;
                }
            }

            var job = MapToJobDefinition(parsed.Globals, branchSpec);

            // The job carries its transformers and provider options too, so that --export-job writes a file
            // that --job runs as the command line did.
            var processor = processorFactories?.FirstOrDefault(f => f.IsApplicable(branchSpec.RawArgs));
            job = job with
            {
                Transformers = BuildTransformerConfigs(branchSpec.PipelineArgs, dataTransformerFactories),
                ProviderOptions = BuildProviderOptions(
                    ForFactoryLookup(job.Input, secretsManager), ForFactoryLookup(job.Output, secretsManager),
                    branchSpec.ReaderArgs, branchSpec.WriterArgs,
                    readerFactories, writerFactories,
                    processor, branchSpec.RawArgs, lineFlags)
            };

            // A processor reads its own branch's raw tokens — DuckDBSqlTransformerFactory pulls
            // --duck-init straight out of them, after -o, and executes it — so on such a branch the
            // writer's option set does not decide what binds. The reader's half of the exemption is
            // covered from elsewhere: PipelineValidator refuses a processor branch that declares an
            // input at all, and does it in terms the flag stage cannot reach.
            if (processor == null)
                RejectFlagsThatBindToNothing(
                    ForFactoryLookup(job.Input, secretsManager), branchSpec.ReaderArgs, readerFactories,
                    ForFactoryLookup(job.Output, secretsManager), branchSpec.WriterArgs, writerFactories);

            jobs[alias] = job;
            contexts[alias] = new CliJobContext(branchSpec.ReaderArgs, branchSpec.PipelineArgs, branchSpec.WriterArgs, branchSpec.RawArgs);
            // The processor comes from the raw tokens here: --sql and --merge are CLI spellings,
            // and the job's provider options that the YAML paths match on are built further down.
            branches.Add(BranchDefinition.FromJob(
                alias, job, arguments: branchSpec.RawArgs, processorName: processor?.ComponentName));
        }

        // Reported here for the same reason JobFileParser reports it: this is the last place that
        // still holds the pipeline as the author wrote it. The --job path returned above with its
        // own advisory, so a job file carrying CLI overrides is never told twice.
        foreach (var advisory in DtPipe.Cli.Incremental.CursorAdvisory.AdviseCommandLine(
                     jobs, parsed.Branches.SelectMany(b => b.RawArgs)))
            Console.Error.WriteLine($"[dtpipe] Warning: {advisory}");

        // A line declares no parameter, so a cursor its tokens read is judged against no values, before the run reads or writes:
        // the tokens resolve only when a component opens. An export runs nothing and reads no cursor.
        if (interpolate && string.IsNullOrEmpty(parsed.Globals.ExportJobFile))
            DtPipe.Cli.Incremental.CursorInterpolator.Judge(
                jobs, DtPipe.Cli.Incremental.CursorInterpolator.KeptFor(parsed.Branches.SelectMany(b => b.RawArgs)));

        var dag = new JobDagDefinition { Branches = branches };
        return (jobs, dag, contexts);
    }

    private static (Dictionary<string, JobDefinition> Jobs, JobDagDefinition Dag, Dictionary<string, CliJobContext> Contexts) ConvertFromJobFile(
        ParsedPipeline parsed,
        IEnumerable<IStreamTransformerFactory>? streamTransformerFactories,
        DtPipe.Cli.Security.ISecretsManager? secretsManager,
        bool interpolate)
    {
        // --export-job writes the job as written, so it reads it as written: a ${{…}} keeps a value out of a
        // file, and resolving it here would write that value into one bound for a repository.
        var globals = parsed.Globals;
        // The loader sets --state on every branch itself: it judges a cursor its tokens read against
        // the branch that keeps the file, before anything reads or writes.
        var jobs = JobFileParser.Parse(
            globals.JobFile!,
            secretsManager,
            interpolate: interpolate && string.IsNullOrEmpty(globals.ExportJobFile),
            state: OnTheLine(globals, "--state"));

        // Apply the other engine controls of the line to every loaded job. The lexer lets a flag of a branch
        // through beside --job only if EngineOverrideFlags.All lists it, so a control read here is listed
        // there: a value is applied only when it is above zero or not empty.
        var limit = Number<int>(OnTheLine(globals, "--limit"));
        var batchSize = Number<int>(OnTheLine(globals, "--batch-size"));
        var maxBatchBytes = Number<long>(OnTheLine(globals, "--max-batch-bytes"));
        var samplingRate = Number<double>(OnTheLine(globals, "--sampling-rate"));
        var samplingSeed = Number<int>(OnTheLine(globals, "--sampling-seed"));
        string? Text(string flag, string? written) => OnTheLine(globals, flag) is { Length: > 0 } given ? given : written;

        foreach (var (alias, job) in jobs.ToList())
            jobs[alias] = job with
            {
                DryRunCount = globals.DryRunCount > 0 ? globals.DryRunCount : job.DryRunCount,
                Limit = limit > 0 ? limit.Value : job.Limit,
                BatchSize = batchSize > 0 ? batchSize.Value : job.BatchSize,
                MaxBatchBytes = maxBatchBytes > 0 ? maxBatchBytes.Value : job.MaxBatchBytes,
                SamplingRate = samplingRate > 0 ? samplingRate.Value : job.SamplingRate,
                SamplingSeed = samplingSeed ?? job.SamplingSeed,
                MetricsPath = Text("--metrics-path", job.MetricsPath),
                Prefix = Text("--prefix", job.Prefix),
                Cursor = Text("--cursor", job.Cursor),
                Session = string.IsNullOrEmpty(globals.Session) ? job.Session : globals.Session,
            };

        var branches = jobs
            .Select(kv => BranchDefinition.FromJob(kv.Key, kv.Value, streamTransformerFactories))
            .ToList();

        return (jobs, new JobDagDefinition { Branches = branches }, new Dictionary<string, CliJobContext>(StringComparer.OrdinalIgnoreCase));
    }

    private static JobDefinition MapToJobDefinition(GlobalOptions globals, BranchSpec branch)
    {
        var job = new JobDefinition
        {
            Input = branch.Input,
            Output = branch.Output,

            // Global, but carried on every branch: each one resolves its own store, and they
            // must all land in the same session.
            Session = globals.Session,

            // Empty means "this branch has no upstream", which is the absence of the key, not an
            // empty string: string.Join over no aliases wrote "from: ''" on every source branch.
            From = branch.From.Count > 0 ? string.Join(",", branch.From) : null,
            Ref = branch.Ref.ToArray(),

            Transformers = null,
            ProviderOptions = null
        };
        return DeriveEngineSettings(globals, branch.Flags).ApplyTo(job);
    }

    /// <summary>The engine controls of a branch: its own flag, else the last one given on the line.</summary>
    private static BranchEngineSettings DeriveEngineSettings(GlobalOptions globals, IReadOnlyDictionary<string, List<string>> branchFlags)
    {
        string? Own(string flag) => branchFlags.GetValueOrDefault(flag)?.LastOrDefault();
        string? Text(string flag) => Own(flag) ?? OnTheLine(globals, flag);
        T? Value<T>(string flag) where T : struct, IParsable<T> => Number<T>(Own(flag)) ?? Number<T>(OnTheLine(globals, flag));

        return new BranchEngineSettings(
            Limit: Value<int>("--limit") ?? 0,
            BatchSize: Value<int>("--batch-size") ?? PipelineOptions.DefaultBatchSize,
            MaxBatchBytes: Value<long>("--max-batch-bytes") ?? 0,
            SamplingRate: Value<double>("--sampling-rate") ?? 1.0,
            SamplingSeed: Value<int>("--sampling-seed"),
            DryRunCount: globals.DryRunCount,
            NoStats: globals.NoStats,
            MetricsPath: Text("--metrics-path"),
            Prefix: Text("--prefix"),
            Cursor: Text("--cursor"),
            State: Text("--state"),
            Checkpoint: Text("--checkpoint"),
            FromCheckpoint: Text("--from-checkpoint"),
            ContractSave: Text("--contract-save"),
            FromContract: Text("--from-contract"))
        {
            // The branch's own flags alone: a schema describes one source, so none is a default for the others.
            SchemaLoad = Own("--" + DtPipe.Contracts.DeclaredSchema.Key),
            SchemaLoadMode = Own("--" + DtPipe.Contracts.DeclaredSchema.ModeKey),
        };
    }

    /// <summary>The value the line gave <paramref name="flag"/> last, on whichever branch.</summary>
    private static string? OnTheLine(GlobalOptions globals, string flag) => globals.AllFlags.GetValueOrDefault(flag)?.ToString();

    private static T? Number<T>(string? text) where T : struct, IParsable<T>
        => T.TryParse(text, CultureInfo.InvariantCulture, out var value) ? value : null;

    // ── What an exported job carries beside its engine controls ─────────────

    /// <summary>
    /// Rebuilds the YAML transformer configs from a branch's pipeline args using the same
    /// grouping rule as live execution (consecutive flags of one factory = one step).
    /// Returns null when no transformer args are present or no factories were supplied.
    /// </summary>
    private static List<TransformerConfig>? BuildTransformerConfigs(
        string[] pipelineArgs,
        IEnumerable<IDataTransformerFactory>? dataTransformerFactories)
    {
        if (dataTransformerFactories == null || pipelineArgs is not { Length: > 0 })
            return null;

        var builder = new DtPipe.Cli.Infrastructure.TransformerPipelineBuilder(dataTransformerFactories);
        var configs = new List<TransformerConfig>();
        foreach (var (factory, pairs) in builder.CollectGroups(pipelineArgs))
        {
            var instance = Activator.CreateInstance(factory.OptionsType)!;
            OptionBinder.BindPairs(instance, pairs);
            var config = OptionObjectExporter.ExportTransformerConfig(factory.ComponentName, instance);
            if (config != null)
                configs.Add(config);
        }
        return configs.Count > 0 ? configs : null;
    }

    /// <summary>
    /// Rebuilds provider-options entries from stage-scoped reader/writer args, mirroring
    /// the YAML conventions: plain component key for the reader,
    /// <c>&lt;component&gt;-writer</c> for the writer. Only values that differ from the
    /// options defaults are emitted. A detected stream processor contributes its own
    /// payload under its component name (e.g. <c>sql</c>, <c>merge</c>).
    /// The two connection strings serve only to identify the components; they are never
    /// emitted, so passing a resolved form of an indirection leaks nothing into the job file.
    /// </summary>
    private static Dictionary<string, Dictionary<string, object?>>? BuildProviderOptions(
        string? inputForLookup, string? outputForLookup,
        string[] readerArgs, string[] writerArgs,
        IEnumerable<IStreamReaderFactory>? readerFactories,
        IEnumerable<IDataWriterFactory>? writerFactories,
        IStreamTransformerFactory? processor = null,
        string[]? branchRawArgs = null,
        FlagRegistry? lineFlags = null)
    {
        if (readerFactories == null && writerFactories == null && processor == null)
            return null;

        var result = new Dictionary<string, Dictionary<string, object?>>(StringComparer.OrdinalIgnoreCase);

        // When a reader and a writer share the same component name (csv, jsonl…), the plain
        // key would be consumed by BOTH at load time — suffix both entries explicitly.
        var readerFactory = ResolveFactory(inputForLookup, readerFactories);
        var readerKey = readerFactory?.ComponentName;
        if (readerFactory != null && writerFactories?.Any(w => w.ComponentName.Equals(readerFactory.ComponentName, StringComparison.OrdinalIgnoreCase)) == true)
            readerKey += "-reader";

        if (readerFactory != null) Add(readerKey!, readerFactory, inputForLookup, readerArgs);
        if (ResolveFactory(outputForLookup, writerFactories) is { } writerFactory)
            Add(writerFactory.ComponentName + "-writer", writerFactory, outputForLookup, writerArgs);

        if (processor != null && branchRawArgs != null)
        {
            var payload = processor.ExportToProviderOptions(branchRawArgs);
            if (payload != null)
                result[processor.ComponentName] = payload;
        }

        return result.Count > 0 ? result : null;

        void Add(string key, IDataFactory component, string? endpoint, string[] args)
        {
            if (args.Length == 0) return;
            var options = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
            foreach (var type in component.OptionTypesFor(endpoint))
                foreach (var (name, value) in BindToOptionDictionary(type, args, component.ComponentName, lineFlags) ?? [])
                    options[name] = value;
            if (options.Count > 0) result[key] = options;
        }
    }

    /// <summary>
    /// Refuses a stage flag the branch's component does not carry: dropped in silence, <c>--query</c> on a
    /// <c>csv:</c> source would copy the whole file, and <c>--strategy Append</c> on a <c>.parquet</c> target
    /// would replace it.
    /// </summary>
    /// <remarks>
    /// The flag registry is global — every database reader contributes <c>--query</c>, every database writer
    /// <c>--strategy</c> — so the token is legal whatever the branch reads or writes, and only its component says
    /// whether it applies. Core and engine flags are never candidates: they belong to no component, so they are
    /// absent from the catalogue built here.
    /// </remarks>
    private static void RejectFlagsThatBindToNothing(
        string? inputForLookup, string[] readerArgs, IEnumerable<IStreamReaderFactory>? readerFactories,
        string? outputForLookup, string[] writerArgs, IEnumerable<IDataWriterFactory>? writerFactories)
    {
        var reader = ResolveFactory(inputForLookup, readerFactories);
        var writer = ResolveFactory(outputForLookup, writerFactories);
        if (reader == null && writer == null) return;

        // Arity has to come from the full catalogue, structural and engine flags included: without
        // it, the value of a flag this check does not judge would be read as a flag of its own.
        var arity = new FlagRegistry();
        CoreFlagRegistry.RegisterCoreFlags(arity);
        foreach (var def in new PipelineOptionsCliContributor().GetFlagDefs())
            arity.Register(def);

        IEnumerable<IDataFactory> components = [.. readerFactories ?? [], .. writerFactories ?? []];
        var componentFlags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var def in components.SelectMany(c => c.AllOptionTypes).SelectMany(type => CliOptionBuilder.GenerateFlagDefsForType(type)))
        {
            arity.Register(def);
            componentFlags.UnionWith([def.Name, .. def.Aliases]);
        }

        if (reader != null) RejectStage(reader, inputForLookup, readerArgs, "reader", writer, outputForLookup, "writer", componentFlags, arity);
        if (writer != null) RejectStage(writer, outputForLookup, writerArgs, "writer", reader, inputForLookup, "reader", componentFlags, arity);
    }

    private static void RejectStage(
        IDataFactory target, string? targetConnection, string[] stageArgs, string role,
        IDataFactory? counterpart, string? counterpartConnection, string counterpartRole,
        HashSet<string> componentFlags, FlagRegistry arity)
    {
        var owned = FlagNamesOf(target.OptionTypesFor(targetConnection));
        var counterpartOwned = FlagNamesOf(counterpart?.OptionTypesFor(counterpartConnection) ?? []);

        for (int i = 0; i < stageArgs.Length; i++)
        {
            var token = stageArgs[i];
            var def = arity.Lookup(token);
            if (def?.ConsumesNextToken == true) i++;

            if (!token.StartsWith('-') || owned.Contains(token) || !componentFlags.Contains(token))
                continue;

            var message =
                $"Flag '{token}' is not an option of the '{target.ComponentName}' {role}, so nothing binds it.";

            message += counterpartOwned.Contains(token)
                ? $" The '{counterpart!.ComponentName}' {counterpartRole} does carry it: "
                  + (counterpartRole == "writer" ? "move it after -o." : "move it before -o.")
                : owned.Count > 0
                    ? $" Options the '{target.ComponentName}' {role} accepts: {string.Join(", ", owned.OrderBy(f => f, StringComparer.Ordinal))}."
                    : $" The '{target.ComponentName}' {role} takes no options at all.";

            throw new InvalidOperationException(message);
        }
    }

    /// <summary>Every flag spelling the option types bind, canonical names and aliases alike.</summary>
    private static HashSet<string> FlagNamesOf(IEnumerable<Type> optionsTypes)
        => optionsTypes.SelectMany(type => CliOptionBuilder.GenerateFlagDefsForType(type))
            .SelectMany(def => def.Aliases.Prepend(def.Name))
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Expands a bare <c>keyring://alias</c> so the component behind it can be identified: the reference itself
    /// matches no <see cref="ComponentSelector"/> prefix and no <c>CanHandle</c>, and without its component every
    /// option of that side, the query included, would be missing from the exported job. The expansion stays
    /// inside factory lookup: the job keeps the keyring reference.
    /// </summary>
    private static string? ForFactoryLookup(string? connectionString, DtPipe.Cli.Security.ISecretsManager? secretsManager)
    {
        const string keyringPrefix = "keyring://";
        if (secretsManager == null || string.IsNullOrWhiteSpace(connectionString))
            return connectionString;

        var raw = connectionString.Trim();
        if (!raw.StartsWith(keyringPrefix, StringComparison.OrdinalIgnoreCase))
            return connectionString;

        var alias = raw[keyringPrefix.Length..].Trim();
        if (DtPipe.Cli.Security.ReservedAliases.IsReserved(alias))
            return connectionString;

        return secretsManager.GetSecret(alias) ?? connectionString;
    }

    /// <summary>
    /// The component behind a connection string: its selector prefix first, then <c>CanHandle</c>
    /// on the raw text for a string that carries no prefix. The one copy of this lookup for
    /// everything that has to name the component of an endpoint without opening it —
    /// <c>--export-job</c> here, and the cut in <see cref="DtPipe.Cli.Split.JobCutter"/>, which
    /// decides from it which half inherits a provider-options block.
    /// </summary>
    internal static T? ResolveFactory<T>(string? connectionString, IEnumerable<T>? factories)
        where T : class, IDataFactory
    {
        if (factories == null || string.IsNullOrEmpty(connectionString))
            return null;

        var raw = connectionString.Trim();
        foreach (var factory in factories)
        {
            if (ComponentSelector.Matches(raw, factory.ComponentName))
                return factory;
        }
        return factories.FirstOrDefault(f => f.CanHandle(raw));
    }

    private static Dictionary<string, string>? BindToOptionDictionary(Type optionsType, string[] args, string prefix, FlagRegistry? lineFlags)
    {
        object instance;
        try
        {
            instance = Activator.CreateInstance(optionsType)!;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"Warning: cannot export provider options for '{prefix}': {ex.Message}");
            return null;
        }

        var registry = new FlagRegistry();
        foreach (var def in CliOptionBuilder.GenerateFlagDefsForType(optionsType))
            registry.Register(def);

        OptionBinder.BindCli(instance, args, registry, lineFlags: lineFlags);
        return OptionObjectExporter.CollectChanged(instance);
    }
}
