using System;
using System.Collections.Generic;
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

            // F3 round-trip fidelity: reconstruct transformers and provider options so that
            // CLI → YAML (--export-job) → run (--job) preserves the full pipeline semantics.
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
        // --export-job writes the job as written, so the export path reads it as written. A
        // ${{…}} is a reference its author placed to keep a value out of a file; resolving it
        // here and serialising the result puts that value INTO one — and an exported job is
        // bound for a repository, which is the whole point of exporting it.
        //
        // The two entry points had drifted apart on exactly this. From a command line nothing
        // interpolates before the writer, so a reference survived; through a job file every
        // scalar was resolved, so an env var and a keyring alias that RESOLVED were both written
        // out in clear, in a -rw-r--r-- file. An alias that did not resolve survived, which is
        // what made the leak look like it was not there.
        var flags = parsed.Globals.AllFlags;
        // The loader sets --state on every branch itself: it judges a cursor its tokens read against
        // the branch that keeps the file, before anything reads or writes.
        var jobs = JobFileParser.Parse(
            parsed.Globals.JobFile!,
            secretsManager,
            interpolate: interpolate && string.IsNullOrEmpty(parsed.Globals.ExportJobFile),
            state: GetString(flags, "--state"));

        // Apply the other engine controls of the line to every loaded job. The lexer lets a flag of a branch
        // through beside --job only if EngineOverrideFlags.All lists it, so a control read here is listed
        // there: a value is applied only when it is above zero or not empty.
        int? limitOverride = GetInt(flags, "--limit");
        int? batchOverride = GetInt(flags, "--batch-size", "-b");
        long? maxBatchBytesOverride = GetLong(flags, "--max-batch-bytes");
        string? metricsOverride = GetString(flags, "--metrics-path");
        string? prefixOverride = GetString(flags, "--prefix", "-p");
        string? cursorOverride = GetString(flags, "--cursor");
        double? samplingRateOverride = GetDouble(flags, "--sampling-rate", "--sample-rate");
        int? samplingSeedOverride = GetNullableInt(flags, "--sampling-seed", "--sample-seed");

        foreach (var alias in jobs.Keys.ToList())
        {
            var job = jobs[alias];
            if (parsed.Globals.DryRunCount > 0) job = job with { DryRunCount = parsed.Globals.DryRunCount };
            if (limitOverride is > 0) job = job with { Limit = limitOverride.Value };
            if (batchOverride is > 0) job = job with { BatchSize = batchOverride.Value };
            if (maxBatchBytesOverride is > 0) job = job with { MaxBatchBytes = maxBatchBytesOverride.Value };
            if (!string.IsNullOrEmpty(metricsOverride)) job = job with { MetricsPath = metricsOverride };
            if (!string.IsNullOrEmpty(prefixOverride)) job = job with { Prefix = prefixOverride };
            if (!string.IsNullOrEmpty(cursorOverride)) job = job with { Cursor = cursorOverride };
            if (!string.IsNullOrEmpty(parsed.Globals.Session)) job = job with { Session = parsed.Globals.Session };
            if (samplingRateOverride is > 0) job = job with { SamplingRate = samplingRateOverride.Value };
            if (samplingSeedOverride.HasValue) job = job with { SamplingSeed = samplingSeedOverride.Value };
            jobs[alias] = job;
        }

        var branches = jobs
            .Select(kv => BranchDefinition.FromJob(kv.Key, kv.Value, streamTransformerFactories))
            .ToList();

        return (jobs, new JobDagDefinition { Branches = branches }, new Dictionary<string, CliJobContext>(StringComparer.OrdinalIgnoreCase));
    }

    private static JobDefinition MapToJobDefinition(GlobalOptions globals, BranchSpec branch)
    {
        // F7 single derivation point for engine controls (global defaults overlaid by
        // branch-local flags); provider-level fields stay on the job.
        var engine = DeriveEngineSettings(globals, branch.Flags);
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
        return engine.ApplyTo(job);
    }

    internal static BranchEngineSettings DeriveEngineSettings(GlobalOptions globals, IReadOnlyDictionary<string, List<string>> branchFlags)
    {
        int batchSize = GetInt(branchFlags, "--batch-size", "-b")
                     ?? GetInt(globals.AllFlags, "--batch-size", "-b")
                     ?? PipelineOptions.DefaultBatchSize;
        long maxBatchBytes = GetLong(branchFlags, "--max-batch-bytes")
                          ?? GetLong(globals.AllFlags, "--max-batch-bytes")
                          ?? 0;
        int limit = GetInt(branchFlags, "--limit")
                 ?? GetInt(globals.AllFlags, "--limit")
                 ?? 0;
        double samplingRate = GetDouble(branchFlags, "--sampling-rate", "--sample-rate")
                           ?? GetDouble(globals.AllFlags, "--sampling-rate", "--sample-rate")
                           ?? 1.0;
        int? samplingSeed = GetNullableInt(branchFlags, "--sampling-seed", "--sample-seed")
                         ?? GetNullableInt(globals.AllFlags, "--sampling-seed", "--sample-seed");
        string? metricsPath = GetString(branchFlags, "--metrics-path")
                           ?? GetString(globals.AllFlags, "--metrics-path");
        string? prefix = GetString(branchFlags, "--prefix", "-p")
                      ?? GetString(globals.AllFlags, "--prefix", "-p");
        string? cursor = GetString(branchFlags, "--cursor")
                      ?? GetString(globals.AllFlags, "--cursor");
        string? state = GetString(branchFlags, "--state")
                     ?? GetString(globals.AllFlags, "--state");
        string? checkpoint = GetString(branchFlags, "--checkpoint")
                          ?? GetString(globals.AllFlags, "--checkpoint");
        string? fromCheckpoint = GetString(branchFlags, "--from-checkpoint")
                              ?? GetString(globals.AllFlags, "--from-checkpoint");
        string? contractSave = GetString(branchFlags, "--contract-save")
                            ?? GetString(globals.AllFlags, "--contract-save");
        string? fromContract = GetString(branchFlags, "--from-contract")
                            ?? GetString(globals.AllFlags, "--from-contract");

        return new BranchEngineSettings(
            Limit: limit,
            BatchSize: batchSize,
            MaxBatchBytes: maxBatchBytes,
            SamplingRate: samplingRate,
            SamplingSeed: samplingSeed,
            DryRunCount: globals.DryRunCount,
            NoStats: globals.NoStats,
            MetricsPath: metricsPath,
            Prefix: prefix,
            Cursor: cursor,
            State: state,
            Checkpoint: checkpoint,
            FromCheckpoint: fromCheckpoint,
            ContractSave: contractSave,
            FromContract: fromContract)
        {
            // The branch's own flags alone: a schema describes one source, so none is a default for the others.
            SchemaLoad = GetString(branchFlags, "--" + DtPipe.Contracts.DeclaredSchema.Key),
            SchemaLoadMode = GetString(branchFlags, "--" + DtPipe.Contracts.DeclaredSchema.ModeKey),
        };
    }


    // ── F3 round-trip reconstruction helpers ────────────────────────────────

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

        var writerFactory2 = ResolveFactory(outputForLookup, writerFactories);
        if (readerFactory != null && readerArgs is { Length: > 0 } && readerKey != null)
        {
            var merged = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
            foreach (var optType in readerFactory.OptionTypesFor(inputForLookup))
            {
                var entry = BindToOptionDictionary(optType, readerArgs, readerFactory.ComponentName, lineFlags);
                if (entry == null) continue;
                foreach (var kvp in entry) merged[kvp.Key] = kvp.Value;
            }
            if (merged.Count > 0)
                result[readerKey] = merged;
        }

        if (writerFactory2 != null && writerArgs is { Length: > 0 })
        {
            var merged = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
            foreach (var optType in writerFactory2.OptionTypesFor(outputForLookup))
            {
                var entry = BindToOptionDictionary(optType, writerArgs, writerFactory2.ComponentName, lineFlags);
                if (entry == null) continue;
                foreach (var kvp in entry) merged[kvp.Key] = kvp.Value;
            }
            if (merged.Count > 0)
                result[writerFactory2.ComponentName + "-writer"] = merged;
        }

        if (processor != null && branchRawArgs != null)
        {
            var payload = processor.ExportToProviderOptions(branchRawArgs);
            if (payload != null)
                result[processor.ComponentName] = payload;
        }

        return result.Count > 0 ? result : null;
    }

    /// <summary>
    /// Expands a bare <c>keyring://alias</c> so the component behind it can be identified.
    /// An unresolved indirection matches no <see cref="ComponentSelector"/> prefix and no
    /// <c>CanHandle</c>, so <see cref="ResolveFactory"/> returned null and every reader option —
    /// the query included — was dropped from the exported job file, which then died on
    /// "A query is required for provider 'mssql'". <c>LinearPipelineService</c> resolves the run's
    /// input and output against the same gate before it binds; this is the export side of it.
    /// The expansion stays inside factory lookup: the job keeps the keyring reference.
    /// </summary>
    /// <summary>
    /// A stage flag the branch's component does not carry binds to nothing, and dropping it in
    /// silence is a run that did not do what the line said: <c>--query</c> on a <c>csv:</c> source
    /// copied the whole file and exited 0, and <c>--strategy Append</c> on a <c>.parquet</c> target
    /// replaced the file.
    /// </summary>
    /// <remarks>
    /// The flag registry is global — every database reader contributes <c>--query</c> through
    /// <c>QueryableReaderOptions</c>, every database writer contributes <c>--strategy</c> — so the
    /// token is legal whatever the branch reads or writes, and the capability interface that
    /// decides whether it applies was acting as a silent filter. <c>666987eb</c> refused the
    /// neighbouring case, a reader flag in a branch with no reader at all; this is the same fact
    /// about a branch whose component simply has no such option.
    /// <para>
    /// Core and engine flags are never candidates: they belong to the engine, not to a component,
    /// so they are absent from the catalogue built here.
    /// </para>
    /// </remarks>
    private static void RejectFlagsThatBindToNothing(
        string? inputForLookup, string[] readerArgs, IEnumerable<IStreamReaderFactory>? readerFactories,
        string? outputForLookup, string[] writerArgs, IEnumerable<IDataWriterFactory>? writerFactories)
    {
        var reader = ResolveFactory(inputForLookup, readerFactories);
        var writer = ResolveFactory(outputForLookup, writerFactories);
        if (reader == null && writer == null) return;

        var componentFlags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var f in (readerFactories ?? Enumerable.Empty<IDataFactory>()).Concat(writerFactories ?? Enumerable.Empty<IDataFactory>()))
        {
            foreach (var optionType in f.AllOptionTypes)
                foreach (var name in FlagNamesOf(optionType))
                    componentFlags.Add(name);
        }

        // Arity has to come from the full catalogue, structural and engine flags included: without
        // it, the value of a flag this check does not judge would be read as a flag of its own.
        var arity = new FlagRegistry();
        CoreFlagRegistry.RegisterCoreFlags(arity);
        foreach (var def in new PipelineOptionsCliContributor().GetFlagDefs())
            arity.Register(def);
        foreach (var f in (readerFactories ?? Enumerable.Empty<IDataFactory>()).Concat(writerFactories ?? Enumerable.Empty<IDataFactory>()))
        {
            foreach (var optionType in f.AllOptionTypes)
                foreach (var def in CliOptionBuilder.GenerateFlagDefsForType(optionType))
                    arity.Register(def);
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
        var counterpartOwned = counterpart != null
            ? FlagNamesOf(counterpart.OptionTypesFor(counterpartConnection))
            : new HashSet<string>(StringComparer.OrdinalIgnoreCase);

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

    /// <summary>Every flag spelling an options type binds, canonical names and aliases alike.</summary>
    private static HashSet<string> FlagNamesOf(Type optionsType)
        => FlagNamesOf([optionsType]);

    private static HashSet<string> FlagNamesOf(IEnumerable<Type> optionsTypes)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var optionsType in optionsTypes)
        {
            foreach (var def in CliOptionBuilder.GenerateFlagDefsForType(optionsType))
            {
                names.Add(def.Name);
                foreach (var alias in def.Aliases) names.Add(alias);
            }
        }
        return names;
    }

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

    // ── Helpers to extract typed values from flag dictionaries ──────────────

    private static string? GetString(IReadOnlyDictionary<string, List<string>> flags, params string[] keys)
    {
        foreach (var k in keys)
            if (flags.TryGetValue(k, out var list) && list.Count > 0) return list.Last();
        return null;
    }

    private static string? GetString(IReadOnlyDictionary<string, object?> flags, params string[] keys)
    {
        foreach (var k in keys)
            if (flags.TryGetValue(k, out var val)) return val?.ToString();
        return null;
    }

    private static int? GetInt(IReadOnlyDictionary<string, List<string>> flags, params string[] keys)
    {
        var s = GetString(flags, keys);
        return s != null && int.TryParse(s, out var v) ? v : null;
    }

    private static int? GetInt(IReadOnlyDictionary<string, object?> flags, params string[] keys)
    {
        var s = GetString(flags, keys);
        return s != null && int.TryParse(s, out var v) ? v : null;
    }

    private static int? GetNullableInt(IReadOnlyDictionary<string, List<string>> flags, params string[] keys)
        => GetInt(flags, keys);

    private static int? GetNullableInt(IReadOnlyDictionary<string, object?> flags, params string[] keys)
        => GetInt(flags, keys);

    private static double? GetDouble(IReadOnlyDictionary<string, List<string>> flags, params string[] keys)
    {
        var s = GetString(flags, keys);
        return s != null && double.TryParse(s, System.Globalization.CultureInfo.InvariantCulture, out var v) ? v : null;
    }

    private static double? GetDouble(IReadOnlyDictionary<string, object?> flags, params string[] keys)
    {
        var s = GetString(flags, keys);
        return s != null && double.TryParse(s, System.Globalization.CultureInfo.InvariantCulture, out var v) ? v : null;
    }

    private static long? GetLong(IReadOnlyDictionary<string, List<string>> flags, params string[] keys)
    {
        var s = GetString(flags, keys);
        return s != null && long.TryParse(s, out var v) ? v : null;
    }

    private static long? GetLong(IReadOnlyDictionary<string, object?> flags, params string[] keys)
    {
        var s = GetString(flags, keys);
        return s != null && long.TryParse(s, out var v) ? v : null;
    }
}
