using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using DtPipe.Core.Pipelines;

namespace DtPipe.Cli.Pipeline;

/// <summary>
/// Sequential lexer for DtPipe pipelines.
/// Branches are split implicitly by the second occurrence of -i/--input or by a --from flag that
/// follows an input or another --from.
/// All flags belong to the branch in which they appear, with strict stage-scoping enforced by
/// BuildBranch: flags must appear in the correct stage (reader before transformers, writer after -o).
/// Strictness, read off each flag's declared <see cref="FlagStage"/>: a branch flag
/// (<see cref="FlagStage.All"/>) may appear at most ONCE per branch, whatever the stage; any other
/// non-repeatable flag at most once per stage, so a flag the reader and the writer each bind
/// (<see cref="FlagStage.Any"/>) takes one value on each side; a global scalar flag at most once
/// per command line, <c>--job</c> and <c>-j</c> included, since a command line runs one job file.
/// Duplicates are hard errors, not warnings: a silent last-wins drops a value the user gave.
/// Beside <c>--job</c> no branch is given: the file holds them, and the only flags of a branch the
/// line may carry are the engine controls of <see cref="EngineOverrideFlags"/>.
/// </summary>
public class PipelineLexer
{
    /// <summary>Coarse execution stage currently being lexed; mirrors BuildBranch's slicing.</summary>
    private enum LexStage { Reader, Pipeline, Writer }

    private readonly FlagRegistry _registry;

    /// <summary>
    /// Flags dtpipe no longer declares, refused by name with what replaces them. An undeclared
    /// switch is otherwise tolerated without <c>--strict-bindings</c>, so a command line that still
    /// carries one would run, exit 0 and do less than it says.
    /// </summary>
    private static readonly Dictionary<string, string> RetiredFlags = new(StringComparer.OrdinalIgnoreCase)
    {
        ["--retry"] = "dtpipe does not run a failed export again. The scheduler that started it runs it again, "
                    + "and a write strategy of Upsert or a cursor makes that run resume rather than repeat "
                    + "(docs/guides/production.md).",
    };

    public PipelineLexer(FlagRegistry registry)
    {
        _registry = registry;
    }

    public ParsedPipeline Parse(string[] args)
    {
        var globalDict = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        var branches = new List<BranchSpec>();

        var currentBranchFlags = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        var currentBranchArgs = new List<string>();

        // Duplicate-detection state, per branch and cleared on branch split: (branch flag → the
        // value it was first given) and (other flag → stages where it was already consumed); plus
        // one process-wide map (global scalar flag → the value it was first given).
        var seenPerBranch = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        var seenPerStage = new Dictionary<string, HashSet<LexStage>>(StringComparer.OrdinalIgnoreCase);
        var seenGlobalScalars = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        LexStage currentStage = LexStage.Reader;

        // The unrecognised flag last seen, if it was the immediately preceding token. An unknown
        // flag does not consume a value (it is kept as a boolean in RawArgs for OptionBinder), so
        // whatever follows it arrives here as a bare token.
        string? lastUnknownFlag = null;
        string? firstUnknownFlag = null;

        // The switch last seen, if it was the immediately preceding token. A switch takes no value,
        // so a `true`/`false` after it arrives as a bare token and would be read as a query.
        string? lastSwitch = null;

        for (int i = 0; i < args.Length; i++)
        {
            var token = args[i];
            var previousUnknownFlag = lastUnknownFlag;
            var previousSwitch = lastSwitch;
            lastUnknownFlag = null;
            lastSwitch = null;

            var def = _registry.Lookup(token);
            if (def != null)
            {
                string? value = null;
                if (def.ConsumesNextToken)
                {
                    // F8 arity-driven consumption: scalar/repeatable flags always take the
                    // next token as their value — even dash-leading ones ("-5", "-###-").
                    // This is the same rule OptionBinder.BindCli applies to raw args.
                    if (i + 1 < args.Length)
                        value = args[++i];
                    else if (!def.BooleanValued)
                        throw new InvalidOperationException(
                            $"Flag '{token}' takes a value, and nothing follows it.");

                    // The token is still consumed by arity; a value that is itself a registered
                    // flag means the value was left out, and taking it would swallow that flag.
                    if (!def.BooleanValued && _registry.Lookup(value!) != null)
                        throw new InvalidOperationException(
                            $"Flag '{token}' takes a value, and the flag '{value}' follows it. "
                            + $"Write the value of '{token}' before the next flag.");

                    if (def.BooleanValued && !bool.TryParse(value, out _))
                        throw new InvalidOperationException(value is null
                            ? $"Flag '{token}' takes true or false, and nothing follows it."
                            : $"Flag '{token}' takes true or false, not '{value}'. It is on by default, so "
                            + $"write '{token} false' to turn it off; the flag alone does not mean true.");
                }
                else
                {
                    lastSwitch = token;
                }

                // Implicit branch-split: one pure function decides (F6). State is read
                // from the flags accumulated so far in the current branch.
                var state = new BranchSplitState(
                    HasInput: currentBranchFlags.ContainsKey("--input") || currentBranchFlags.ContainsKey("-i"),
                    HasFrom: currentBranchFlags.ContainsKey("--from"));

                if (BranchSplitDecision.Decide(state, def.Name) != SplitDecision.Stay)
                {
                    branches.Add(BuildBranch(currentBranchFlags, currentBranchArgs));
                    currentBranchFlags = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
                    currentBranchArgs = new List<string>();
                    seenPerBranch.Clear();
                    seenPerStage.Clear();
                    currentStage = LexStage.Reader;
                }

                // Stage transition — mirrors BuildBranch's writer/pipeline boundary detection:
                // first -o/--output opens the writer stage; the first exact-Pipeline flag opens
                // the transformer stage (only while still in the reader stage).
                if (def.Name == "--output")
                    currentStage = LexStage.Writer;
                else if (def.Stage == FlagStage.Pipeline && currentStage == LexStage.Reader)
                    currentStage = LexStage.Pipeline;

                // Global flags go to globalDict only.
                // Per-branch flags go to both globalDict (for global defaults) and the current branch.
                globalDict[def.Name] = value ?? "true";

                if (def.Scope == FlagScope.Global)
                {
                    // A global flag has one value for the whole command line, wherever it is
                    // written, and opens no branch: a second occurrence would replace the first
                    // in silence. The registry resolves -j to --job, so both spellings count.
                    if (def.Arity != FlagArity.Repeatable)
                    {
                        if (seenGlobalScalars.TryGetValue(def.Name, out var firstGlobal))
                            throw new InvalidOperationException(
                                $"Flag '{def.Name}' is given twice"
                              + (def.ConsumesNextToken ? $": '{firstGlobal}' and '{value}'. " : ". ")
                              + "It applies to the whole command line, so it is given once." + GlobalFlagHint(def.Name));
                        seenGlobalScalars[def.Name] = value;
                    }
                    continue;
                }

                if (def.Arity != FlagArity.Repeatable && def.Stage == FlagStage.All)
                {
                    // A branch flag has one value for the whole branch, wherever it is written. -o
                    // opens the writer stage, not a branch, so a second occurrence would replace
                    // the first in silence.
                    if (seenPerBranch.TryGetValue(def.Name, out var first))
                        throw new InvalidOperationException(
                            $"Flag '{token}' is given twice in this branch"
                          + (def.ConsumesNextToken ? $": '{first}' and '{value}'. " : ". ")
                          + "It applies to the whole branch, whichever stage it is written in, so it is given once: "
                          + "-o opens the writer stage, not a new branch." + AliasListHint(def.Name));
                    seenPerBranch[def.Name] = value;
                }
                else if (def.Arity != FlagArity.Repeatable && !IsMultiInstanceOption(def))
                {
                    if (!seenPerStage.TryGetValue(def.Name, out var stages))
                    {
                        stages = new HashSet<LexStage>();
                        seenPerStage[def.Name] = stages;
                    }
                    if (!stages.Add(currentStage))
                        throw new InvalidOperationException(
                            $"Flag '{token}' appears more than once in the same branch stage ({currentStage.ToString().ToLowerInvariant()}). " +
                            "Each non-repeatable flag may appear once per stage: reader flags before transformers, " +
                            "writer flags after -o." + AliasListHint(def.Name));
                }

                if (!currentBranchFlags.ContainsKey(def.Name)) currentBranchFlags[def.Name] = new List<string>();
                currentBranchFlags[def.Name].Add(value ?? "true");
                currentBranchArgs.Add(token);
                if (value != null) currentBranchArgs.Add(value);
            }
            else
            {
                if (token.StartsWith('-'))
                {
                    if (RetiredFlags.TryGetValue(token, out var retired))
                        throw new InvalidOperationException($"Flag '{token}' does not exist any more: {retired}");

                    // `--flag=value` is not a spelling the grammar has: the whole token is an
                    // unknown flag, which binds nothing and exits 0 with the option unchanged.
                    var equals = token.IndexOf('=');
                    if (equals > 1 && _registry.Lookup(token[..equals]) is not null)
                        throw new InvalidOperationException(
                            $"'{token}' is not a flag. A value follows its flag after a space: "
                          + $"{token[..equals]} {token[(equals + 1)..]}");

                    // Unknown flag — store as boolean, captured in RawArgs for OptionBinder.
                    lastUnknownFlag = token;
                    firstUnknownFlag ??= token;
                    globalDict[token] = "true";
                    if (!seenPerStage.TryGetValue(token, out var unknownStages))
                    {
                        unknownStages = new HashSet<LexStage>();
                        seenPerStage[token] = unknownStages;
                    }
                    if (!unknownStages.Add(currentStage))
                        throw new InvalidOperationException(
                            $"Flag '{token}' appears more than once in the same branch stage ({currentStage.ToString().ToLowerInvariant()}).");
                    if (!currentBranchFlags.ContainsKey(token)) currentBranchFlags[token] = new List<string>();
                    currentBranchFlags[token].Add("true");
                    currentBranchArgs.Add(token);
                }
                else
                {
                    // A bare token right after an unrecognised flag is that flag's value, not a
                    // query. Promoting it made `--ouput out.csv` build a DuckDB branch and fail
                    // with "Parser Error: syntax error at or near 'out.csv'", never naming the
                    // flag that was misspelt.
                    if (previousUnknownFlag != null)
                        throw new InvalidOperationException(
                            $"Unrecognized flag '{previousUnknownFlag}', and '{token}' reads as its value. "
                          + $"Check the spelling, or pass a query explicitly with --sql \"{token}\" "
                          + "if it really is one.");

                    if (previousSwitch != null && bool.TryParse(token, out _))
                        throw new InvalidOperationException(
                            $"Flag '{previousSwitch}' takes no value, so '{token}' cannot follow it. "
                          + "A switch is written alone to turn it on, and left out to keep it off.");

                    // Positional token (SQL query without --sql flag).
                    // Split the reader into its own branch before the SQL processor branch.
                    if (currentBranchArgs.Count > 0 && !currentBranchFlags.ContainsKey("--from"))
                    {
                        branches.Add(BuildBranch(currentBranchFlags, currentBranchArgs));
                        currentBranchFlags = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
                        currentBranchArgs = new List<string>();
                        seenPerBranch.Clear();
                        seenPerStage.Clear();
                        currentStage = LexStage.Reader;
                    }
                    if (currentBranchFlags.ContainsKey("--sql") ||
                        (seenPerStage.TryGetValue("--sql", out var sqlStages) && !sqlStages.Add(LexStage.Pipeline)))
                    {
                        throw new InvalidOperationException(
                            "SQL query provided more than once in the same branch: a positional query cannot be " +
                            "combined with --sql. Provide a single --sql \"<query>\".");
                    }
                    if (!seenPerStage.ContainsKey("--sql"))
                        seenPerStage["--sql"] = new HashSet<LexStage>();
                    seenPerStage["--sql"].Add(LexStage.Pipeline);
                    if (!currentBranchFlags.ContainsKey("--sql")) currentBranchFlags["--sql"] = new List<string>();
                    currentBranchFlags["--sql"].Add(token);
                    currentBranchArgs.Add("--sql");
                    currentBranchArgs.Add(token);
                }
            }
        }

        if (currentBranchArgs.Count > 0)
            branches.Add(BuildBranch(currentBranchFlags, currentBranchArgs));

        // Judged here, the one place that reads the whole line: a component's binder sees the tokens of its own stage,
        // and none of a line that runs a job file.
        var globals = MapGlobals(globalDict);
        if (globals.StrictBindings && firstUnknownFlag != null)
            throw new InvalidOperationException(
                $"Unrecognized flag '{firstUnknownFlag}': no component and no command declares it. Check its spelling "
              + "(see 'dtpipe --help'), or leave --strict-bindings out to have unknown flags ignored.");

        var jobFile = globalDict.TryGetValue("--job", out var job) ? job?.ToString() : null;
        foreach (var branch in branches)
        {
            if (jobFile is not null) RejectBranchFlagsBesideAJobFile(branch, jobFile);
            RejectOrphanBranch(branch);
            RejectReaderFlagsWithoutAReader(branch);
        }

        return new ParsedPipeline(globals, branches);
    }

    /// <summary>
    /// A job file is the source of the branches: the conversion loads them from it and never opens the
    /// branches of the line, so a flag of a branch given beside <c>--job</c> would be lexed, validated
    /// and dropped, with exit 0. It is refused, named as typed. Only the engine controls the conversion
    /// applies to the loaded job (<see cref="EngineOverrideFlags"/>) stay; an unrecognised switch has the
    /// verdict of any other line, given before this one.
    /// </summary>
    private void RejectBranchFlagsBesideAJobFile(BranchSpec branch, string jobFile)
    {
        var tokens = branch.RawArgs;
        for (int i = 0; i < tokens.Length; i++)
        {
            var def = _registry.Lookup(tokens[i]);
            if (def == null) continue;

            var token = tokens[i];
            if (def.ConsumesNextToken) i++;
            if (EngineOverrideFlags.All.Contains(def.Name, StringComparer.OrdinalIgnoreCase)) continue;

            throw new InvalidOperationException(
                $"Flag '{token}' cannot be combined with --job: the job file '{jobFile}' is the source of the "
              + "branches, so a flag of a branch on the command line would be dropped. Change the file, or leave "
              + "--job out and give the whole pipeline on the command line. Beside --job, only the engine controls "
              + $"that override the job ({string.Join(", ", EngineOverrideFlags.All.Where(f => f.StartsWith("--")))}) "
              + "and the flags of the whole command line (such as --no-stats) are accepted.");
        }
    }

    /// <summary>
    /// Extra sentence for flags whose value is an alias list. Repeating one is the mistake a
    /// reader makes when they mean "and also this alias"; the generic message about stages does
    /// not tell them the spelling that works.
    /// </summary>
    private static string AliasListHint(string flagName) => flagName switch
    {
        "--ref" => " To name several aliases, list them on a single flag: --ref a,b.",
        _ => ""
    };

    /// <summary>
    /// Extra sentence for a global flag whose repetition has a tempting reading. Two job files are
    /// the mistake of someone who means "run both", which one command line does not do.
    /// </summary>
    private static string GlobalFlagHint(string flagName) => flagName switch
    {
        "--job" => " -j is the same flag. A command line runs one job file: run each file with its own "
                 + "dtpipe, or write their branches in a single file.",
        _ => ""
    };

    /// <summary>
    /// A second '--from' opens a new branch, so '--from a --from b' yields two branches rather than
    /// one branch reading two sources — and the first is left with nothing to do. Writing it that
    /// way is a mistake for 'a,b', and the failure it would produce names a downstream component
    /// instead of the flag. Consumers of a fan-out ('--from j -o dst') and its filtered
    /// branches ('--from s --filter … --alias hi') all carry an alias, an output or a transformer, so only
    /// the empty branch is rejected.
    /// </summary>
    private static void RejectOrphanBranch(BranchSpec branch)
    {
        if (branch.From.Count == 0) return;
        if (!string.IsNullOrEmpty(branch.Output) || !string.IsNullOrEmpty(branch.Alias)) return;
        if (branch.PipelineArgs.Length > 0 || branch.WriterArgs.Length > 0) return;

        // Everything the branch carries is the --from itself and its value.
        var carried = branch.ReaderArgs.Where(a => a is not ("--from" or "--ref")).ToArray();
        if (carried.Length > branch.From.Count + branch.Ref.Count) return;

        throw new InvalidOperationException(
            $"The branch reading from '{string.Join(",", branch.From)}' has no output, no alias and no transformer, " +
            "so it produces nothing. A second '--from' starts a new branch; to read several sources " +
            $"in ONE branch, list them on a single flag: --from {string.Join(",", branch.From)},<other-alias>.");
    }

    /// <summary>
    /// Pipeline-stage transformer options are consumed per INSTANCE by TransformerPipelineBuilder
    /// (a new instance starts at every trigger-flag recurrence), so repeating them configures the
    /// next instance — legitimate, not ambiguous. Stream-processor triggers (--sql) and all
    /// reader/writer/global flags bind once per branch and stay under the duplicate policy.
    /// </summary>
    private static bool IsMultiInstanceOption(FlagDef def)
        => def.Stage == FlagStage.Pipeline && !def.ProcessorTrigger;

    /// <summary>
    /// A blank file name is no file: an empty one would read as "no export" and run the pipeline for real,
    /// and a whitespace one would name a file nobody meant.
    /// </summary>
    private static string? NamedFile(string flag, string? value)
        => value is not null && string.IsNullOrWhiteSpace(value)
            ? throw new InvalidOperationException($"Flag '{flag}' needs a file name, and its value is blank.")
            : value;

    private GlobalOptions MapGlobals(Dictionary<string, object?> dict)
    {
        return new GlobalOptions
        {
            DryRunCount = GetDryRun(dict),
            NoStats = dict.ContainsKey("--no-stats"),
            StrictBindings = dict.ContainsKey("--strict-bindings"),
            LogPath = dict.TryGetValue("--log", out var logVal) ? logVal?.ToString() : null,
            JobFile = dict.TryGetValue("--job", out var jobVal) ? jobVal?.ToString()
                          : dict.TryGetValue("-j", out var jVal) ? jVal?.ToString() : null,
            ExportJobFile = dict.TryGetValue("--export-job", out var ejVal) ? NamedFile("--export-job", ejVal?.ToString()) : null,
            Session = dict.TryGetValue("--session", out var sessVal) ? sessVal?.ToString() : null,
            BindInput = dict.TryGetValue("--bind-input", out var biVal) ? biVal?.ToString() : null,
            BindOutput = dict.TryGetValue("--bind-output", out var boVal) ? boVal?.ToString() : null,
            BindCompression = dict.TryGetValue("--bind-compression", out var bcVal) ? bcVal?.ToString() : null,
            BindCompressionLevel = dict.TryGetValue("--bind-compression-level", out var bclVal) ? bclVal?.ToString() : null,
            EdgesOnly = dict.ContainsKey("--edges-only"),
            IgnoreNulls = dict.ContainsKey("--ignore-nulls"),
            CursorFrom = dict.TryGetValue("--cursor-from", out var cfVal) ? cfVal?.ToString() : null,
            Params = dict.TryGetValue("--params", out var paramsVal) ? paramsVal?.ToString() : null,
            AllFlags = dict
        };
    }

    // A row count of 1 or more: a value that is not one is refused rather than read as 1, which
    // would hide a typo and run a sample of a size nobody asked for.
    private static int GetDryRun(Dictionary<string, object?> dict)
    {
        foreach (var name in new[] { "--dry-run", "-dr" })
        {
            if (!dict.TryGetValue(name, out var val)) continue;
            if (val is string s && int.TryParse(s, NumberStyles.None, CultureInfo.InvariantCulture, out var rows)
                && rows > 0)
                return rows;
            throw new InvalidOperationException(
                $"Flag '{name}' takes a number of source rows, 1 or more, not '{val}'.");
        }
        return 0;
    }

    private BranchSpec BuildBranch(Dictionary<string, List<string>> flags, List<string> rawArgs)
    {
        string? GetSingle(params string[] keys)
        {
            foreach (var k in keys)
                if (flags.TryGetValue(k, out var list)) return list.LastOrDefault();
            return null;
        }

        string[] GetList(params string[] keys)
        {
            var result = new List<string>();
            foreach (var k in keys)
                if (flags.TryGetValue(k, out var list)) result.AddRange(list);
            return result.ToArray();
        }

        // ── Stage-scoped arg splitting ─────────────────────────────────────────────
        // writer boundary: first -o / --output
        int writerStart = -1;
        for (int idx = 0; idx < rawArgs.Count; idx++)
            if (rawArgs[idx] == "-o" || rawArgs[idx] == "--output") { writerStart = idx; break; }

        // pipeline boundary: first flag with FlagStage == Pipeline exactly (transformer trigger)
        int pipelineStart = -1;
        int searchEnd = writerStart >= 0 ? writerStart : rawArgs.Count;
        for (int idx = 0; idx < searchEnd; idx++)
        {
            var def = _registry.Lookup(rawArgs[idx]);
            if (def?.Stage == FlagStage.Pipeline) { pipelineStart = idx; break; }
        }

        int readerEnd = pipelineStart >= 0 ? pipelineStart : (writerStart >= 0 ? writerStart : rawArgs.Count);
        int pipelineEnd = writerStart >= 0 ? writerStart : rawArgs.Count;

        var readerArgs = rawArgs.Take(readerEnd).ToArray();
        var pipelineArgs = pipelineStart >= 0
            ? rawArgs.Skip(pipelineStart).Take(pipelineEnd - pipelineStart).ToArray()
            : Array.Empty<string>();
        var writerArgs = writerStart >= 0 ? rawArgs.Skip(writerStart).ToArray() : Array.Empty<string>();

        // ── Stage validation ────────────────────────────────────────────────────────
        ValidateStageConstraints(readerArgs, FlagStage.Reader, "before the first transformer or -o");
        ValidateStageConstraints(writerArgs, FlagStage.Writer, "after -o");
        ValidateStageConstraints(pipelineArgs, FlagStage.Pipeline, "in transformer scope (between transformers and -o)");

        return new BranchSpec
        {
            Input = GetSingle("--input", "-i"),
            Output = GetSingle("--output", "-o"),
            Alias = GetSingle("--alias"),
            From = GetList("--from").SelectMany(s => s.Split(',')).Select(s => s.Trim()).ToList(),
            Ref = GetList("--ref").SelectMany(s => s.Split(',')).Select(s => s.Trim()).ToList(),

            ReaderArgs = readerArgs,
            PipelineArgs = pipelineArgs,
            WriterArgs = writerArgs,

            RawArgs = rawArgs.ToArray(),
            Flags = flags
        };
    }

    /// <summary>
    /// A branch opened by '--from' has no reader of its own, so a flag that is not valid in the
    /// pipeline stage has nothing to bind to. Dropped in silence, '--from a --ref b --query
    /// "&lt;join&gt;"' would run as a pass-through of 'a', write a file missing b's columns and
    /// exit 0, while the same line misspelt '--quer' fails closed and even names --sql as the
    /// fix. Reject the right spelling in the wrong place the way the misspelling is.
    /// </summary>
    private void RejectReaderFlagsWithoutAReader(BranchSpec branch)
    {
        if (branch.From.Count == 0 || !string.IsNullOrEmpty(branch.Input)) return;

        foreach (var token in branch.ReaderArgs)
        {
            if (!token.StartsWith('-')) continue;
            var def = _registry.Lookup(token);
            if (def == null) continue;
            if (def.Stage.HasFlag(FlagStage.Pipeline)) continue;

            throw new InvalidOperationException(
                $"Flag '{token}' configures a reader, but this branch reads from "
              + $"'{string.Join(",", branch.From)}' and has no reader of its own, so nothing binds it."
              + (def.Stage.HasFlag(FlagStage.Writer)
                    ? " It also configures a writer: move it after -o to apply it to the target."
                    : ProcessorTriggerHint()));
        }
    }

    /// <summary>
    /// Names the processors the registry actually carries, with the value each one takes.
    /// FlagRegistryFactory registers one trigger per <c>IStreamTransformerFactory.CliTriggerFlags</c>
    /// entry, so the catalogue is already here to be read; a hardcoded "use --sql" would be wrong
    /// the day a processor is added, renamed or retired, and nothing would catch it.
    /// </summary>
    private string ProcessorTriggerHint()
    {
        var triggers = _registry.GetAll()
            .Where(d => d.ProcessorTrigger)
            .Select(d => d.ConsumesNextToken ? $"{d.Name} <value>" : d.Name)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(t => t, StringComparer.Ordinal)
            .ToList();

        return triggers.Count == 0
            ? string.Empty
            : $" A branch reading other branches is driven by a stream processor: {string.Join(", ", triggers)}.";
    }

    private void ValidateStageConstraints(string[] args, FlagStage requiredStage, string stageName)
    {
        foreach (var token in args)
        {
            if (!token.StartsWith('-')) continue;
            var def = _registry.Lookup(token);
            if (def == null) continue;
            if (!def.Stage.HasFlag(requiredStage))
                throw new InvalidOperationException(
                    $"Flag '{token}' (valid in: {def.Stage}) cannot appear {stageName}. " +
                    $"Group flags with their component: reader flags before transformers, writer flags after -o.");
        }
    }
}
