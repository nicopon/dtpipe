using System.Globalization;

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
/// A flag is the setting of the branch it is written on and of no other. An engine control of
/// <see cref="EngineOverrideFlags"/> written before the first <c>-i</c> or <c>--from</c> is every branch's.
/// Beside <c>--job</c> no branch is given: the file holds them, and the only flags of a branch the
/// line may carry are the engine controls of <see cref="EngineOverrideFlags"/>.
/// </summary>
public class PipelineLexer
{
    /// <summary>Coarse execution stage currently being lexed; mirrors BuildBranch's slicing.</summary>
    private enum LexStage { Reader, Pipeline, Writer }

    /// <summary>The branch being lexed: its flags and tokens so far, the stage it reached and what it was already given.</summary>
    private sealed class OpenBranch
    {
        private readonly Dictionary<string, HashSet<LexStage>> _stagesOf = new(StringComparer.OrdinalIgnoreCase);

        public Dictionary<string, List<string>> Flags { get; } = new(StringComparer.OrdinalIgnoreCase);
        public List<string> Args { get; } = [];
        public LexStage Stage { get; set; } = LexStage.Reader;

        /// <summary>The flags of the whole branch, each with the value it was first given.</summary>
        public Dictionary<string, string?> Given { get; } = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Notes <paramref name="flag"/> at <paramref name="stage"/>; false when that stage was already given it.</summary>
        public bool TakeOnceAt(LexStage stage, string flag)
        {
            if (!_stagesOf.TryGetValue(flag, out var stages)) _stagesOf[flag] = stages = [];
            return stages.Add(stage);
        }

        public void Add(string flag, string token, string? value)
        {
            if (!Flags.TryGetValue(flag, out var values)) Flags[flag] = values = [];
            values.Add(value ?? "true");
            Args.Add(token);
            if (value != null) Args.Add(value);
        }
    }

    private readonly FlagRegistry _registry;

    public PipelineLexer(FlagRegistry registry)
    {
        _registry = registry;
    }

    public ParsedPipeline Parse(string[] args)
    {
        var lineFlags = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        var branches = new List<BranchSpec>();

        var branch = new OpenBranch();

        // The global scalar flags of the line, each with the value it was first given.
        var seenGlobalScalars = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);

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
                    // The flag's arity decides, never the shape of the token: a dash-leading one
                    // ("-5", "-###-") is a value too, as in OptionBinder.BindCli.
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

                var state = new BranchSplitState(HasInput: branch.Flags.ContainsKey("--input"), HasFrom: branch.Flags.ContainsKey("--from"));
                if (BranchSplitDecision.Decide(state, def.Name) != SplitDecision.Stay)
                {
                    branches.Add(BuildBranch(branch));
                    branch = new OpenBranch();
                }

                // Stage transition — mirrors BuildBranch's writer/pipeline boundary detection:
                // first -o/--output opens the writer stage; the first exact-Pipeline flag opens
                // the transformer stage (only while still in the reader stage).
                if (def.Name == "--output")
                    branch.Stage = LexStage.Writer;
                else if (def.Stage == FlagStage.Pipeline && branch.Stage == LexStage.Reader)
                    branch.Stage = LexStage.Pipeline;

                // What the whole line gives: a global flag, and an engine control that stands before any branch is open.
                var noBranchYet = branches.Count == 0 && !state.HasInput && !state.HasFrom;
                if (def.Scope == FlagScope.Global || noBranchYet && EngineOverrideFlags.All.Contains(def.Name, StringComparer.OrdinalIgnoreCase))
                    lineFlags[def.Name] = value ?? "true";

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
                    if (branch.Given.TryGetValue(def.Name, out var first))
                        throw new InvalidOperationException(
                            $"Flag '{token}' is given twice in this branch"
                          + (def.ConsumesNextToken ? $": '{first}' and '{value}'. " : ". ")
                          + "It applies to the whole branch, whichever stage it is written in, so it is given once: "
                          + "-o opens the writer stage, not a new branch." + AliasListHint(def.Name));
                    branch.Given[def.Name] = value;
                }
                else if (def.Arity != FlagArity.Repeatable && !IsMultiInstanceOption(def) && !branch.TakeOnceAt(branch.Stage, def.Name))
                {
                    throw new InvalidOperationException(
                        $"Flag '{token}' appears more than once in the same branch stage ({branch.Stage.ToString().ToLowerInvariant()}). " +
                        "Each non-repeatable flag may appear once per stage: reader flags before transformers, " +
                        "writer flags after -o." + AliasListHint(def.Name));
                }

                branch.Add(def.Name, token, value);
            }
            else
            {
                if (token.StartsWith('-'))
                {
                    if (RetiredOptions.FlagRefusal(token) is { } retired) throw new InvalidOperationException(retired);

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
                    if (!branch.TakeOnceAt(branch.Stage, token))
                        throw new InvalidOperationException(
                            $"Flag '{token}' appears more than once in the same branch stage ({branch.Stage.ToString().ToLowerInvariant()}).");
                    branch.Add(token, token, value: null);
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
                    if (branch.Args.Count > 0 && !branch.Flags.ContainsKey("--from"))
                    {
                        branches.Add(BuildBranch(branch));
                        branch = new OpenBranch();
                    }
                    if (!branch.TakeOnceAt(LexStage.Pipeline, "--sql"))
                        throw new InvalidOperationException(
                            "SQL query provided more than once in the same branch: a positional query cannot be " +
                            "combined with --sql. Provide a single --sql \"<query>\".");
                    branch.Add("--sql", "--sql", token);
                }
            }
        }

        if (branch.Args.Count > 0)
            branches.Add(BuildBranch(branch));

        // Judged here, the one place that reads the whole line: a component's binder sees the tokens of its own stage,
        // and none of a line that runs a job file.
        var globals = MapGlobals(lineFlags);
        if (globals.StrictBindings && firstUnknownFlag != null)
            throw new InvalidOperationException(
                $"Unrecognized flag '{firstUnknownFlag}': no component and no command declares it. Check its spelling "
              + "(see 'dtpipe --help'), or leave --strict-bindings out to have unknown flags ignored.");

        foreach (var spec in branches)
        {
            if (globals.JobFile is { } jobFile) RejectBranchFlagsBesideAJobFile(spec, jobFile);
            RejectOrphanBranch(spec);
            RejectReaderFlagsWithoutAReader(spec);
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
              + $"that override the job ({string.Join(", ", EngineOverrideFlags.All)}) "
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

    private static GlobalOptions MapGlobals(Dictionary<string, object?> dict)
    {
        string? Value(string flag) => dict.GetValueOrDefault(flag)?.ToString();

        return new GlobalOptions
        {
            DryRunCount = GetDryRun(Value("--dry-run")),
            NoStats = dict.ContainsKey("--no-stats"),
            StrictBindings = dict.ContainsKey("--strict-bindings"),
            LogPath = Value("--log"),
            JobFile = Value("--job"),
            ExportJobFile = NamedFile("--export-job", Value("--export-job")),
            Session = Value("--session"),
            BindInput = Value("--bind-input"),
            BindOutput = Value("--bind-output"),
            BindCompression = Value("--bind-compression"),
            BindCompressionLevel = Value("--bind-compression-level"),
            EdgesOnly = dict.ContainsKey("--edges-only"),
            SchemaRefusal = NamedFile("--schema-refusal", Value("--schema-refusal")),
            CursorFrom = Value("--cursor-from"),
            Params = Value("--params"),
            LineFlags = dict
        };
    }

    // A row count of 1 or more: a value that is not one is refused rather than read as 1, which
    // would hide a typo and run a sample of a size nobody asked for.
    private static int GetDryRun(string? given)
    {
        if (given is null) return 0;
        if (int.TryParse(given, NumberStyles.None, CultureInfo.InvariantCulture, out var rows) && rows > 0) return rows;
        throw new InvalidOperationException($"Flag '--dry-run' takes a number of source rows, 1 or more, not '{given}'.");
    }

    private BranchSpec BuildBranch(OpenBranch branch)
    {
        var rawArgs = branch.Args;
        string? Last(string flag) => branch.Flags.GetValueOrDefault(flag)?[^1];
        List<string> Aliases(string flag) => [.. branch.Flags.GetValueOrDefault(flag, []).SelectMany(v => v.Split(',', StringSplitOptions.TrimEntries))];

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
            Input = Last("--input"),
            Output = Last("--output"),
            Alias = Last("--alias"),
            From = Aliases("--from"),
            Ref = Aliases("--ref"),

            ReaderArgs = readerArgs,
            PipelineArgs = pipelineArgs,
            WriterArgs = writerArgs,

            RawArgs = rawArgs.ToArray(),
            Flags = branch.Flags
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
