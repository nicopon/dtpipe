using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Expressions;
using DtPipe.Cli.Split;
using DtPipe.Configuration;
using DtPipe.Core.Security;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using DtPipe.Sessions;
using Microsoft.AspNetCore.Http;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Cli.Studio;

/// <summary>
/// Real run endpoints of the saved job: preparation (confirmation digest, staged/target preview), background execution
/// under the engine slot, status polling, and stop/cancellation.
/// </summary>
internal sealed class RunRoutes(
    WorkspaceSlot workspace,
    CoordinatorSlot coordinator,
    EngineSlot engineSlot,
    AgentSlot agentSlot,
    IStudioEngine engine,
    StudioDesignContext design,
    DebugRoutes debug,
    byte[] token)
{
    private readonly object _runLock = new();
    private RunState? _run;

    private sealed class RunState(string path, CancellationTokenSource cts)
    {
        public string Path { get; } = path;
        public CancellationTokenSource Cts { get; } = cts;
        public ConcurrentDictionary<string, string> Failures { get; } = new(StringComparer.Ordinal);
        public bool Running { get; set; } = true;
        public int? Code { get; set; }
        public bool StopRequested { get; set; }
        public string? Error { get; set; }
        public DateTimeOffset Started { get; } = DateTimeOffset.UtcNow;
        public DateTimeOffset? Finished { get; set; }
        public Task Task { get; set; } = Task.CompletedTask;

        /// <summary>What a staged run holds when it ends (<c>DebugView</c>), for the page to redraw its cards.</summary>
        public object? View { get; set; }
    }

    private sealed record RunRequest(string? Path, string? Hash, List<SampledBrick>? Bricks, string? Digest, bool? Debug = null, bool? Review = null, List<string>? Targets = null);

    private sealed record RunWrite(string Alias, bool Throwaway, string? Output, string? Block);

    private sealed record RunPlan(
        string Path, BrickSampling Sampling, IReadOnlyDictionary<string, string> Launch, IReadOnlyList<RunWrite> Writes, string Digest,
        bool Sample, StagedRun? Staged = null, DebugCut? Subset = null, IReadOnlyList<string>? Targets = null,
        IReadOnlyDictionary<string, string>? Parameters = null)
    {
        /// <summary>The job's text as the run reads it: the cut when the run is staged or chosen targets only, else the job whole.</summary>
        public DebugCut? Cut => Staged?.Cut ?? Subset;
    }

    /// <summary>
    /// A real run cut at the cards the person watches: the job to run, the levels it may read back, and what it
    /// tells the person before they confirm. <see cref="Drop"/> are the checkpoints the run no longer relies on. A
    /// <see cref="Review"/> stops every branch that writes just before its writer: <see cref="Holds"/> are those branches' ends,
    /// kept for the run and never pinned.
    /// </summary>
    private sealed record StagedRun(
        DebugPlan Plan, DebugRoutes.DebugState State, bool Review, List<DebugWatch> Holds, List<DebugWatch> Watch, List<DebugRoutes.HeldLevel> Keep, HashSet<string> Drop,
        DebugCut Cut, object Stages, object Held, int Discards, string Signature, bool Sample, IReadOnlySet<string>? Only = null);

    private StudioWorkspace CurrentWorkspace => workspace.Current;

    public bool RunInProgress
    {
        get { lock (_runLock) return _run is { Running: true }; }
    }

    public bool RunInProgressFor(string path)
    {
        var comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        lock (_runLock) return _run is { Running: true } r && string.Equals(r.Path, path, comparison);
    }

    public void ClearRun()
    {
        lock (_runLock) _run = null;
    }

    public void Register(StudioRouteTable routes)
    {
        routes.Map("POST", "/api/run/prepare", PrepareRunAsync);
        routes.Map("POST", "/api/run", StartRunAsync);
        routes.Map("GET", "/api/run", context => StudioHttp.JsonAsync(context, RunStatus()), RouteLocks.None);
        routes.Map("POST", "/api/run/stop", context =>
        {
            StopRun();
            context.Response.StatusCode = StatusCodes.Status202Accepted;
            return Task.CompletedTask;
        });
    }

    /// <summary>
    /// What a run of the saved job would do, or the refusal that says why it cannot: the job as saved
    /// (its hash is the page's), source bricks bound to rows from their node, every variable
    /// resolved. The digest binds the confirmation to this text and these values, by name. A job with a
    /// source brick reads <see cref="CoordinatorApi.MaxSampleRows"/> rows of it, so it is a sample: it is
    /// refused when any output is not a sink brick's throwaway file.
    /// </summary>
    private RunPlan PlanRun(RunRequest asked)
    {
        var path = design.JobPath(asked.Path) ?? throw new StudioRefusal(400, "Run a job saved in the folder: name its path.");
        var ws = CurrentWorkspace;
        var job = ws.Folder.ReadJob(path);
        if (asked.Hash is null || asked.Hash != job.Hash)
            throw new StudioRefusal(409, $"{path} is not the job saved last: save it, then run.");
        var sampling = design.RunnableHere(job.Text, asked.Bricks, "run");
        var launch = ws.Variables.LaunchEnvironment(path, sampling.Yaml);
        var parameters = ws.Variables.LaunchParameters(path, sampling.Yaml, sampling.Declared);
        var staged = asked.Debug == true || asked.Review == true;
        // A suspended run has its rows; any run but its continuation would write the job again and leave them to be written twice.
        if (!staged && debug.LoadDebug(debug.DebugKey(path, null)).Real)
            throw new StudioRefusal(409, "A real run is suspended before its outputs are written: write it or abandon it from the output steps first.");

        var writes = new List<RunWrite>();
        foreach (var (alias, branch) in JobYaml.Branches(JobYaml.Parse(sampling.Yaml)))
        {
            if (JobYaml.Scalar(branch, JobKeys.Output) is not { } output) continue;
            if (sampling.Sinks.Contains(alias)) { writes.Add(new RunWrite(alias, true, null, null)); continue; }
            // The writer's block as the file holds it, its options neither read nor judged, but for the
            // connection string, which is redacted as one before the block is text.
            var block = new YamlMappingNode { { JobKeys.Output, ConnectionStringSanitizer.Redact(output) } };
            foreach (var key in BranchSides.Write)
                if (branch.Children.TryGetValue(new YamlScalarNode(key), out var value)) block.Add(key, value);
            if (branch.Children.TryGetValue(new YamlScalarNode(JobKeys.ProviderOptions), out var options)) block.Add(JobKeys.ProviderOptions, options);
            writes.Add(new RunWrite(alias, false, ConnectionStringSanitizer.Redact(output), ConnectionStringSanitizer.Sanitize(JobYaml.Serialize(block))));
        }

        var sample = sampling.Sources.Count > 0;
        if (sample && writes.Where(w => !w.Throwaway).ToList() is { Count: > 0 } refused)
            throw new StudioRefusal(409,
                $"This job reads {string.Join(", ", sampling.Sources.Select(s => $"'{s.Alias}' ({s.Brick.Node}/{s.Brick.Id})"))}, "
                + $"a source brick: a run takes at most {CoordinatorApi.MaxSampleRows} rows of it, so it is a sample and writes nothing real. "
                + $"Refused outputs: {string.Join(", ", refused.Select(w => $"'{w.Alias}' → {ConnectionStringSanitizer.Redact(w.Output)}"))}. "
                + "Write them from a job that reads a source of its own, or make them sink bricks.");

        var only = ChosenTargets(asked.Targets, writes, sample);
        var stagedRun = staged ? Stage(asked, path, job.Text, sampling, launch, parameters, sample, only) : null;
        var subset = only is not null && stagedRun is null ? SubsetCut(sampling.Yaml, only, writes) : null;

        var material = new StringBuilder(job.Text).Append('\0');
        AppendValues(material, launch, parameters);
        foreach (var (alias, brick) in sampling.Sources.OrderBy(s => s.Alias, StringComparer.Ordinal))
        {
            material.Append("source-brick:").Append(alias).Append('=').Append(brick.Key).Append('\0');
            // The values its node reads the brick with are part of what the person confirmed, as the job's own are.
            foreach (var (name, value) in BrickValues(ws, path, sampling, brick).OrderBy(p => p.Key, StringComparer.Ordinal))
                material.Append("brick-value:").Append(alias).Append('.').Append(name).Append('=').Append(value).Append('\0');
        }
        foreach (var alias in sampling.Sinks.Order(StringComparer.Ordinal)) material.Append("throwaway:").Append(alias).Append('\0');
        if (stagedRun is not null) material.Append("staged:").Append(stagedRun.Signature).Append('\0');
        if (only is not null) material.Append("targets:").Append(string.Join(',', only.Order(StringComparer.OrdinalIgnoreCase))).Append('\0');
        var digest = Convert.ToHexStringLower(HMACSHA256.HashData(token, Encoding.UTF8.GetBytes(material.ToString())));
        return new RunPlan(path, sampling, launch, writes, digest, sample, stagedRun, subset, only?.Order(StringComparer.OrdinalIgnoreCase).ToList(), parameters);
    }

    /// <summary>The values chosen for the job at <paramref name="path"/> that the read of a source <paramref name="brick"/> is given.</summary>
    private static IReadOnlyDictionary<string, string> BrickValues(StudioWorkspace ws, string path, BrickSampling sampling, CatalogBrick brick) =>
        ws.Variables.BrickValues(path, sampling.Declared?.FirstOrDefault(d => d.Key == brick.Key));

    /// <summary>
    /// The saved job cut at the watchers it was left with, its levels judged against the text and the values it would
    /// run with, and the stages that would run, told before anything does. Pure: nothing leaves the session until
    /// the run starts. The levels of a real run are keyed to every row, never to a sample's bound.
    /// </summary>
    private StagedRun Stage(RunRequest asked, string path, string text, BrickSampling sampling, IReadOnlyDictionary<string, string> launch, IReadOnlyDictionary<string, string> parameters, bool sample, IReadOnlySet<string>? only = null)
    {
        var cutter = engine.Cutter;
        var key = debug.DebugKey(path, null);
        CurrentWorkspace.Local.CheckDebug(key);
        var review = asked.Review == true;
        var plan = sample
            ? DebugRoutes.PlanOf(cutter, text, CoordinatorApi.MaxSampleRows, debug.SampleSalt(path, text))
            : DebugRoutes.PlanOf(cutter, text, 0, RealSalt(text, launch, parameters));
        var state = debug.LoadDebug(key);
        if (state.Real && review)
            throw new StudioRefusal(409, "A real run is suspended before its outputs are written: write it or abandon it before reviewing another.");
        var (watch, keep, drop) = debug.Judge(state, plan, []);

        // A suspended run is continued whole or not at all: a target that holds nothing would be read from its source and written unreviewed.
        if (state.Real)
        {
            var missing = plan.Branches.Where(b => b.Writes && (only is null || only.Contains(b.Branch)) && !keep.Any(h => DebugRoutes.Same(h.Branch, b.Branch) && h.Level == b.Transformers)).Select(b => b.Branch).ToList();
            if (missing.Count > 0)
                throw new StudioRefusal(409, $"The suspended run does not hold the rows of every output ({string.Join(", ", missing)}): abandon it, then review again.");
        }

        DebugCut cut;
        try { cut = cutter.Cut(sampling.Yaml, watch, null, keep.Select(l => new DebugHeld(l.Branch, l.Level, l.Key)).ToList(), write: true, beforeWriters: review, only: only); }
        catch (InvalidOperationException ex) { throw new StudioRefusal(422, ShownFailure.Of(ex)); }
        if (only is not null) RefuseWritersOutside(cut, plan.Branches.Where(b => b.Writes).Select(b => b.Branch), only);
        var holds = review ? plan.Branches.Where(b => b.Writes && (only is null || only.Contains(b.Branch))).Select(b => new DebugWatch(b.Branch, DebugAt.End)).ToList() : [];

        var stages = JobFileParser.ParseContent(cut.Yaml, null, interpolate: false).Select(kv => new
        {
            branch = kv.Key.Split(DebugCutter.Mark, 2)[0],
            reads = kv.Value.FromCheckpoint is not null ? "its checkpoint"
                : kv.Value.Input is { Length: > 0 } input ? ConnectionStringSanitizer.Redact(input)
                : kv.Value.From,
            keeps = !string.IsNullOrEmpty(kv.Value.Checkpoint),
            writes = kv.Value.Output is { Length: > 0 } output && output != "null:" ? ConnectionStringSanitizer.Redact(output) : null,
        }).ToList();

        var store = debug.DebugStore();
        var held = keep.Select(h =>
        {
            var file = new FileInfo(store.PathFor(h.Key));
            var at = watch.FirstOrDefault(w => DebugRoutes.Same(w.Branch, h.Branch) && plan.Resolve(w) == h.Level);
            return new { branch = h.Branch, card = at?.Card, at = at is null ? null : DebugRoutes.AtName(at.At), bytes = file.Exists ? file.Length : 0L, readAt = file.Exists ? (DateTime?)file.LastWriteTimeUtc : null };
        }).ToList();

        var signature = string.Join('|', new[] { $"review={(review ? 1 : 0)}" }
            .Concat(watch.Select(w => $"w:{w.Branch}/{DebugRoutes.AtName(w.At)}").Order(StringComparer.Ordinal))
            .Concat(keep.Select(h => $"h:{h.Branch}/{h.Level}/{h.Key}").Order(StringComparer.Ordinal)));
        return new StagedRun(plan, state, review, holds, watch, keep, drop, cut, stages, held, state.Levels.Count - keep.Count, signature, sample, only);
    }

    /// <summary>Adds the values a run is launched with to what its digest is taken over, in the order of their names.</summary>
    private static void AppendValues(StringBuilder material, IReadOnlyDictionary<string, string> launch, IReadOnlyDictionary<string, string> parameters)
    {
        foreach (var (name, value) in launch.OrderBy(p => p.Key, StringComparer.Ordinal)) material.Append(name).Append('=').Append(value).Append('\0');
        foreach (var (name, value) in parameters.OrderBy(p => p.Key, StringComparer.Ordinal)) material.Append(ParameterValues.Scheme).Append(name).Append('=').Append(value).Append('\0');
    }

    /// <summary>What a held level was read with, hashed under the session's token: the launch values, the parameter values and the state files a cursor reads.</summary>
    private string RealSalt(string text, IReadOnlyDictionary<string, string> launch, IReadOnlyDictionary<string, string> parameters)
    {
        var material = new StringBuilder();
        AppendValues(material, launch, parameters);
        var states = Regex.Matches(text, @"cursor://([^|}\s""']+)").Select(m => m.Groups[1].Value)
            .Concat(Regex.Matches(text, @"^\s*state:\s*[""']?([^\s""']+)", RegexOptions.Multiline).Select(m => m.Groups[1].Value))
            .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal);
        foreach (var path in states)
        {
            string content;
            try { content = File.Exists(path) ? Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path))) : "-"; }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { content = "?"; }
            material.Append("state:").Append(path).Append('=').Append(content).Append('\0');
        }
        return Convert.ToHexStringLower(HMACSHA256.HashData(token, Encoding.UTF8.GetBytes(material.ToString())));
    }

    /// <summary>
    /// The targets a request chose, among the branches that write: null when it chose none or all of them, so a run that chooses
    /// everything is the job's own. A list that is empty, names a branch that does not write, or accompanies a run that writes
    /// nothing real is refused, never read as "all".
    /// </summary>
    private static HashSet<string>? ChosenTargets(List<string>? asked, IReadOnlyList<RunWrite> writes, bool sample)
    {
        if (asked is null) return null;
        if (sample) throw new StudioRefusal(409, "A run that reads a source brick writes nothing real: there is no output to choose.");
        if (asked.Count == 0) throw new StudioRefusal(400, "Choose at least one output to write.");
        var known = writes.Select(w => w.Alias).ToList();
        var unknown = asked.Where(a => !known.Contains(a, StringComparer.OrdinalIgnoreCase)).ToList();
        if (unknown.Count > 0)
            throw new StudioRefusal(400, $"The job has no output {string.Join(", ", unknown.Select(u => $"'{u}'"))}: it writes {string.Join(", ", known.Select(k => $"'{k}'"))}.");
        var chosen = known.Where(k => asked.Contains(k, StringComparer.OrdinalIgnoreCase)).ToHashSet(StringComparer.OrdinalIgnoreCase);
        return chosen.Count == known.Count ? null : chosen;
    }

    /// <summary>The job cut down to the chosen targets: what only the others need is left out, and none of them runs.</summary>
    private DebugCut SubsetCut(string yaml, IReadOnlySet<string> only, IReadOnlyList<RunWrite> writes)
    {
        DebugCut cut;
        try { cut = engine.Cutter.Cut(yaml, [], null, null, write: true, only: only); }
        catch (InvalidOperationException ex) { throw new StudioRefusal(422, ShownFailure.Of(ex)); }
        RefuseWritersOutside(cut, writes.Select(w => w.Alias), only);
        RefuseCursorsOthersRead(cut, engine.Cutter.Plan(yaml, 0), writes.Select(w => w.Alias), only);
        return cut;
    }

    /// <summary>
    /// A cut that still writes through a branch the person did not choose is refused: a chosen target that reads it pulls it in, and
    /// the choice would not hold. Read off the cut itself, whatever pulled the branch in.
    /// </summary>
    private static void RefuseWritersOutside(DebugCut cut, IEnumerable<string> writers, IReadOnlySet<string> only)
    {
        var writing = writers.ToHashSet(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, piece) in JobFileParser.ParseContent(cut.Yaml, null, interpolate: false))
        {
            var branch = name.Split(DebugCutter.Mark, 2)[0];
            if (only.Contains(branch) || !writing.Contains(branch)) continue;
            if (piece.Output is { Length: > 0 } output && output != "null:")
                throw new StudioRefusal(409, $"'{branch}' writes, and an output you chose reads it: choose it too, or leave both out.");
        }
    }

    /// <summary>
    /// A cursor that a target left out also reads is refused: the run would move it past rows that target never received, and its
    /// next incremental run would skip them with an exit code of 0. Read off the cut, over everything downstream of the cursor.
    /// </summary>
    private static void RefuseCursorsOthersRead(DebugCut cut, DebugPlan plan, IEnumerable<string> writers, IReadOnlySet<string> only)
    {
        var left = writers.Where(w => !only.Contains(w)).ToList();
        foreach (var (name, piece) in JobFileParser.ParseContent(cut.Yaml, null, interpolate: false))
        {
            if (piece.Cursor is not { Length: > 0 } && piece.State is not { Length: > 0 }) continue;
            var branch = name.Split(DebugCutter.Mark, 2)[0];
            var downstream = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var pending = new Stack<string>([branch]);
            while (pending.Count > 0)
                if (plan.Readers.TryGetValue(pending.Pop(), out var readers))
                    foreach (var reader in readers.Where(downstream.Add)) pending.Push(reader);
            var reading = left.Where(downstream.Contains).ToList();
            if (reading.Count > 0)
                throw new StudioRefusal(409, $"'{branch}' keeps a cursor that {string.Join(", ", reading.Select(r => $"'{r}'"))} also reads: writing without it would move the cursor past rows it never received. Choose it too, or leave the cursor out.");
        }
    }

    /// <summary>Rows held before a writer that the run just done did not write: its target was not chosen.</summary>
    private static bool WaitsForWriter(StagedRun staged, DebugRoutes.HeldLevel held) =>
        staged.Only is { } only && !only.Contains(held.Branch)
        && staged.Plan.Branches.Any(b => b.Writes && DebugRoutes.Same(b.Branch, held.Branch) && b.Transformers == held.Level);

    private async Task PrepareRunAsync(HttpContext context)
    {
        var plan = PlanRun(await StudioHttp.BodyAsync<RunRequest>(context));
        await StudioHttp.JsonAsync(context, new
        {
            digest = plan.Digest,
            writes = plan.Writes,
            targets = plan.Targets,
            sample = plan.Sample,
            sampleRows = plan.Sample ? CoordinatorApi.MaxSampleRows : (int?)null,
            staged = plan.Staged is not { } staged ? null : new
            {
                stages = staged.Stages,
                held = staged.Held,
                discards = staged.Discards,
                holds = staged.Holds.Select(h => h.Branch),
                writesNow = !staged.Review,
            },
        });
    }

    private async Task StartRunAsync(HttpContext context)
    {
        var asked = await StudioHttp.BodyAsync<RunRequest>(context);
        var plan = PlanRun(asked);
        const string Changed = "The job or the values it launches with changed since you confirmed: confirm what it writes again.";
        if (asked.Digest != plan.Digest) throw new StudioRefusal(409, Changed);
        if (agentSlot.Current?.Busy == true) throw new StudioRefusal(409, "The agent's turn is running: stop it, or wait for it, before running.");
        var lease = engineSlot.Take("A run");

        var files = new List<string>();
        try
        {
            // What the levels hold may have moved while the slot was awaited: the confirmation is of what is held now.
            if (plan.Staged is not null)
            {
                plan = PlanRun(asked);
                if (asked.Digest != plan.Digest) throw new StudioRefusal(409, Changed);
            }
            var local = CurrentWorkspace.Local;
            // A source brick reads its rows from its node through the coordinator; a sink brick is written to a throwaway file here, never to its node.
            var inputs = new List<string>();
            foreach (var (alias, brick) in plan.Sampling.Sources)
            {
                if (plan.Cut?.Dropped.Contains(alias) == true) continue;
                if (plan.Cut?.Unread.Contains(alias) == true) continue;
                byte[] arrow;
                try { arrow = await (coordinator.Current ?? throw new StudioRefusal(409, StudioHttp.NoCoordinator)).SampleAsync(brick.Node, brick.Id, CoordinatorApi.MaxSampleRows, context.RequestAborted, BrickValues(CurrentWorkspace, plan.Path, plan.Sampling, brick)); }
                catch (CoordinatorLinkException ex) { throw new StudioRefusal(502, $"'{alias}': {ex.Message}"); }
                files.Add(local.SampleFile(arrow));
                inputs.Add($"{alias}={BrickSampling.Bindable(files[^1])}");
            }
            var outputs = new List<string>();
            foreach (var alias in plan.Sampling.Sinks)
            {
                if (plan.Cut?.Dropped.Contains(alias) == true) continue;
                // A review ends every branch before its writer: the sink's output is gone from the cut, so nothing is left to bind.
                if (plan.Staged?.Review == true) continue;
                files.Add(local.SampleFile(null));
                outputs.Add($"{alias}={BrickSampling.Bindable(files[^1])}");
            }
            var bindings = new StudioBindings(inputs.Count > 0 ? string.Join(',', inputs) : null, outputs.Count > 0 ? string.Join(',', outputs) : null);
            if (plan.Staged is { } staged)
            {
                // The session keeps what the cut relies on, and nothing else: a run of every row is not a sample's.
                var store = debug.DebugStore();
                foreach (var gone in staged.Drop) DebugRoutes.ForgetCheckpoint(store, gone);
                staged.State.Watch = staged.Watch;
                staged.State.Levels = staged.Keep;
                staged.State.Real = !plan.Sample && staged.Keep.Count > 0;
                debug.SaveDebug(debug.DebugKey(plan.Path, null), staged.State);
            }
            var state = new RunState(plan.Path, new CancellationTokenSource());
            lock (_runLock) _run = state;
            state.Task = Task.Run(() => RunAsync(plan, bindings, state, files, lease));
        }
        catch
        {
            foreach (var file in files) File.Delete(file);
            lease.Dispose();
            throw;
        }
        context.Response.StatusCode = StatusCodes.Status202Accepted;
        await StudioHttp.JsonAsync(context, new { started = true });
    }

    private async Task RunAsync(RunPlan plan, StudioBindings bindings, RunState state, List<string> files, OneShotLease lease)
    {
        var code = 1;
        string? error = null;
        IReadOnlyDictionary<string, string> checkpoints = new Dictionary<string, string>();
        try
        {
            // Armed inside the task, for this run's call chain alone; the environment is never written.
            using var armed = LaunchValues.Arm(plan.Launch);
            using var parametersArmed = ParameterOverride.Arm(plan.Parameters);
            using var quiet = NonInteractiveGuard.Suppress();
            var outcome = await engine.RunAsync(plan.Cut?.Yaml ?? plan.Sampling.Yaml, bindings, state.Cts.Token);
            code = outcome.ExitCode;
            checkpoints = outcome.Checkpoints;
            foreach (var (alias, reason) in outcome.Failures) state.Failures[alias] = ConnectionStringSanitizer.Sanitize(ShownFailure.Of(reason));
            // The engine answers a fault and a cancellation alike as a fault: a stop asked decides the verdict below.
            if (outcome.Fault is not null && outcome.Fault is not OperationCanceledException)
                error = StudioHttp.Shown(outcome.Fault);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) { error = StudioHttp.Shown(ex); }
        finally
        {
            foreach (var file in files) { try { File.Delete(file); } catch (IOException) { } }
            // What the run kept is settled before it reads as finished: the page redraws its cards from it.
            if (plan.Staged is { } staged)
            {
                bool stopped;
                lock (_runLock) stopped = state.StopRequested;
                try { state.View = await FinishStagedAsync(plan.Path, staged, checkpoints, stopped ? StudioServer.Stopped : code); }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    error ??= "The checkpoints of this run could not be settled: " + StudioHttp.Shown(ex);
                }
            }
            lock (_runLock)
            {
                // A stop asked while the run had not finished is its verdict, whatever the engine returned:
                // a linear job throws on cancellation and a DAG answers 1, and neither may read as success.
                state.Code = state.StopRequested ? StudioServer.Stopped : code;
                if (state.StopRequested) error = null;
                state.Error = error;
                state.Running = false;
                state.Finished = DateTimeOffset.UtcNow;
            }
            lease.Dispose();
        }
    }

    /// <summary>
    /// Settles what a staged run kept. A run that reached the end of the job and wrote it consumes the levels that fed it:
    /// they are a snapshot of one moment, and the next run reads the source again. A run that stopped, failed or was
    /// stopped keeps what it completed, suspended until it is continued or abandoned.
    /// </summary>
    private async Task<object> FinishStagedAsync(string path, StagedRun staged, IReadOnlyDictionary<string, string> keys, int code)
    {
        var key = debug.DebugKey(path, null);
        var state = staged.State;
        // The ends a review held are kept for this run and are no pin: they leave the watchers before the state is saved.
        var pins = state.Watch;
        state.Watch = pins.Concat(staged.Holds.Where(h => !pins.Any(p => DebugRoutes.Same(p.Branch, h.Branch) && p.At == h.At))).ToList();
        debug.Keep(key, state, staged.Plan, staged.Cut, keys);
        state.Watch = pins;
        if (code == 0 && !staged.Review && !staged.Sample)
        {
            var store = debug.DebugStore();
            // A target the run did not write keeps its held rows.
            foreach (var held in state.Levels.Where(h => !WaitsForWriter(staged, h)).ToList())
            {
                DebugRoutes.ForgetCheckpoint(store, held.Key);
                state.Levels.Remove(held);
            }
        }
        state.Real = !staged.Sample && state.Levels.Count > 0;
        if (staged.Review)
        {
            // Nothing on disk says how many rows a level holds, and the page tells the person how many wait: counted once, here.
            var store = debug.DebugStore();
            for (var i = 0; i < state.Levels.Count; i++)
            {
                var held = state.Levels[i];
                if (staged.Plan.Branches.Any(b => b.Writes && DebugRoutes.Same(b.Branch, held.Branch) && b.Transformers == held.Level))
                    state.Levels[i] = held with { Rows = await CountRowsAsync(store, held.Key) };
            }
        }
        debug.SaveDebug(key, state);
        return debug.DebugView(staged.Plan, state, staged.Cut.Pieces);
    }

    private static async Task<long?> CountRowsAsync(CheckpointStore store, string key)
    {
        long rows = 0;
        try
        {
            await foreach (var batch in store.ReadAsync(key))
                using (batch) rows += batch.Length;
        }
        // The count only feeds the display, and this runs before the engine slot is released: whatever a checkpoint throws, it is unknown.
        catch (Exception) { return null; }
        return rows;
    }

    private object RunStatus()
    {
        lock (_runLock)
        {
            if (_run is not { } run) return new { running = false, started = false };
            return new
            {
                started = true,
                running = run.Running,
                path = run.Path,
                code = run.Code,
                stopRequested = run.StopRequested,
                error = run.Error,
                failures = run.Failures.ToDictionary(f => f.Key, f => ConnectionStringSanitizer.Sanitize(f.Value)),
                startedAt = run.Started,
                finishedAt = run.Finished,
                view = run.View,
            };
        }
    }

    private void StopRun()
    {
        RunState run;
        lock (_runLock)
        {
            if (_run is not { Running: true } current) throw new StudioRefusal(409, "No run is running.");
            run = current;
            run.StopRequested = true;
        }
        run.Cts.Cancel();
    }

    public async Task StopRunAndWaitAsync()
    {
        RunState? run;
        lock (_runLock)
        {
            run = _run is { Running: true } current ? current : null;
            if (run is not null) run.StopRequested = true;
        }
        if (run is null) return;
        run.Cts.Cancel();
        await Task.WhenAny(run.Task, Task.Delay(TimeSpan.FromSeconds(15)));
    }
}
