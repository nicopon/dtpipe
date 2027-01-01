using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Microsoft.Extensions.Logging;
using YamlDotNet.RepresentationModel;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// The bricks this node offers. It reads its own databases through the dtpipe binary, with the
/// environment its fragments inherit: a source's schema, a preview
/// and a sample come from a bounded read, asked for, a source's verdict on its pinned contract from that read and
/// <c>dtpipe contract diff</c>, a sink's verdict on a contract from <c>dtpipe contract check</c>.
/// The coordinator never opens a brick's database for this. <paramref name="servesText"/> is the host's own setting
/// (<see cref="DtPipeNodeOptions.ServeBrickText"/>): only with it does a brick's text leave the node (<see cref="TextOf"/>).
/// </summary>
internal sealed class BrickHost(
    string node, IReadOnlyList<BrickDeclaration> declared, DtPipeCommand dtpipe, ILogger logger, bool servesText = false,
    int maxReads = DtPipeNodeOptions.DefaultMaxBrickReads, TimeSpan? readBound = null)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// How long a read has, from the moment it arrives, to wait for a place and to run: under the 40 s the coordinator gives a
    /// question, so the coordinator hears this node's refusal rather than its own silence.
    /// </summary>
    internal static readonly TimeSpan ReadBound = TimeSpan.FromSeconds(35);

    private readonly SemaphoreSlim _reads = new(maxReads);
    private readonly TimeSpan _readBound = readBound ?? ReadBound;
    private volatile bool _stopping;

    /// <summary>A read that has no answer: its call fails, and the coordinator asks another replica.</summary>
    internal sealed class NoAnswerException(string message) : Exception(message);

    /// <summary>
    /// The host is stopping: no read is answered any more, and each one in flight fails its call. What stops the host may end its dtpipe
    /// children too, and the failure such a read would report is not the brick's.
    /// </summary>
    public void Stop() => _stopping = true;

    /// <summary>
    /// A dtpipe command of a read, within what is left before <paramref name="deadline"/>. One that was told to stop leaves the read without
    /// an answer: a container that stops signals its processes in no order, so the child may end before the host knows that it is stopping.
    /// </summary>
    private async Task<DtPipeCommandResult> RunAsync(string[] args, DateTimeOffset deadline, IReadOnlyDictionary<string, string>? childEnvironment = null)
    {
        var result = await dtpipe.RunAsync(args, CancellationToken.None, Left(deadline), childEnvironment: childEnvironment);
        return result.ToldToStop ? throw new NoAnswerException($"{node}: dtpipe was told to stop during the read (exit code {result.ExitCode}).") : result;
    }

    /// <summary>
    /// Runs <paramref name="read"/> once one of the <see cref="DtPipeNodeOptions.MaxBrickReads"/> places is free, with the deadline
    /// its caller's arrival fixed: the wait for a place is part of the bound, never added to it. A read with no place, or too little
    /// time left to start a child, is <paramref name="refused"/> by this node's name. Only the public reads pass here: one that
    /// calls another (a source's preview or check reads its sample) takes its place once, or a bound of 1 would wait on itself.
    /// Throws <see cref="NoAnswerException"/> once the host is stopping (<see cref="Stop"/>), or when the dtpipe of the read was told to stop.
    /// </summary>
    private async Task<T> GateAsync<T>(Func<DateTimeOffset, Task<T>> read, Func<string, T> refused)
    {
        var answer = await PlacedAsync(read, refused);
        return _stopping ? throw new NoAnswerException($"{node} is stopping: it answers no read.") : answer;
    }

    private async Task<T> PlacedAsync<T>(Func<DateTimeOffset, Task<T>> read, Func<string, T> refused)
    {
        var deadline = DateTimeOffset.UtcNow + _readBound;
        var worth = TimeSpan.FromTicks(Math.Min(TimeSpan.FromSeconds(1).Ticks, _readBound.Ticks / 4));
        var wait = deadline - DateTimeOffset.UtcNow;
        var taken = await _reads.WaitAsync(wait > TimeSpan.Zero ? wait : TimeSpan.Zero);
        if (taken && deadline - DateTimeOffset.UtcNow < worth)
        {
            _reads.Release();
            taken = false;
        }
        if (!taken)
        {
            logger.LogWarning("A brick read was refused: {Reads} are in progress, the most MaxBrickReads allows", maxReads);
            return refused($"{node}: {maxReads} brick read(s) in progress, the most MaxBrickReads allows.");
        }
        try
        {
            return await read(deadline);
        }
        finally
        {
            _reads.Release();
        }
    }

    /// <summary>The time a child may take before <paramref name="deadline"/>; a deadline that has passed is a timeout, and starts none.</summary>
    private static TimeSpan Left(DateTimeOffset deadline) =>
        deadline - DateTimeOffset.UtcNow is { } left && left > TimeSpan.Zero
            ? left
            : throw new TimeoutException("The read ran out of its bound before dtpipe could be started.");

    /// <summary>
    /// A brick the node offers: what the owner declared, text included, which leaves the node only through <see cref="TextOf"/>, and
    /// what is announced of it.
    /// </summary>
    private sealed record Offered(BrickDeclaration Declaration, BrickInfo Announced);

    private IReadOnlyList<Offered> _offered = [];

    /// <summary>
    /// What the node announces: each brick as the coordinator needs it and nothing more (no text, no schema), with the
    /// version its text gives and what it does with a cursor (the column a sink tracks, the default a source reads).
    /// </summary>
    public IReadOnlyList<BrickInfo> Bricks { get; private set; } = [];

    /// <summary>
    /// A copy of the branch of the brick <paramref name="id"/> as its owner declared it, or <c>null</c> when none of that kind is
    /// offered: the caller may change it.
    /// </summary>
    public YamlMappingNode? DeclaredBranch(string id, BrickKind kind) =>
        _offered.FirstOrDefault(o => o.Announced.Id == id && o.Announced.Kind == kind) is { } offered
            ? JobYaml.CloneBranch(offered.Declaration.Branch)
            : null;

    /// <summary>The version of the brick <paramref name="id"/> as the node declares it, the one it announces.</summary>
    public string? DeclaredVersion(string id, BrickKind kind) => FragmentJob.VersionsOver(Bricks)(id, kind);

    /// <summary>What every offered brick is, for <see cref="BrickRules"/>; set once with <see cref="Bricks"/>.</summary>
    public IReadOnlyList<BrickForm> Forms { get; private set; } = [];

    /// <summary>
    /// Reads the declarations. A source's schema is not read here: it needs the database, and the coordinator asks for it
    /// when a person looks at the brick (<see cref="PreviewAsync"/>), so a node that starts reads no data. When a brick carries
    /// steps, the dtpipe that would run them is asked once which of its transformers are declarative, unless
    /// <paramref name="traits"/> already says it.
    /// </summary>
    public async Task InspectAsync(CancellationToken ct, TransformerTraits? traits = null)
    {
        if (traits is null && declared.Any(b => BrickRules.HasSteps(b.Branch))) traits = await dtpipe.TransformersAsync(ct);
        var offered = new List<Offered>();
        foreach (var brick in declared)
        {
            // A brick this node would refuse to run must not be offered: the designer would place it here.
            if (BrickRules.DeclaredRefusal(brick.Id, brick.Branch, traits) is { } refusal)
            {
                logger.LogWarning("Brick {Brick} is not offered: {Reason}", brick.Id, refusal);
                continue;
            }
            var version = BrickRules.VersionOf(brick.Kind, brick.Branch);
            // The declaration whole, enum values included: the coordinator judges a run's values by it. A brick that declares none
            // announces none, and its form and version are what they were.
            var (declarations, _) = ParameterValues.Read(brick.Id, brick.Branch);
            IReadOnlyList<ParameterInfo>? parameters = declarations.Count == 0 ? null : declarations.Select(ParameterInfo.Of).ToList();
            offered.Add(new Offered(brick, new BrickInfo(
                brick.Id, brick.Kind, brick.Title, brick.Description ?? "", version, parameters, BrickRules.CursorOf(brick.Kind, brick.Branch))));
        }
        _offered = offered;
        Bricks = offered.Select(o => o.Announced).ToList();
        Forms = offered.Select(o => BrickRules.Declared(o.Declaration.Kind, o.Declaration.Branch)).ToList();
    }

    /// <summary>
    /// The text of the offered brick <paramref name="id"/>: its declared branch written by <see cref="JobYaml.Serialize(YamlMappingNode)"/>,
    /// the tree its announced version hashes, so <see cref="BrickRules.VersionOf"/> over the text read back gives that version. It carries
    /// no comment, since the tree holds none, and a brick this node does not offer has no text to send. Without
    /// <see cref="DtPipeNodeOptions.ServeBrickText"/> the request is refused by the node's name and logged; the text never enters a log.
    /// </summary>
    public BrickText TextOf(string id)
    {
        if (!servesText)
        {
            logger.LogWarning("The coordinator asked for the text of brick {Brick}, which this host does not send: ServeBrickText is off in its configuration", id);
            return new BrickText(null, $"{node} does not send the text of its bricks: its host does not enable it (ServeBrickText). The text stays on the node.");
        }
        if (_offered.FirstOrDefault(o => o.Announced.Id == id) is not { } offered) return new BrickText(null, $"{node} offers no brick '{id}'.");
        logger.LogInformation("Sent the text of brick {Brick} to the coordinator", id);
        return new BrickText(JobYaml.Serialize(offered.Declaration.Branch), null);
    }

    /// <summary>
    /// A source's first rows, as its declared branch reads them, or what a sink's table holds now. A parameter of the brick takes
    /// the value <paramref name="values"/> give it, else its default; the node judges them against its own declaration of the brick
    /// (<see cref="FragmentParameters.Refusal(string, IReadOnlyList{ParameterDeclaration}, IReadOnlyDictionary{string, string}?)"/>) and
    /// reads nothing when one is refused.
    /// </summary>
    public Task<BrickPreview> PreviewAsync(string id, int rows, IReadOnlyDictionary<string, string>? values = null) =>
        GateAsync(deadline => PreviewCoreAsync(id, rows, values, deadline), error => new BrickPreview(null, error));

    private async Task<BrickPreview> PreviewCoreAsync(string id, int rows, IReadOnlyDictionary<string, string>? values, DateTimeOffset deadline)
    {
        var brick = declared.FirstOrDefault(b => b.Id == id);
        if (brick is null) return new BrickPreview(null, $"{node} offers no brick '{id}'.");
        if (brick.Kind == BrickKind.Source) return await PreviewSourceAsync(id, rows, values, deadline);
        try
        {
            var input = JobYaml.Scalar(brick.Branch, JobKeys.Output) ?? throw new InvalidOperationException("The sink names no output.");
            var table = ProviderOption(brick.Branch, "-writer", "table") ?? throw new InvalidOperationException("The sink names no table.");
            // The command line below declares nothing, so a parameter of the brick is given its value here, by the one rule: the value
            // asked for, else the default. A value the brick's declaration refuses, or a parameter with neither, is refused by name
            // before anything is read.
            var (declarations, declared) = ParameterValues.Read(id, brick.Branch);
            if (declared is not null) return new BrickPreview(null, declared);
            if (FragmentParameters.Refusal(id, declarations, values) is { } refused) return new BrickPreview(null, $"{node}: {refused}");
            string? refusal;
            (input, refusal) = ParameterValues.Substitute(input, declarations, values);
            if (refusal is not null) return new BrickPreview(null, $"{node}: the output of '{id}': {refusal}");
            (table, refusal) = ParameterValues.Substitute(table, declarations, values);
            if (refusal is not null) return new BrickPreview(null, $"{node}: the table of '{id}': {refusal}");
            var result = await RunAsync(
                ["--input", input, "--query", $"SELECT * FROM {table}", "--limit", rows.ToString(), "--output", "csv:-", "--no-stats"], deadline);
            return result.Succeeded ? new BrickPreview(result.Stdout, null) : new BrickPreview(null, result.Diagnostic);
        }
        catch (Exception ex) when (ex is not NoAnswerException)
        {
            return new BrickPreview(null, ex.Message);
        }
    }

    /// <summary>
    /// A source brick's preview is its sample: the declared branch run to <c>arrow:-</c> with all its
    /// options, bounded like a sample. The types and the values are then read from those same bytes, the
    /// types by <c>dtpipe inspect</c> and the values as CSV, so a column's type is the Arrow's own.
    /// </summary>
    private async Task<BrickPreview> PreviewSourceAsync(string id, int rows, IReadOnlyDictionary<string, string>? values, DateTimeOffset deadline)
    {
        var sample = await SampleCoreAsync(id, rows, values, deadline);
        if (sample.Arrow is not { } arrow) return new BrickPreview(null, sample.Error);
        var dir = Path.Combine(dtpipe.WorkingDirectory, "bricks", Guid.NewGuid().ToString("N"));
        try
        {
            Directory.CreateDirectory(dir);
            var file = Path.Combine(dir, "preview.arrows");
            await File.WriteAllBytesAsync(file, arrow);
            var types = await RunAsync(["inspect", "--input", "arrow:" + file, "--format", "json"], deadline);
            if (!types.Succeeded) return new BrickPreview(null, types.Diagnostic);
            var read = await RunAsync(["--input", "arrow:" + file, "--output", "csv:-", "--no-stats"], deadline);
            return read.Succeeded
                ? new BrickPreview(read.Stdout, null, JsonSerializer.Deserialize<List<BrickColumn>>(types.Stdout, Json))
                : new BrickPreview(null, read.Diagnostic);
        }
        catch (Exception ex) when (ex is not NoAnswerException)
        {
            return new BrickPreview(null, ex.Message);
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>
    /// A source brick's first rows, read by the brick's own branch sent to <c>arrow:-</c>, exactly as
    /// its fragment sends the runner: the same reader and writer, so the coordinator checks a job
    /// against the schema the runner will receive. A real read bounded by <c>--limit</c>, like a
    /// preview, not a sample run: the source-side guarantees of <c>--dry-run</c> do not apply. The schema
    /// contract that read produced comes with it. The values of <paramref name="values"/> go to the child alone, as
    /// <see cref="ParameterValues.Variable"/>, after the node has judged them against its own declaration of the brick; one it
    /// refuses starts no child. Without values the child reads the defaults.
    /// </summary>
    public Task<BrickSample> SampleAsync(string id, int rows, IReadOnlyDictionary<string, string>? values = null) =>
        GateAsync(deadline => SampleCoreAsync(id, rows, values, deadline), error => new BrickSample(null, error));

    private async Task<BrickSample> SampleCoreAsync(string id, int rows, IReadOnlyDictionary<string, string>? values, DateTimeOffset deadline)
    {
        var brick = _offered.FirstOrDefault(o => o.Announced.Id == id && o.Announced.Kind == BrickKind.Source)?.Declaration;
        if (brick is null) return new BrickSample(null, $"{node} offers no source brick '{id}'.");
        try
        {
            var (declarations, _) = ParameterValues.Read(id, brick.Branch);
            if (FragmentParameters.Refusal(id, declarations, values) is { } refused) return new BrickSample(null, $"{node}: {refused}");
            IReadOnlyDictionary<string, string>? childEnvironment = values is { Count: > 0 }
                ? new Dictionary<string, string> { [ParameterValues.Variable] = FragmentParameters.Text(values) }
                : null;
            var (result, contract) = await RunBranchAsync(brick, JobKeys.Output, new Dictionary<string, string>(),
                job => ["--job", job, "--limit", rows.ToString(), "--no-stats"], deadline, saveContract: true, childEnvironment);
            if (!result.Succeeded) return new BrickSample(null, result.Diagnostic);
            return result.Output.Length > NodeChannel.MaxSampleBytes
                ? new BrickSample(null, $"{node}: the first {rows} row(s) of '{id}' take {result.Output.Length:N0} bytes, over the {NodeChannel.MaxSampleBytes:N0} a sample may.")
                : new BrickSample(result.Output, null, contract);
        }
        catch (Exception ex) when (ex is not NoAnswerException)
        {
            return new BrickSample(null, ex.Message);
        }
    }

    /// <summary>
    /// The contract a source brick produces now, by a sample run of its own branch (<c>--dry-run 1</c>): the source-side guarantees
    /// of the sample mode apply, since an observation is read again and again with nobody looking. A brick that mode refuses is not
    /// read, and said so apart from a source that fails; a source that shows no column has no contract, which is no error.
    /// </summary>
    public Task<BrickObservation> ObserveAsync(string id) =>
        GateAsync(deadline => ObserveCoreAsync(id, deadline), error => new BrickObservation(null, error, TimedOut: true));

    private async Task<BrickObservation> ObserveCoreAsync(string id, DateTimeOffset deadline)
    {
        var brick = _offered.FirstOrDefault(o => o.Announced.Id == id && o.Announced.Kind == BrickKind.Source)?.Declaration;
        if (brick is null) return new BrickObservation(null, $"{node} offers no source brick '{id}'.");
        try
        {
            var (result, contract) = await RunBranchAsync(brick, JobKeys.Output, new Dictionary<string, string>(),
                job => ["--job", job, "--dry-run", "1", "--no-stats"], deadline, saveContract: true);
            if (result.Succeeded) return new BrickObservation(contract, null);
            // The whole cause: a person reads it in a health report, where the last lines of a wrapped message would lack its subject.
            var cause = ShownFailure.OfConsole(result.Stderr) is { Length: > 0 } shown ? shown : result.Diagnostic;
            return cause.Contains(SampleModeRefusal.Text, StringComparison.Ordinal)
                ? new BrickObservation(null, null, cause)
                : new BrickObservation(null, cause);
        }
        catch (Exception ex) when (ex is not NoAnswerException)
        {
            return new BrickObservation(null, ex.Message, TimedOut: ex is TimeoutException);
        }
    }

    /// <summary>
    /// Whether a source brick still produces what a binding was checked against: its sample is read as <see cref="SampleAsync"/>
    /// reads it, and the contract it produces is judged against <paramref name="pinnedContract"/> by its structure
    /// (<c>dtpipe contract diff</c>), an equal hash sparing the comparison. <c>contract</c> accepts the same structure;
    /// <c>compatible</c> also a different one that still satisfies the pinned one's consumers. A sample or a comparison that fails is
    /// <see cref="SourceVerdicts.Unread"/>, never a verdict.
    /// </summary>
    public Task<SourceCheck> CheckSourceAsync(string id, string pinnedContract, string mode) =>
        GateAsync(deadline => CheckSourceCoreAsync(id, pinnedContract, mode, deadline), error => new SourceCheck(SourceVerdicts.Unread, error, TimedOut: true));

    private async Task<SourceCheck> CheckSourceCoreAsync(string id, string pinnedContract, string mode, DateTimeOffset deadline)
    {
        if (mode is not (BindingModes.Contract or BindingModes.Compatible))
            return new SourceCheck(SourceVerdicts.Unread, $"A source is checked in mode '{BindingModes.Contract}' or '{BindingModes.Compatible}', not '{mode}'.");
        try
        {
            var sample = await SampleCoreAsync(id, 1, null, deadline);
            // A sample says why it failed in words alone: past the deadline, it was the time.
            if (sample.Arrow is null) return new SourceCheck(SourceVerdicts.Unread, sample.Error ?? $"{node} sent no sample of '{id}'.", DateTimeOffset.UtcNow >= deadline);
            if (sample.Contract is null) return new SourceCheck(SourceVerdicts.Unread, $"{node} captured no contract of '{id}'.");
            var (pinned, now) = (BindingPin.HashOf(pinnedContract), BindingPin.HashOf(sample.Contract));
            if (pinned is null || now is null) return new SourceCheck(SourceVerdicts.Unread, "A contract has no hash.");
            if (pinned == now) return new SourceCheck(SourceVerdicts.Same, "");

            var (compatible, report) = await DiffAsync(pinnedContract, sample.Contract, deadline);
            if (compatible is null) return new SourceCheck(SourceVerdicts.Unread, report);
            if (compatible.Value && report.Length == 0) return new SourceCheck(SourceVerdicts.Same, "");
            if (mode == BindingModes.Contract)
                return new SourceCheck(SourceVerdicts.Breaking, $"Its contract is no longer the pinned one ({pinned[..12]} → {now[..12]}).\n{report}".TrimEnd());
            return new SourceCheck(compatible.Value ? SourceVerdicts.Compatible : SourceVerdicts.Breaking, report);
        }
        catch (Exception ex) when (ex is not NoAnswerException)
        {
            return new SourceCheck(SourceVerdicts.Unread, ex.Message, TimedOut: ex is TimeoutException);
        }
    }

    /// <summary>What to do when a column announced as nullable never holds a null: a step says so, the brick's own or one of the pipeline's.</summary>
    private const string NotNullRemedy = " (a column that never holds one is declared with a not-null step, in the brick or in the pipeline)";

    /// <summary>
    /// <c>dtpipe contract diff --json</c>: whether <paramref name="now"/> still satisfies the consumers of <paramref name="pinned"/>
    /// and the changes that say why, none when the two have one structure, or <c>null</c> when dtpipe answered nothing readable. Its
    /// exit code is not read: a command that fails exits as one that finds a break.
    /// </summary>
    private async Task<(bool? Compatible, string Report)> DiffAsync(string pinned, string now, DateTimeOffset deadline)
    {
        var dir = Path.Combine(dtpipe.WorkingDirectory, "bricks", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var (old, current) = (Path.Combine(dir, "pinned.contract.json"), Path.Combine(dir, "now.contract.json"));
            await File.WriteAllTextAsync(old, pinned);
            await File.WriteAllTextAsync(current, now);
            var result = await RunAsync(["contract", "diff", "--json", old, current], deadline);
            try
            {
                using var document = JsonDocument.Parse(result.Stdout);
                var root = document.RootElement;
                if (!root.TryGetProperty("compatible", out var compatible) || compatible.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                    return (null, result.Diagnostic);
                var changes = root.TryGetProperty("changes", out var list) && list.ValueKind == JsonValueKind.Array ? list.EnumerateArray().ToList() : [];
                var breaking = changes.Where(c => c.TryGetProperty("breaking", out var b) && b.ValueKind == JsonValueKind.True).ToList();
                var shown = breaking.Count > 0 ? breaking : changes;
                var report = string.Join('\n', shown.Select(c =>
                    $"{(c.TryGetProperty("column", out var column) ? column.GetString() : "?")}: {(c.TryGetProperty("detail", out var detail) ? detail.GetString() : "changed")}"
                    + (c.TryGetProperty("kind", out var kind) && kind.GetString() == "NullabilityRelaxed" ? NotNullRemedy : "")));
                return (compatible.GetBoolean(), report);
            }
            catch (JsonException)
            {
                return (null, result.Diagnostic);
            }
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>
    /// Whether a sink brick's target accepts a contract: <c>dtpipe contract check</c> on the brick fed
    /// from <c>arrow:-</c>, which inspects the target and writes nothing.
    /// </summary>
    public Task<SinkCheck> CheckSinkAsync(string id, string contractJson) =>
        GateAsync(deadline => CheckSinkCoreAsync(id, contractJson, deadline), error => new SinkCheck(false, error, TimedOut: true));

    private async Task<SinkCheck> CheckSinkCoreAsync(string id, string contractJson, DateTimeOffset deadline)
    {
        var brick = _offered.FirstOrDefault(o => o.Announced.Id == id && o.Announced.Kind == BrickKind.Sink)?.Declaration;
        if (brick is null) return new SinkCheck(false, $"{node} offers no sink brick '{id}'.");
        try
        {
            var (result, _) = await RunBranchAsync(brick, JobKeys.Input, new Dictionary<string, string> { ["contract.json"] = contractJson },
                job => ["contract", "check", "--job", job, "--contract", Path.Combine(Path.GetDirectoryName(job)!, "contract.json")], deadline);
            return new SinkCheck(result.Succeeded, Findings(result.Stderr) ?? result.Tail(12));
        }
        catch (Exception ex) when (ex is not NoAnswerException)
        {
            return new SinkCheck(false, ex.Message, TimedOut: ex is TimeoutException);
        }
    }

    /// <summary>
    /// dtpipe's findings, from its first <c>error:</c> or <c>warning:</c> line on, without the table above them. The errors come
    /// first: they are what refuses, and a view that shows one line shows the first.
    /// </summary>
    internal static string? Findings(string stderr)
    {
        var findings = new List<List<string>>();
        foreach (var line in stderr.Split('\n').Select(l => l.TrimEnd()).Where(l => l.Length > 0))
        {
            // The console wraps a long finding: a line that starts none belongs to the one before it.
            if (line.StartsWith("error:", StringComparison.Ordinal) || line.StartsWith("warning:", StringComparison.Ordinal)) findings.Add([line]);
            else if (findings.Count > 0) findings[^1].Add(line);
        }
        return findings.Count == 0 ? null : string.Join('\n', findings.OrderBy(f => f[0][0] == 'e' ? 0 : 1).SelectMany(f => f));
    }

    /// <summary>
    /// Runs dtpipe on a job holding the brick's branch alone, its <paramref name="endpoint"/> set to
    /// <c>arrow:-</c>, in a directory of its own with <paramref name="files"/> beside the job. With <paramref name="saveContract"/>
    /// the branch saves the contract it produces there, by an absolute path (a job's relative path is read against the process's
    /// directory, which a concurrent run shares), and it is read back before the directory goes.
    /// </summary>
    private async Task<(DtPipeCommandResult Result, string? Contract)> RunBranchAsync(
        BrickDeclaration brick, string endpoint, IReadOnlyDictionary<string, string> files, Func<string, string[]> args, DateTimeOffset deadline, bool saveContract = false,
        IReadOnlyDictionary<string, string>? childEnvironment = null)
    {
        var dir = Path.GetFullPath(Path.Combine(dtpipe.WorkingDirectory, "bricks", Guid.NewGuid().ToString("N")));
        Directory.CreateDirectory(dir);
        try
        {
            var branch = JobYaml.CloneBranch(brick.Branch);
            JobYaml.Set(branch, endpoint, BrickRules.ArrowEndpoint);
            // A sink's cursor needs a file to be a valid job; the check writes nothing, and the file goes with the directory.
            if (JobYaml.Has(branch, BrickRules.CursorKey)) JobYaml.Set(branch, "state", Path.Combine(dir, "cursor.json"));
            var saved = Path.Combine(dir, "saved.contract.json");
            if (saveContract) JobYaml.Set(branch, "contract-save", saved);
            var job = Path.Combine(dir, "job.yaml");
            await File.WriteAllTextAsync(job, JobYaml.Serialize(new YamlMappingNode { { "brick", branch } }));
            foreach (var (name, content) in files) await File.WriteAllTextAsync(Path.Combine(dir, name), content);
            var result = await RunAsync(args(job), deadline, childEnvironment);
            return (result, saveContract && File.Exists(saved) ? await File.ReadAllTextAsync(saved) : null);
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>A setting of the first provider-options component whose name ends with <paramref name="suffix"/>.</summary>
    private static string? ProviderOption(YamlMappingNode branch, string suffix, string key)
    {
        if (JobYaml.Mapping(branch, JobKeys.ProviderOptions) is not { } components) return null;
        foreach (var (name, options) in components.Children)
        {
            if (name is YamlScalarNode { Value: { } component } && component.EndsWith(suffix, StringComparison.Ordinal)
                && options is YamlMappingNode settings && JobYaml.Has(settings, key))
                return JobYaml.Scalar(settings, key);
        }
        return null;
    }
}
