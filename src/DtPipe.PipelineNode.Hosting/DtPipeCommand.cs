using System.Diagnostics;
using System.Text;
using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;

namespace DtPipe.PipelineNode.Hosting;

internal sealed record DtPipeCommandResult(int ExitCode, byte[] Output, string Stderr)
{
    public bool Succeeded => ExitCode == 0;

    /// <summary>The process was told to stop (SIGINT, SIGTERM) before it was done: its end says nothing of what it was asked.</summary>
    public bool ToldToStop => IsToldToStop(ExitCode);

    public static bool IsToldToStop(int exitCode) => exitCode is 130 or 143;

    public string Stdout => Encoding.UTF8.GetString(Output);

    /// <summary>The last non-empty stderr lines: where dtpipe states why it refused.</summary>
    public string Diagnostic => Tail(4);

    public string Tail(int lines) => string.Join('\n',
        Stderr.Split('\n').Select(l => l.TrimEnd()).Where(l => l.Length > 0).TakeLast(lines));
}

/// <summary>
/// Runs the dtpipe binary for what the node reads itself rather than as a fragment (a brick's schema
/// and preview, the coordinator's checks of a brick or a job), with the environment its fragments
/// inherit, so a command names a database through <c>${{VARIABLE}}</c> and its value never enters
/// an argument. A command under <c>--edges-only</c> (a runner's check of a designer's job) gets what
/// <see cref="EdgesOnlyEnvironment"/> keeps instead. With <see cref="ReadWorkers"/> a command goes to a resident worker as a request of
/// a directory of its own (<see cref="WorkerRequest"/>) and answers what a child would; without them, or once they are unavailable,
/// it is a child.
/// </summary>
internal sealed class DtPipeCommand(
    string dtpipe, string workingDirectory, IReadOnlyDictionary<string, string> environment, ReadWorkers? workers = null)
{
    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    public string WorkingDirectory => workingDirectory;

    /// <summary>
    /// What the binary says of itself (<c>dtpipe --version</c>, its name left out), or no version and why when it does
    /// not start, fails or answers anything else: a version is information, never a reason to stop.
    /// </summary>
    public async Task<(string? Version, string? Failure)> VersionAsync(CancellationToken ct)
    {
        try
        {
            var result = await RunAsync(["--version"], ct, TimeSpan.FromSeconds(15));
            var line = result.Stdout.Split('\n', 2)[0].Trim();
            if (result.Succeeded && line.StartsWith("dtpipe ", StringComparison.Ordinal) && line.Length > "dtpipe ".Length)
                return (line["dtpipe ".Length..].Trim(), null);
            var said = !result.Succeeded && result.Diagnostic.Length > 0 ? result.Diagnostic : (line.Length > 0 ? line : result.Diagnostic);
            return (null, $"it exited with {result.ExitCode} and said '{said}'");
        }
        catch (Exception e) when (!ct.IsCancellationRequested)
        {
            return (null, e.Message);
        }
    }

    /// <summary>
    /// What the binary says of its transformers (<c>dtpipe providers --format json</c>), or why it says nothing: it does not start,
    /// fails, or answers nothing that tells one that is declarative from one that is not. A process of its own answers, never a read
    /// worker: a node asks before it serves any read.
    /// </summary>
    public async Task<TransformerTraits> TransformersAsync(CancellationToken ct)
    {
        DtPipeCommandResult result;
        try { result = await RunChildAsync(["providers", "--format", "json"], ct, null, null, null); }
        catch (Exception e) when (!ct.IsCancellationRequested) { return TransformerTraits.None(e.Message.TrimEnd('.')); }
        if (!result.Succeeded) return TransformerTraits.None($"it exited with {result.ExitCode} and said '{result.Diagnostic}'");

        var named = new Dictionary<string, TransformerTrait>(StringComparer.OrdinalIgnoreCase);
        try
        {
            using var document = JsonDocument.Parse(result.Stdout);
            foreach (var entry in document.RootElement.EnumerateArray())
            {
                if (entry.GetProperty("kind").GetString() == "transformer" && entry.GetProperty("name").GetString() is { } name
                    && entry.TryGetProperty("declarative", out var said) && said.ValueKind is JsonValueKind.True or JsonValueKind.False)
                    named[name] = new TransformerTrait(
                        said.GetBoolean(),
                        entry.TryGetProperty("options", out var options) ? [.. options.EnumerateArray().Select(o => o.GetString() ?? "")] : null,
                        entry.TryGetProperty("mapped", out var mapped) && mapped.GetBoolean());
            }
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException)
        {
            return TransformerTraits.None("'dtpipe providers' answered something else than its list");
        }
        return named.Count > 0
            ? new TransformerTraits(named)
            : TransformerTraits.None("'dtpipe providers' names none, so this dtpipe is older than the node that runs it");
    }

    /// <summary>
    /// Whether the binary knows <paramref name="flag"/>, as its own completion says (<c>dtpipe [suggest]</c>); false when it says nothing. A
    /// process of its own answers, never a read worker, which serves reads alone.
    /// </summary>
    public async Task<bool> KnowsFlagAsync(string flag, CancellationToken ct)
    {
        try
        {
            var result = await RunChildAsync(["[suggest]", "1", flag], ct, TimeSpan.FromSeconds(15), null, null);
            return result.Succeeded && result.Stdout.Split('\n').Any(line => line.Trim() == flag);
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }

    // childEnvironment: variables of this child alone, set after the node's own and never written to this process's environment.
    public async Task<DtPipeCommandResult> RunAsync(IEnumerable<string> args, CancellationToken ct, TimeSpan? timeout = null, string? inDirectory = null,
        IReadOnlyDictionary<string, string>? childEnvironment = null)
    {
        var arguments = args.ToList();
        // A command under --edges-only is a runner's check of a designer's job: it keeps the child that gets the restricted environment.
        if (workers is null || workers.Unavailable || arguments.Contains(EdgesOnlyEnvironment.Flag))
            return await RunChildAsync(arguments, ct, timeout, inDirectory, childEnvironment);
        if (inDirectory is not null) throw new ArgumentException("A command a read worker serves has no directory of its own.", nameof(inDirectory));
        var bound = timeout ?? DefaultTimeout;
        var started = System.Diagnostics.Stopwatch.StartNew();
        var directory = Path.GetFullPath(Path.Combine(workingDirectory, "requests", Guid.NewGuid().ToString("N")));
        Directory.CreateDirectory(directory);
        try
        {
            var (request, stdoutFile) = WorkerRequest.Compose(Interlocked.Increment(ref _requests), arguments, childEnvironment, directory);
            var response = await workers.RunAsync(request, bound, ct);
            var file = stdoutFile is not null && File.Exists(stdoutFile) ? stdoutFile : Path.Combine(directory, ReadWorkerProtocol.ConsoleOutFile);
            return new DtPipeCommandResult(response.ExitCode, File.Exists(file) ? await File.ReadAllBytesAsync(file, ct) : [], response.Stderr);
        }
        catch (ReadWorkerNotStartedException)
        {
            // No worker took this command: it runs as a child, within what is left of the bound.
            var left = bound - started.Elapsed;
            if (left <= TimeSpan.Zero) throw new TimeoutException($"dtpipe did not answer within {bound.TotalSeconds:F0}s.");
            return await RunChildAsync(arguments, ct, left, null, childEnvironment);
        }
        finally
        {
            try { Directory.Delete(directory, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }
    }

    private long _requests;

    /// <summary>
    /// The start of a dtpipe process of this host, a child or a read worker: output and error redirected (and input for a worker),
    /// the program located (<see cref="DtPipeProgram.Apply"/>), the environment <paramref name="shapeEnvironment"/> makes, then what
    /// every process of dtpipe's own gets last, so nothing shaped before it can undo it.
    /// </summary>
    internal static ProcessStartInfo StartInfo(
        string dtpipe, string workingDirectory, bool redirectInput, Action<IDictionary<string, string?>> shapeEnvironment)
    {
        var psi = new ProcessStartInfo
        {
            RedirectStandardInput = redirectInput,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = workingDirectory,
        };
        DtPipeProgram.Apply(psi, dtpipe);
        shapeEnvironment(psi.Environment);
        psi.Environment["NO_COLOR"] = "1";
        psi.Environment["DTPIPE_NO_TUI"] = "1";
        return psi;
    }

    private async Task<DtPipeCommandResult> RunChildAsync(List<string> arguments, CancellationToken ct, TimeSpan? timeout, string? inDirectory,
        IReadOnlyDictionary<string, string>? childEnvironment)
    {
        var bound = timeout ?? DefaultTimeout;
        var edgesOnly = arguments.Contains(EdgesOnlyEnvironment.Flag);
        var psi = StartInfo(dtpipe, inDirectory ?? workingDirectory, redirectInput: false, env =>
        {
            // A job checked for the coordinator is a designer's text: it gets neither the node's variables nor the host's.
            if (edgesOnly) EdgesOnlyEnvironment.Restrict(env);
            else foreach (var (name, value) in environment) env[name] = value;
            foreach (var (name, value) in childEnvironment ?? new Dictionary<string, string>()) env[name] = value;
        });
        foreach (var arg in arguments) psi.ArgumentList.Add(arg);

        using var process = new Process { StartInfo = psi };
        DtPipeProgram.Start(process);
        // Bytes, not text: a command may write an Arrow IPC stream on stdout.
        var output = new MemoryStream();
        var stdout = process.StandardOutput.BaseStream.CopyToAsync(output, ct);
        var stderr = process.StandardError.ReadToEndAsync(ct);
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(bound);
        try
        {
            await process.WaitForExitAsync(bounded.Token);
        }
        catch (OperationCanceledException)
        {
            try { process.Kill(entireProcessTree: true); } catch { }
            throw new TimeoutException($"dtpipe did not answer within {bound.TotalSeconds:F0}s.");
        }
        await stdout;
        return new DtPipeCommandResult(process.ExitCode, output.ToArray(), await stderr);
    }
}
