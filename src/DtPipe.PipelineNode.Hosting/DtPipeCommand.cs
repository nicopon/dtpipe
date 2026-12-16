using System.Diagnostics;
using System.Text;
using DtPipe.Jobs;

namespace DtPipe.PipelineNode.Hosting;

internal sealed record DtPipeCommandResult(int ExitCode, byte[] Output, string Stderr)
{
    public bool Succeeded => ExitCode == 0;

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
        catch (ReadWorkersUnavailableException)
        {
            // The dtpipe starts no worker: this command and every later one run as children, within what is left of the bound.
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

    private async Task<DtPipeCommandResult> RunChildAsync(List<string> arguments, CancellationToken ct, TimeSpan? timeout, string? inDirectory,
        IReadOnlyDictionary<string, string>? childEnvironment)
    {
        var bound = timeout ?? DefaultTimeout;
        var psi = new ProcessStartInfo
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = inDirectory ?? workingDirectory,
        };
        DtPipeProgram.Apply(psi, dtpipe);
        // A job checked for the coordinator is a designer's text: it gets neither the node's variables nor the host's.
        if (arguments.Contains(EdgesOnlyEnvironment.Flag)) EdgesOnlyEnvironment.Restrict(psi.Environment);
        else foreach (var (name, value) in environment) psi.Environment[name] = value;
        foreach (var (name, value) in childEnvironment ?? new Dictionary<string, string>()) psi.Environment[name] = value;
        foreach (var arg in arguments) psi.ArgumentList.Add(arg);
        psi.Environment["NO_COLOR"] = "1";
        psi.Environment["DTPIPE_NO_TUI"] = "1";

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
