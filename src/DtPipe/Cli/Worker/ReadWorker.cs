using System.Text;
using System.Text.Json;
using DtPipe.Jobs;
using static DtPipe.Jobs.ReadWorkerProtocol;

namespace DtPipe.Cli.Worker;

/// <summary>
/// A resident process that runs the reads of a brick one at a time: a request is the argument line of a <c>dtpipe</c> run, the
/// answer its exit code, the tail of its error output and a file of what it wrote on the console. Each request goes through
/// <see cref="Program.Main"/>, so it builds its own services, its own logger and its own armed values, and ends with the process
/// as the next one finds it. The worker serves no concurrent request and listens on nothing but its stdin.
/// </summary>
internal static class ReadWorker
{
    private static readonly string[] AllowedSubcommands = ["inspect", "contract"];

    /// <summary>
    /// Reads a request per line of <paramref name="requests"/> and answers each on <paramref name="protocol"/>, until the input
    /// ends (exit 0) or a line cannot be read (exit 2). The console's streams are restored when it returns.
    /// </summary>
    internal static async Task<int> ServeAsync(TextReader requests, TextWriter protocol, CancellationToken ct)
    {
        var (originalOut, originalError, originalIn) = (Console.Out, Console.Error, Console.In);
        try
        {
            // The input of the process is the protocol's: no run reads it. Between two requests the output goes to the error
            // stream, so a stray write reaches the host's log and never the protocol.
            Console.SetIn(TextReader.Null);
            Console.SetOut(originalError);

            await protocol.WriteLineAsync(Line(new ReadWorkerReady(ReadWorkerProtocol.Version)));
            await protocol.FlushAsync(ct);

            while (await requests.ReadLineAsync(ct) is { } line)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;

                var request = Read(line);
                if (request is null)
                {
                    await originalError.WriteLineAsync("[ERROR] read-worker: a request is one JSON line with an id, args and a directory.");
                    return 2;
                }

                var response = await RunAsync(request, originalOut, originalError);
                await protocol.WriteLineAsync(Line(response));
                await protocol.FlushAsync(ct);
            }

            return 0;
        }
        finally
        {
            Console.SetIn(originalIn);
            Console.SetOut(originalOut);
            Console.SetError(originalError);
        }
    }

    /// <summary>
    /// Why <paramref name="args"/> are not a brick read this worker serves, or <c>null</c> when they are: a pipeline, or
    /// <c>inspect</c> or <c>contract</c>. Everything else is refused by its name; so is any end of a run that is a standard
    /// stream, which would write to the descriptor the protocol owns.
    /// </summary>
    internal static string? Refusal(IReadOnlyList<string> args)
    {
        if (args.Count == 0) return "an empty command line is not a read.";
        var first = args[0];
        if (first == "[suggest]" || first == "--version") return $"'{first}' is not a read.";
        if (JobService.IsSubcommandName(first) && !AllowedSubcommands.Contains(first, StringComparer.OrdinalIgnoreCase))
            return $"'{first}' is not a read: the worker serves a pipeline, inspect and contract.";
        if (first.Equals(ReadWorkerProtocol.Command, StringComparison.OrdinalIgnoreCase))
            return $"'{ReadWorkerProtocol.Command}' cannot start itself.";

        if (args.Any(a => a == "--edges-only")) return "--edges-only is not served by a worker: it needs a process of its own.";
        if (args.FirstOrDefault(IsStandardStream) is { } stream)
            return $"'{stream}' reads or writes a standard stream, which the worker keeps for its protocol: give it a file.";

        var job = JobFile(args);
        if (job is not null && File.Exists(job) && StandardStreamBranch(job) is { } branch)
            return $"branch '{branch}' of the job reads or writes a standard stream, which the worker keeps for its protocol: give it a file.";
        return null;
    }

    private static bool IsStandardStream(string token) => token == "-" || token.EndsWith(":-", StringComparison.Ordinal);

    private static string? JobFile(IReadOnlyList<string> args)
    {
        for (var i = 0; i < args.Count; i++)
        {
            if (args[i] == "--job") return i + 1 < args.Count ? args[i + 1] : null;
            if (args[i].StartsWith("--job=", StringComparison.Ordinal)) return args[i]["--job=".Length..];
        }
        return null;
    }

    private static string? StandardStreamBranch(string jobFile)
    {
        try
        {
            foreach (var (alias, branch) in JobYaml.Branches(JobYaml.Parse(File.ReadAllText(jobFile))))
            {
                if (JobYaml.Scalar(branch, JobKeys.Input) is { } input && IsStandardStream(input)) return alias;
                if (JobYaml.Scalar(branch, JobKeys.Output) is { } output && IsStandardStream(output)) return alias;
            }
        }
        catch (Exception ex) when (ex is IOException or FormatException or YamlDotNet.Core.YamlException)
        {
            // A file the run cannot read is the run's to report.
        }
        return null;
    }

    private static ReadWorkerRequest? Read(string line)
    {
        try
        {
            var request = JsonSerializer.Deserialize<ReadWorkerRequest>(line, Json);
            return request is { Args: not null, Directory: { Length: > 0 } } ? request : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static async Task<ReadWorkerResponse> RunAsync(ReadWorkerRequest request, TextWriter originalOut, TextWriter originalError)
    {
        var tail = new TailWriter(StderrTail);
        int exit;
        if (Refusal(request.Args) is { } refusal)
        {
            tail.WriteLine($"[ERROR] {refusal}");
            exit = 1;
        }
        else
        {
            Directory.CreateDirectory(request.Directory);
            await using var consoleOut = new StreamWriter(Path.Combine(request.Directory, ConsoleOutFile), false, new UTF8Encoding(false));
            // Out before Error: Main sets the console's encoding first, which leaves a writer set by SetOut alone.
            Console.SetOut(consoleOut);
            Console.SetError(tail);
            try
            {
                exit = await Program.Main([.. request.Args]);
            }
            catch (Exception ex)
            {
                tail.WriteLine($"[ERROR] {ex.Message}");
                exit = 1;
            }
            finally
            {
                Console.SetOut(originalError);
                Console.SetError(originalError);
            }
        }

        return new ReadWorkerResponse(request.Id, exit, tail.ToString(), Environment.WorkingSet);
    }

    /// <summary>A writer that keeps the last <c>capacity</c> characters written to it.</summary>
    private sealed class TailWriter(int capacity) : TextWriter
    {
        private readonly StringBuilder _text = new();
        private readonly object _gate = new();

        public override Encoding Encoding => Encoding.UTF8;

        public override void Write(char value) => Append(value.ToString());

        public override void Write(string? value) => Append(value);

        public override void Write(char[] buffer, int index, int count) => Append(new string(buffer, index, count));

        public override void Write(ReadOnlySpan<char> buffer) => Append(new string(buffer));

        private void Append(string? value)
        {
            if (string.IsNullOrEmpty(value)) return;
            lock (_gate)
            {
                _text.Append(value);
                if (_text.Length > capacity) _text.Remove(0, _text.Length - capacity);
            }
        }

        public override string ToString()
        {
            lock (_gate) return _text.ToString();
        }
    }
}
