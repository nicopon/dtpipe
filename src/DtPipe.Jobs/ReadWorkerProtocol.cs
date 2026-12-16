using System.Text.Json;

namespace DtPipe.Jobs;

/// <summary>
/// The line protocol of the resident read worker: <c>dtpipe</c> reads one request per line on stdin and answers one response per
/// line on stdout, which carries nothing else. The CLI serves it and a host that starts a worker speaks it, both from here, so
/// the two cannot name different commands, versions or field names. Every line is JSON read with <see cref="Json"/>.
/// </summary>
public static class ReadWorkerProtocol
{
    /// <summary>The first argument that starts the worker. It is not a subcommand: help and completion do not list it.</summary>
    public const string Command = "read-worker";

    /// <summary>The protocol the worker announces and the host expects.</summary>
    public const int Version = 1;

    /// <summary>The name of the file, in the request's directory, that receives what the request writes on the console's output.</summary>
    public const string ConsoleOutFile = "console.out";

    /// <summary>The most characters of the console's error output a response returns: the last ones written.</summary>
    public const int StderrTail = 64 * 1024;

    public static JsonSerializerOptions Json { get; } = new(JsonSerializerDefaults.Web);

    public static string Line<T>(T message) => JsonSerializer.Serialize(message, Json);

    /// <summary>The first line the worker writes, before it reads a request.</summary>
    public sealed record ReadWorkerReady(int Protocol);

    /// <summary>One run of <c>dtpipe</c>: its arguments and the directory the request owns, where the worker writes <see cref="ConsoleOutFile"/>.</summary>
    public sealed record ReadWorkerRequest(long Id, IReadOnlyList<string> Args, string Directory);

    /// <summary>
    /// The end of a request: the exit code the CLI would have returned, the tail of what the run wrote on the error output
    /// and the worker's working set after it, in bytes.
    /// </summary>
    public sealed record ReadWorkerResponse(long Id, int ExitCode, string Stderr, long WorkingSet);
}
