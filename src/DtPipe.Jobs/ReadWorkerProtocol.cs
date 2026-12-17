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

    /// <summary>The flags of a command line that name a file or an end of a pipeline, which both sides of the protocol read.</summary>
    public enum CommandFlag { Job, Input, Output }

    /// <summary>
    /// Which flag <paramref name="token"/> is, in the spellings the pipeline lexer reads (<c>--job</c> or <c>-j</c>, <c>--input</c> or
    /// <c>-i</c>, <c>--output</c> or <c>-o</c>, the case ignored), or <c>null</c>. The value is the next token.
    /// </summary>
    public static CommandFlag? FlagOf(string token) => token.ToLowerInvariant() switch
    {
        "--job" or "-j" => CommandFlag.Job,
        "--input" or "-i" => CommandFlag.Input,
        "--output" or "-o" => CommandFlag.Output,
        _ => null,
    };

    /// <summary>
    /// True for <c>--job=file</c> and <c>-j=file</c>, with where the file starts. The pipeline lexer refuses that spelling, but the
    /// subcommands built on System.CommandLine (<c>contract</c>) read it, so a request that names its job so is read like any other.
    /// </summary>
    public static bool IsInlineJob(string token, out int fileStart)
    {
        fileStart = token.IndexOf('=') + 1;
        return fileStart > 1 && FlagOf(token[..(fileStart - 1)]) == CommandFlag.Job;
    }

    /// <summary>The job file a command line names, or <c>null</c> when it names none.</summary>
    public static string? JobFileOf(IReadOnlyList<string> args)
    {
        for (var i = 0; i < args.Count; i++)
        {
            if (FlagOf(args[i]) == CommandFlag.Job) return i + 1 < args.Count ? args[i + 1] : null;
            if (IsInlineJob(args[i], out var start)) return args[i][start..];
        }
        return null;
    }

    /// <summary>True when an input or an output is the process's standard stream: <c>-</c>, or a provider's <c>name:-</c>.</summary>
    public static bool IsStandardStream(string endpoint) => endpoint == "-" || endpoint.EndsWith(":-", StringComparison.Ordinal);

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
