using System.Text.Json;
using DtPipe.Jobs;
using static DtPipe.Jobs.ReadWorkerProtocol;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// The request a read worker receives for a command line a child would have run. A worker keeps its stdout for the protocol, so a
/// command's standard stream becomes a file of the request's directory, and the values of a read's parameters, which a child takes
/// as <see cref="ParameterValues.Variable"/> in its own environment, become this run's <c>--params</c>: a worker has no environment of
/// its own per request, and a read never meets the values of another.
/// </summary>
internal static class WorkerRequest
{
    private const string StdoutArrow = "stdout.arrows";
    private const string StdoutCsv = "stdout.csv";
    private const string StdinArrow = "stdin.arrows";

    private static readonly string[] InputFlags = ["--input", "-i"];
    private static readonly string[] OutputFlags = ["--output", "-o"];

    /// <summary>
    /// The request for <paramref name="args"/> in <paramref name="directory"/>, and the file the command's standard output goes to
    /// (<c>null</c> when it writes none). <c>arrow:-</c> and <c>csv:-</c> as an output become files of the directory, <c>arrow:-</c>
    /// as an input a file that is never created, which fails by its name when opened, and any other standard stream is refused by
    /// name, in the arguments and in every branch of the job they name (which is rewritten into the directory). Only
    /// <see cref="ParameterValues.Variable"/> may come as <paramref name="childEnvironment"/>; without a value there is no
    /// <c>--params</c>.
    /// </summary>
    internal static (ReadWorkerRequest Request, string? StdoutFile) Compose(
        long id, IReadOnlyList<string> args, IReadOnlyDictionary<string, string>? childEnvironment, string directory)
    {
        var stdout = new Rewrite(directory);
        var composed = new List<string>(args.Count + 2);
        for (var i = 0; i < args.Count; i++)
        {
            var arg = args[i];
            if (arg == "--job" && i + 1 < args.Count)
            {
                composed.Add(arg);
                composed.Add(Job(args[++i], directory, stdout));
            }
            else if (arg.StartsWith("--job=", StringComparison.Ordinal))
            {
                composed.Add("--job=" + Job(arg["--job=".Length..], directory, stdout));
            }
            else if (InputFlags.Contains(arg) && i + 1 < args.Count)
            {
                composed.Add(arg);
                composed.Add(stdout.Input(args[++i]));
            }
            else if (OutputFlags.Contains(arg) && i + 1 < args.Count)
            {
                composed.Add(arg);
                composed.Add(stdout.Output(args[++i]));
            }
            else
            {
                composed.Add(arg);
            }
        }
        if (Params(childEnvironment) is { } values)
        {
            composed.Add("--params");
            composed.Add(values);
        }
        return (new ReadWorkerRequest(id, composed, directory), stdout.StdoutFile);
    }

    private static string Job(string path, string directory, Rewrite rewrite)
    {
        // A file the run cannot read is the run's to report, as a child's would be.
        if (!File.Exists(path)) return path;
        var root = JobYaml.Parse(File.ReadAllText(path));
        var changed = false;
        foreach (var (alias, branch) in JobYaml.Branches(root))
        {
            changed |= Endpoint(branch, JobKeys.Input, alias, rewrite.Input);
            changed |= Endpoint(branch, JobKeys.Output, alias, rewrite.Output);
        }
        if (!changed) return path;
        var rewritten = Path.Combine(directory, "job.yaml");
        File.WriteAllText(rewritten, JobYaml.Serialize(root));
        return rewritten;
    }

    private static bool Endpoint(YamlDotNet.RepresentationModel.YamlMappingNode branch, string key, string alias, Func<string, string> rewrite)
    {
        if (JobYaml.Scalar(branch, key) is not { } value) return false;
        string now;
        try
        {
            now = rewrite(value);
        }
        catch (InvalidOperationException e)
        {
            throw new InvalidOperationException($"Branch '{alias}': {e.Message}");
        }
        if (now == value) return false;
        JobYaml.Set(branch, key, now);
        return true;
    }

    /// <summary>The <c>--params</c> text of the values a child would read from <see cref="ParameterValues.Variable"/>, or null for none.</summary>
    private static string? Params(IReadOnlyDictionary<string, string>? childEnvironment)
    {
        if (childEnvironment is null or { Count: 0 }) return null;
        foreach (var name in childEnvironment.Keys)
            if (name != ParameterValues.Variable)
                throw new InvalidOperationException($"A read worker takes no environment variable but {ParameterValues.Variable}: '{name}' is refused.");
        var text = childEnvironment[ParameterValues.Variable];
        Dictionary<string, string>? values;
        try
        {
            values = JsonSerializer.Deserialize<Dictionary<string, string>>(text);
        }
        catch (JsonException)
        {
            throw new InvalidOperationException($"{ParameterValues.Variable} is not a JSON object of name to value, every value a string.");
        }
        if (values is null or { Count: 0 }) return null;
        foreach (var (name, value) in values)
        {
            // --params splits on commas and line ends and trims each pair: a value it would change is refused, never read as another.
            if (!VariableTokens.IsName(name))
                throw new InvalidOperationException($"The parameter '{name}' is not a name a read can take.");
            if (value.AsSpan().IndexOfAny(",\r\n") >= 0 || value.Trim() != value)
                throw new InvalidOperationException($"The value of the parameter '{name}' holds a comma, a line end or a margin of white space, which a read worker cannot carry.");
        }
        return string.Join(',', values.Select(v => $"{v.Key}={v.Value}"));
    }

    /// <summary>The standard streams of a command, and the one file its standard output may become.</summary>
    private sealed class Rewrite(string directory)
    {
        public string? StdoutFile { get; private set; }

        public string Input(string endpoint)
        {
            if (endpoint == "arrow:-") return "arrow:" + Path.Combine(directory, StdinArrow);
            return Checked(endpoint);
        }

        public string Output(string endpoint)
        {
            var name = endpoint switch { "arrow:-" => StdoutArrow, "csv:-" => StdoutCsv, _ => null };
            if (name is null) return Checked(endpoint);
            var path = Path.Combine(directory, name);
            if (StdoutFile is not null) throw new InvalidOperationException("A read has one standard output, and a second one was asked for.");
            StdoutFile = path;
            return endpoint[..^1] + path;
        }

        private static string Checked(string endpoint) =>
            endpoint == "-" || endpoint.EndsWith(":-", StringComparison.Ordinal)
                ? throw new InvalidOperationException($"'{endpoint}' reads or writes a standard stream, which a read worker keeps for its protocol, and no file stands for it.")
                : endpoint;
    }
}
