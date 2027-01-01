using DtPipe.Engine;

namespace DtPipe.Cli.Expressions;

/// <summary>
/// What a run takes from outside its text, as the text was resolved: the values of its parameters and the value each cursor token
/// read, with where it came from. Noted as they are resolved (a job file's at its loading, a command line's as its branch starts) and
/// shown once, by the branch that starts first, beside the cursor the run saves. Armed for a run's call chain like
/// <see cref="LaunchValues"/>; outside one nothing is kept. A line is plain text and noted once, since a job file's scalars are read
/// more than once.
/// </summary>
public static class RunInputs
{
    private sealed class Lines
    {
        public readonly HashSet<string> Seen = [];
        public readonly List<string> Pending = [];
    }

    private static readonly RunScoped<Lines> Armed = new();

    /// <summary>Keeps every line noted inside the returned scope, its branches included, until it is taken.</summary>
    public static IDisposable Arm() => Armed.Arm(new Lines());

    internal static void Note(string line)
    {
        if (Armed.Value is not { } lines) return;
        lock (lines)
            if (lines.Seen.Add(line)) lines.Pending.Add(line);
    }

    /// <summary>The lines noted since the last take, in their order; none outside a run.</summary>
    internal static IReadOnlyList<string> Take()
    {
        if (Armed.Value is not { } lines) return [];
        lock (lines)
        {
            var taken = lines.Pending.ToList();
            lines.Pending.Clear();
            return taken;
        }
    }
}
