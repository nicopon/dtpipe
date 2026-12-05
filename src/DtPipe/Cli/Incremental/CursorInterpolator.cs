using DtPipe.Cli.Expressions;
using DtPipe.Adapters.Shared.Cursor;
using DtPipe.Core.Cursor;
using DtPipe.Core.Expressions;
using DtPipe.Core.Models;
using DtPipe.Jobs;

namespace DtPipe.Cli.Incremental;

/// <summary>
/// Resolves <c>${{cursor://path|default}}</c>: a value given for the run, else the value the state file keeps, else the default.
/// It reads the file and never judges it: the values a kept start is judged against are those the branch that keeps the file takes
/// (<see cref="Judge"/>), which a token resolved while the job is read cannot know.
/// </summary>
public sealed class CursorInterpolator : IStringInterpolator
{
    private const string Scheme = "cursor://";

    /// <summary>The scope <see cref="Record"/> opened around the tokens resolved now; null outside it.</summary>
    private static readonly AsyncLocal<Recording?> Current = new();

    public Task<string?> TryResolveAsync(string expression, CancellationToken ct)
    {
        if (expression.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase))
        {
            return Task.FromResult<string?>(ResolveCursorExpression(expression[Scheme.Length..]));
        }

        return Task.FromResult<string?>(null);
    }

    private string ResolveCursorExpression(string expressionBody)
    {
        var (path, defaultValue) = Split(expressionBody);
        var names = !string.IsNullOrWhiteSpace(path);
        // The branch that carries the token is linked to the one that keeps the file whatever this run reads, a value given included:
        // the run keeps its values beside the cursor all the same.
        if (names) Current.Value?.Cite(path);

        // 1. A value given for the run
        if (CursorOverride.Value is { } given)
            return Read(given, $"given by {CursorOverride.Origin}");

        // 2. A token that names no file
        if (!names)
            return Read(defaultValue ?? "", "the token's default");
        if (EdgesOnlyScope.IsArmed)
            throw new InvalidOperationException(EdgesOnlyScope.FileRefusal);

        // 3. Read state file
        if (Kept(path) is { } kept)
        {
            Current.Value?.Keep(kept);
            return Read(kept.Value, $"kept in {path}");
        }

        // 4. Return default if file not found
        return Read(defaultValue ?? "", $"the token's default: {path} keeps none");
    }

    /// <summary><paramref name="value"/>, noted with where it came from for the run's output (<see cref="RunInputs"/>).</summary>
    private static string Read(string value, string origin)
    {
        RunInputs.Note($"Cursor read: {(value.Length == 0 ? "(empty)" : value)} ({origin})");
        return value;
    }

    /// <summary>The path and the default of a token's body, <c>path|default</c>; the default is null when no <c>|</c> stands.</summary>
    private static (string Path, string? Default) Split(string body)
    {
        var pipeIndex = body.IndexOf('|');
        return pipeIndex >= 0 ? (body[..pipeIndex], body[(pipeIndex + 1)..]) : (body, null);
    }

    /// <summary>The start <paramref name="path"/> keeps and the values it was kept with; null for a file that keeps no value.</summary>
    private static KeptCursor? Kept(string path) =>
        CursorStateStore.Read(path) is { Value.Length: > 0 } cursor ? new KeptCursor(path, cursor.Value, CursorStateStore.ReadParameters(path)) : null;

    /// <summary>
    /// Notes, inside the returned scope, the file each token cites and the place of the text it was resolved at
    /// (<see cref="Recording.At"/>), and every start a token reads from a file, for <see cref="Judge"/>: the loader of a job resolves
    /// its tokens while it deserializes the branches, before it knows which branch keeps which file.
    /// </summary>
    internal static Recording Record() => new();

    /// <summary>
    /// The starts the cursor tokens of a command line will read, for <see cref="Judge"/> before the run: a line resolves its tokens
    /// only when a component opens. A value is read as the resolver reads it: a whole <c>@file</c> by its text, which may hold the
    /// token, and a whole <c>cursor://path</c> as a token. None under a value given for the run, which no file answers, and none
    /// under <c>--edges-only</c>, where no file is read.
    /// </summary>
    internal static IReadOnlyList<KeptCursor> KeptFor(IEnumerable<string> args)
    {
        if (CursorOverride.Value is not null || EdgesOnlyScope.IsArmed) return [];
        var kept = new List<KeptCursor>();
        foreach (var arg in args)
            foreach (var path in CitedIn(arg))
                if (Kept(path) is { } start)
                    kept.Add(start);
        return kept;
    }

    /// <summary>The files the cursor tokens of a command line's <paramref name="value"/> cite, read as the resolver reads it.</summary>
    private static IEnumerable<string> CitedIn(string value)
    {
        var text = value.Trim();
        if (text.StartsWith('@'))
        {
            if (!File.Exists(text[1..])) yield break;
            text = File.ReadAllText(text[1..]);
        }
        else if (text.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase))
        {
            if (Split(text[Scheme.Length..]).Path is { } whole && !string.IsNullOrWhiteSpace(whole)) yield return whole;
            yield break;
        }
        foreach (var token in VariableTokens.Of(text))
            if (token.Expression.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase)
                && Split(token.Expression[Scheme.Length..]).Path is { } path && !string.IsNullOrWhiteSpace(path))
                yield return path;
    }

    /// <summary>
    /// Refuses a start a token read from a file kept with other values than the branch that keeps the file takes in this run
    /// (<see cref="JobDefinition.ResolvedParameters"/>, none on a command line): a value kept under another region would skip what
    /// that region selects. A name added, a name removed and a value changed are each a change. A file no branch keeps is not
    /// judged: nothing of this run says what its cursor was kept for.
    /// </summary>
    internal static void Judge(IReadOnlyDictionary<string, JobDefinition> jobs, IEnumerable<KeptCursor> starts)
    {
        foreach (var start in starts)
            foreach (var job in jobs.Values.Where(j => SameFile(j.State, start.Path)))
                if (!ParameterSets.Same(start.Parameters, job.ResolvedParameters))
                    throw new InvalidOperationException(
                        $"The cursor of '{start.Path}' was kept with {ParameterSets.Show(start.Parameters)}, and this run takes {ParameterSets.Show(job.ResolvedParameters)}: "
                        + "give --cursor-from VALUE to start from a value, or delete the file to start from the default.");
    }

    /// <summary>Whether a branch's <c>state</c> and a token's path name one file, compared as <c>BranchPathClaims</c> compares two claims.</summary>
    internal static bool SameFile(string? state, string path) =>
        !string.IsNullOrEmpty(state) && string.Equals(FullPath(state), FullPath(path), StringComparison.OrdinalIgnoreCase);

    private static string FullPath(string path)
    {
        try { return Path.GetFullPath(path); }
        catch (Exception) { return path; }
    }

    /// <summary>A start a token read from a state file: the file as the token names it, the value, the values it was kept with.</summary>
    internal sealed record KeptCursor(string Path, string Value, IReadOnlyDictionary<string, string>? Parameters);

    /// <summary>
    /// The scope of <see cref="Record"/>: the files the tokens resolved inside it cite, each with the place it was resolved at, and
    /// the starts they read. The scope open before it is restored at its end.
    /// </summary>
    internal sealed class Recording : IDisposable
    {
        private readonly Recording? _previous = Current.Value;
        private readonly List<KeptCursor> _kept = [];
        private readonly List<(long At, string Path)> _cited = [];

        internal Recording() => Current.Value = this;

        /// <summary>The place of the text the value resolved now stands at, set by the loader value by value; null before the first.</summary>
        internal long? At { get; set; }

        /// <summary>Each file a token cites, with the place of the value the token was resolved in.</summary>
        internal IReadOnlyList<(long At, string Path)> Cited => _cited;

        internal IReadOnlyList<KeptCursor> Kept => _kept;

        internal void Cite(string path)
        {
            if (At is { } at) _cited.Add((at, path));
        }

        internal void Keep(KeptCursor start) => _kept.Add(start);

        public void Dispose() => Current.Value = _previous;
    }
}
