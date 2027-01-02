using DtPipe.Cli.Expressions;
using DtPipe.Adapters.Shared.Cursor;
using DtPipe.Core.Expressions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using DtPipe.Engine;
using DtPipe.Jobs;

namespace DtPipe.Cli.Incremental;

/// <summary>
/// Resolves <c>${{cursor://path|default}}</c>: a value given for the run, else the value the state file keeps under the run's key,
/// else the default, and a token that gives none is refused. The key is the values of the parameters that key the file's cursor in this run, empty when none does and
/// outside a job file: the loader knows it only once it has linked the job's branches, so a job whose parameters key a cursor is
/// read once beforehand with its tokens reading nothing (<see cref="Probe"/>), then with each file's key (<see cref="Record"/>).
/// A token reads the entry of its key exactly and never judges it: the values a kept start is judged against are those the branch
/// that keeps the file takes (<see cref="Judge"/>).
/// </summary>
public sealed class CursorInterpolator : IStringInterpolator
{
    private const string Scheme = "cursor://";

    /// <summary>The scope <see cref="Record"/> or <see cref="Probe"/> opened around the tokens resolved now; null outside it.</summary>
    private static readonly RunScoped<Recording> Current = new();

    /// <summary>True inside <see cref="Probe"/>, whose reading resolves what it can and refuses nothing.</summary>
    internal static bool IsProbing => Current.Value is { Probing: true };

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

        // 0. A reading that only learns which file each token cites: nothing is read, noted or refused
        if (IsProbing)
            return defaultValue ?? "";

        // 1. A value given for the run
        if (CursorOverride.Value is { } given)
            return Read(given, $"given by {CursorOverride.Origin}");

        // 2. A token that names no file
        if (!names)
            return Read(defaultValue ?? throw NoStart(expressionBody, "it names no state file"), "the token's default");
        if (EdgesOnlyScope.IsArmed)
            throw new InvalidOperationException(EdgesOnlyScope.FileRefusal);

        // 3. Read the entry of the run's key in the state file
        var key = Current.Value?.KeyOf(path) ?? NoKey;
        var consulted = Consult(path, key);
        if (consulted is not null) Current.Value?.Keep(consulted);
        if (consulted?.Entry is { } entry)
            return Read(entry.Cursor.Value, $"kept in {path}{For(key)}");

        // 4. Return default if the file keeps no entry of that key
        return Read(
            defaultValue ?? throw NoStart(expressionBody, $"the state file '{path}' keeps none{For(key)}"),
            $"the token's default: {path} keeps none{For(key)}");
    }

    /// <summary>
    /// The refusal of a token that nothing gives a value: an empty text in its place compares with no row, so the run would end well
    /// having read none, keep no value, and leave the next one where it stands.
    /// </summary>
    private static InvalidOperationException NoStart(string body, string why) => new(
        $"'${{{{{Scheme}{body}}}}}' has no value to start from: {why}. "
        + "Write '${{cursor://FILE|VALUE}}', where FILE is the file '--state' names (none in a brick) and VALUE is where the first run starts, "
        + "such as 0 or 1970-01-01T00:00:00.000. '--cursor-from VALUE' gives one to this run alone.");

    /// <summary><paramref name="value"/>, noted with where it came from for the run's output (<see cref="RunInputs"/>).</summary>
    private static string Read(string value, string origin)
    {
        RunInputs.Note($"Cursor read: {(value.Length == 0 ? "(empty)" : value)} ({origin})");
        return value;
    }

    private static readonly IReadOnlyDictionary<string, string> NoKey = new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>The words that name an entry's key after a file: none for the empty key, <c> for region=EU</c> otherwise.</summary>
    private static string For(IReadOnlyDictionary<string, string> key) => key.Count == 0 ? "" : $" for {ParameterSets.Show(key)}";

    /// <summary>The parameters that key an entry, as a sentence names them.</summary>
    private static string Keyed(IReadOnlyDictionary<string, string> key) =>
        key.Count == 0 ? "no parameter" : string.Join(" and ", key.Keys.Order(StringComparer.Ordinal));

    /// <summary>An entry's key as a sentence names it on its own.</summary>
    private static string KeyWords(IReadOnlyDictionary<string, string> key) => key.Count == 0 ? "of the empty key" : $"for {ParameterSets.Show(key)}";

    /// <summary>The path and the default of a token's body, <c>path|default</c>; the default is null when no <c>|</c> stands.</summary>
    private static (string Path, string? Default) Split(string body)
    {
        var pipeIndex = body.IndexOf('|');
        return pipeIndex >= 0 ? (body[..pipeIndex], body[(pipeIndex + 1)..]) : (body, null);
    }

    /// <summary>
    /// What <paramref name="path"/> keeps for a token that reads the entry of <paramref name="key"/>: every entry that keeps a value;
    /// null for a file that keeps none.
    /// </summary>
    private static KeptCursor? Consult(string path, IReadOnlyDictionary<string, string> key)
    {
        var entries = CursorStateStore.Entries(path).Where(e => e.Cursor.Value.Length > 0).ToList();
        return entries.Count == 0 ? null : new KeptCursor(path, key, entries);
    }

    /// <summary>
    /// Notes, inside the returned scope, the file each token cites and the place of the text it was resolved at
    /// (<see cref="Recording.At"/>), and every file a token reads, for <see cref="Judge"/>: the loader of a job resolves its tokens
    /// while it deserializes the branches, before it knows which branch keeps which file. A token reads the entry of the key
    /// <paramref name="keys"/> gives its file, by full path, and of the empty key when they give none.
    /// </summary>
    internal static Recording Record(IReadOnlyDictionary<string, IReadOnlyDictionary<string, string>>? keys = null) => new(probing: false, keys);

    /// <summary>
    /// Notes, inside the returned scope, the file each token cites and the place of the text it was resolved at, as
    /// <see cref="Record"/> does, and nothing else: a token reads no file, notes nothing for the run and resolves to its default.
    /// The loader reads a job so once to learn the key of each file before the tokens read it.
    /// </summary>
    internal static Recording Probe() => new(probing: true, null);

    /// <summary>
    /// The files the cursor tokens of a command line will read, for <see cref="Judge"/> before the run: a line resolves its tokens
    /// only when a component opens, and declares no parameter, so each reads the entry of the empty key. A value is read as the
    /// resolver reads it: a whole <c>@file</c> by its text, which may hold the token, and a whole <c>cursor://path</c> as a token.
    /// None under a value given for the run, which no file answers, and none under <c>--edges-only</c>, where no file is read.
    /// </summary>
    internal static IReadOnlyList<KeptCursor> KeptFor(IEnumerable<string> args)
    {
        if (CursorOverride.Value is not null || EdgesOnlyScope.IsArmed) return [];
        var kept = new List<KeptCursor>();
        foreach (var arg in args)
            foreach (var path in CitedIn(arg))
                if (Consult(path, NoKey) is { } start)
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
            text = AuthoredText.Read(text[1..]);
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
    /// Refuses a file a token read when the branch that keeps it cannot start from what the token read, before anything reads or
    /// writes. The branch keeps its cursor in the entry of its key (<see cref="JobDefinition.CursorKey"/>, empty on a command line):
    /// <list type="bullet">
    /// <item>an entry of that key kept with other values than the branch takes for its parameters with no cursor marker
    /// (<see cref="JobDefinition.ResolvedParameters"/>, none on a command line) is refused naming both: a value kept under another
    /// region would skip what that region selects. A name added, a name removed and a value changed are each a change;</item>
    /// <item>no entry of that key while the file keeps one whose key holds other names (a <c>per-value</c> marker added or removed
    /// since) is refused naming the file, the key and that entry: the entry is where the cursor stood before the change, and
    /// starting from the default would read again what it had passed. A key with no entry starts from the default otherwise;</item>
    /// <item>a token that read the entry of another key than the branch's is refused, so a run never starts from another
    /// key's value.</item>
    /// </list>
    /// A file no branch keeps is not judged: nothing of this run says what its cursor was kept for.
    /// </summary>
    internal static void Judge(IReadOnlyDictionary<string, JobDefinition> jobs, IEnumerable<KeptCursor> starts)
    {
        const string WayOut = "give --cursor-from VALUE to start from a value, or delete the file to start from the default.";
        foreach (var start in starts)
            foreach (var job in jobs.Values.Where(j => SameFile(j.State, start.Path)))
            {
                var key = job.CursorKey ?? NoKey;
                if (!ParameterSets.Same(start.Key, key))
                    throw new InvalidOperationException(
                        $"The cursor of '{start.Path}' was read from its entry {KeyWords(start.Key)}, and the branch that keeps it reads its entry {KeyWords(key)}: {WayOut}");
                if (start.Of(key) is { } entry)
                {
                    if (!ParameterSets.Same(entry.Parameters, job.ResolvedParameters))
                        throw new InvalidOperationException(
                            $"The cursor of '{start.Path}'{For(key)} was kept with {ParameterSets.Show(entry.Parameters)}, and this run takes {ParameterSets.Show(job.ResolvedParameters)}: {WayOut}");
                }
                else if (start.Entries.FirstOrDefault(e => !e.Key.Keys.ToHashSet(StringComparer.Ordinal).SetEquals(key.Keys)) is { } other)
                    throw new InvalidOperationException(
                        $"The cursor of '{start.Path}' has no entry {KeyWords(key)}, the key of this run, and keeps one {KeyWords(other.Key)}, kept when "
                        + $"{Keyed(other.Key)} keyed it where {Keyed(key)} keys this run: {WayOut}");
            }
    }

    /// <summary>Whether a branch's <c>state</c> and a token's path name one file, compared as <c>BranchPathClaims</c> compares two claims.</summary>
    internal static bool SameFile(string? state, string path) =>
        !string.IsNullOrEmpty(state) && string.Equals(FullPath(state), FullPath(path), StringComparison.OrdinalIgnoreCase);

    private static string FullPath(string path)
    {
        try { return Path.GetFullPath(path); }
        catch (Exception) { return path; }
    }

    /// <summary>
    /// A state file a token read: the file as the token names it, the key of the entry it read, and every entry of the file that keeps
    /// a value, the one written last first.
    /// </summary>
    internal sealed record KeptCursor(string Path, IReadOnlyDictionary<string, string> Key, IReadOnlyList<CursorStateStore.Entry> Entries)
    {
        /// <summary>The entry of <see cref="Key"/>, the one the token read; null when the file keeps none of that key.</summary>
        internal CursorStateStore.Entry? Entry => Of(Key);

        /// <summary>The entry of <paramref name="key"/>; null when the file keeps none.</summary>
        internal CursorStateStore.Entry? Of(IReadOnlyDictionary<string, string> key) => Entries.FirstOrDefault(e => ParameterSets.Same(e.Key, key));
    }

    /// <summary>
    /// The scope of <see cref="Record"/> and <see cref="Probe"/>: the files the tokens resolved inside it cite, each with the place it
    /// was resolved at, and the files they read. The scope open before it is restored at its end.
    /// </summary>
    internal sealed class Recording : IDisposable
    {
        private readonly IDisposable _scope;
        private readonly List<KeptCursor> _kept = [];
        private readonly List<(long At, string Path)> _cited = [];
        private readonly Dictionary<string, IReadOnlyDictionary<string, string>> _keys = new(StringComparer.OrdinalIgnoreCase);

        internal Recording(bool probing, IReadOnlyDictionary<string, IReadOnlyDictionary<string, string>>? keys)
        {
            Probing = probing;
            foreach (var (path, key) in keys ?? new Dictionary<string, IReadOnlyDictionary<string, string>>())
                _keys[FullPath(path)] = key;
            _scope = Current.Arm(this);
        }

        /// <summary>True inside <see cref="Probe"/>: a token cites its file and reads nothing.</summary>
        internal bool Probing { get; }

        /// <summary>The key of the entry a token that cites <paramref name="path"/> reads: the one the loader gave, else the empty key.</summary>
        internal IReadOnlyDictionary<string, string> KeyOf(string path) => _keys.GetValueOrDefault(FullPath(path)) ?? NoKey;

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

        public void Dispose() => _scope.Dispose();
    }
}
