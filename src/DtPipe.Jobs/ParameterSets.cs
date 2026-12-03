namespace DtPipe.Jobs;

/// <summary>
/// Parameter values as a launch gives them, a cursor keeps them and a log or a refusal shows them: a set of name to value, where none
/// and empty are the same set. The coordinator and the node show a set by <see cref="Show"/> alone.
/// </summary>
public static class ParameterSets
{
    /// <summary>Whether <paramref name="a"/> and <paramref name="b"/> hold the same names with the same values.</summary>
    public static bool Same(IReadOnlyDictionary<string, string>? a, IReadOnlyDictionary<string, string>? b) =>
        (a?.Count ?? 0) == (b?.Count ?? 0) && (a ?? new Dictionary<string, string>()).All(p => b is not null && b.TryGetValue(p.Key, out var other) && other == p.Value);

    /// <summary>The set as a sentence reads it: <c>region=EU, since=2024-01-01</c> by name, or <c>no values</c>.</summary>
    public static string Show(IReadOnlyDictionary<string, string>? set) =>
        set is { Count: > 0 } ? string.Join(", ", set.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value}")) : "no values";

    /// <summary>A copy of <paramref name="given"/> a later change of the caller's cannot reach; null when it holds nothing.</summary>
    public static IReadOnlyDictionary<string, string>? Copy(IReadOnlyDictionary<string, string>? given) =>
        given is { Count: > 0 } ? new Dictionary<string, string>(given, StringComparer.Ordinal) : null;
}
