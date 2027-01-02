using DtPipe.Shared;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Jobs;

/// <summary>
/// Where a job holds a credential as a value, judged as written: every scalar of each branch, with its key, through
/// <see cref="SecretText.CarriesLiteral"/>. A <c>${{NAME}}</c> or <c>keyring://</c> reference passes, a value
/// does not. Best-effort by construction, in both directions: a credential under a key the vocabulary does not know passes,
/// and a query that compares a column named like one (<c>token_count = 5</c>) is reported. It names where, never the value.
/// </summary>
public static class JobSecrets
{
    /// <summary>What a refusal of a credential written as a value tells to do instead, in the words every host of the rule uses.</summary>
    public const string UseAReference = "Use ${{NAME}} or keyring://alias.";

    /// <summary>
    /// Why a library does not take <paramref name="yaml"/>: the places of the job that spell a credential out as a value, never
    /// the value, and what to write instead; null when it holds none. A library is shared and keeps its history, so a published
    /// credential cannot be taken back.
    /// </summary>
    public static string? LibraryRefusal(string? yaml)
    {
        var at = Literals(yaml);
        if (at.Count == 0) return null;
        const int Named = 8;
        var places = string.Join(", ", at.Take(Named)) + (at.Count > Named ? $" and {at.Count - Named} more" : "");
        return $"{places}: a library is shared and its history is kept, so a credential published there cannot be taken back. {UseAReference}";
    }

    /// <summary>Each <c>branch.path</c> that carries a literal secret. A text that does not parse is judged line by line.</summary>
    public static IReadOnlyList<string> Literals(string? yaml)
    {
        if (string.IsNullOrWhiteSpace(yaml)) return [];
        YamlMappingNode job;
        try { job = JobYaml.Parse(yaml); }
        catch (Exception)
        {
            return yaml.Split('\n').Select((line, i) => (Line: line.Trim(), Number: i + 1))
                .Where(l => l.Line.Length > 0 && !l.Line.StartsWith('#') && Judged(l.Line.Replace(": ", "=")))
                .Select(l => $"line {l.Number}").ToList();
        }
        var found = new List<string>();
        foreach (var (alias, branch) in JobYaml.Branches(job))
            found.AddRange(InBranch(branch).Select(path => $"{alias}.{path}"));
        return found;
    }

    /// <summary>The paths of one branch that carry a literal secret, in the order the branch is written.</summary>
    public static IEnumerable<string> InBranch(YamlMappingNode branch)
    {
        foreach (var (path, value) in Scalars(branch, ""))
        {
            var key = path[(path.LastIndexOf('.') + 1)..];
            if (Judged(value) || (!NamesColumns(path) && Judged($"{key}={value}"))) yield return path;
        }
    }

    /// <summary>
    /// Where the words of a credential are those of a column: under a step's <c>mappings:</c>, whose keys are the columns it writes or
    /// hides, and a component's <c>key</c>, the YAML of <c>--key</c>, which names the columns an Upsert or an Ignore matches rows by.
    /// Judged with its name, a value there refuses the step that masks a column called <c>password</c>, and every brick that upserts.
    /// It is still judged alone.
    /// </summary>
    private static bool NamesColumns(string path)
        => path.StartsWith($"{JobKeys.Transformers}.mappings.", StringComparison.Ordinal)
            || path.Split('.') is [JobKeys.ProviderOptions, _, var name] && name.Equals("key", StringComparison.OrdinalIgnoreCase);

    private static bool Judged(string text) => SecretText.CarriesLiteral(text);

    private static IEnumerable<(string Path, string Value)> Scalars(YamlNode node, string path)
    {
        switch (node)
        {
            case YamlScalarNode { Value: { } text }:
                yield return (path, text);
                break;
            case YamlMappingNode map:
                foreach (var (k, v) in map.Children)
                    foreach (var scalar in Scalars(v, path.Length == 0 ? k.ToString() : $"{path}.{k}")) yield return scalar;
                break;
            case YamlSequenceNode seq:
                foreach (var item in seq.Children)
                    foreach (var scalar in Scalars(item, path)) yield return scalar;
                break;
        }
    }
}
